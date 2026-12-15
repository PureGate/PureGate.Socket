using System.Diagnostics;
using System.Net.Sockets;
using PureGate.Socket.Framing;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;

namespace PureGate.Socket.Transport;

public sealed partial class SocketPeer
{
  readonly System.Net.Sockets.Socket LocalSocket;
  readonly bool Accepting;
  ReadBurst CurrentBurst;
  int consecutive;
  internal bool InLocalBurst => Volatile.Read(ref CurrentBurst) != null;

  // Isolated calls, asynchronous clients and pipelined input stay on the ordinary reader.
  bool CanStartBurst(SocketFrame frame)
  {
    var eligible = Accepting
        ? frame.Kind == SocketMessageKind.Request && Volatile.Read(ref ActiveHandlerWorkers) == 0 &&
          Volatile.Read(ref ActiveLaneWorkers) == 0 && ConnectedTask.IsCompleted
        : frame.Kind == SocketMessageKind.Response && LookedUpId == frame.MessageId &&
          LookedUp is { Direct: true } && Volatile.Read(ref InFlightCount) == 1;
    if (!eligible || Environment.TickCount64 - LastReceivedTicks > 2)
      consecutive = 0;
    if (!eligible || ++consecutive < 4)
      return false;
    consecutive = 0;
    return true;
  }

  // The ordinary reader awaits this one handoff for a whole burst. A partial read, if any,
  // goes back to it exactly once, including a frame already decoded but not dispatched.
  async Task<ValueTask<SocketFrame>?> RunBurstAsync(long lastMessage)
  {
    var burst = ReadBurst.TryStart(this);
    if (burst == null)
      return null;
    Volatile.Write(ref CurrentBurst, burst);
    try
    {
      if (Accepting)
        burst.StartServer();
      else if (Volatile.Read(ref NextMessageId) != lastMessage || Lifetime.IsCancellationRequested)
        burst.Yield(); // A new call already started while we published the handoff.
      return await burst.Returned.Task;
    }
    finally
    {
      Volatile.Write(ref CurrentBurst, null);
      burst.Remove();
    }
  }

  sealed class ReadBurst
  {
    // At most this many dedicated threads in the process, including handlers still
    // running after their connection returned to asynchronous reads.
    static readonly int Limit = Math.Clamp(Environment.ProcessorCount * 2, 4, 64);
    static readonly int PollLimit = Environment.ProcessorCount / 4;
    static readonly long PollTicks = Stopwatch.Frequency * 40 / 1_000_000;
    static readonly long WatchTicks = Stopwatch.Frequency / 1000;
    static readonly HashSet<ReadBurst> Active = [];
    static Timer Watch;
    static int ActiveCount;
    static int ServerThreads;

    public readonly TaskCompletionSource<ValueTask<SocketFrame>?> Returned =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    readonly SocketPeer peer;

    // Reading is exclusive. A positive stamp means the client is between calls or
    // the server is inside a handler, and the background reader can take over.
    const long Reading = -1;
    const long Finished = 0;
    long state;
    int misses;

    ReadBurst(SocketPeer peer)
    {
      this.peer = peer;
      state = peer.Accepting ? Reading : Stopwatch.GetTimestamp();
    }

    public static ReadBurst TryStart(SocketPeer peer)
    {
      lock (Active)
      {
        if (Active.Count >= Limit * 2 || (peer.Accepting && Volatile.Read(ref ServerThreads) >= Limit))
          return null;
        if (Active.Count == 0)
        {
          // A busy process may keep this timer alive beyond the lifetime of the first peer.
          using (ExecutionContext.SuppressFlow())
            Watch = new Timer(Check, null, 2, 2);
        }
        var burst = new ReadBurst(peer);
        Active.Add(burst);
        Volatile.Write(ref ActiveCount, Active.Count);
        if (peer.Accepting)
          Interlocked.Increment(ref ServerThreads);
        return burst;
      }
    }

    public void Remove()
    {
      lock (Active)
      {
        Active.Remove(this);
        Volatile.Write(ref ActiveCount, Active.Count);
        if (Active.Count == 0)
        {
          Watch.Dispose();
          Watch = null;
        }
      }
    }

    // One timer for the bounded set, stopped while idle. Never read or dispatch on the
    // timer. A long synchronous handler must not hold up cancellation, credits or a
    // second request. Only the exact handler observed here can lose ownership.
    static void Check(object unused)
    {
      lock (Active)
      {
        var now = Stopwatch.GetTimestamp();
        foreach (var burst in Active)
        {
          var stamp = Volatile.Read(ref burst.state);
          if (stamp <= 0 || now - stamp < WatchTicks)
            continue;
          var p = burst.peer;
          if (p.Accepting && !p.Lifetime.IsCancellationRequested && !p.Reader.Buffered)
          {
            try
            {
              if (!p.LocalSocket.Poll(0, SelectMode.SelectRead))
                continue;
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException) { }
          }
          burst.Return(stamp);
        }
      }
    }

    public void Yield()
    {
      var stamp = Volatile.Read(ref state);
      if (stamp > 0)
        Return(stamp);
    }

    void Return(long expected, ValueTask<SocketFrame>? pending = null)
    {
      if (Interlocked.CompareExchange(ref state, Finished, expected) == expected)
        Returned.TrySetResult(pending);
    }

    bool HandlersBusy => Volatile.Read(ref peer.ActiveHandlerWorkers) != 0 ||
        Volatile.Read(ref peer.ActiveLaneWorkers) != 0;

    // Poll only for a short response on an otherwise lightly loaded process. Stop
    // spinning when the connection repeatedly takes longer. Poll waits in the kernel.
    bool Ready(int microseconds, out LinuxLoopbackStream polling)
    {
      polling = null;
      if (peer.Reader.Buffered)
        return true;
      var socket = peer.LocalSocket;
      if (Volatile.Read(ref ActiveCount) > PollLimit)
        return socket.Poll(microseconds, SelectMode.SelectRead);
      if (misses >= 2)
      {
        // A slow pair of requests needn't disable polling for the rest of the burst.
        // Only a short kernel wait re-arms the next call. Never spin again on this one.
        var start = Stopwatch.GetTimestamp();
        var ready = socket.Poll(microseconds, SelectMode.SelectRead);
        if (ready && Stopwatch.GetTimestamp() - start < PollTicks)
          misses = 0;
        return ready;
      }

      // Let the pipe's first recv both check readiness and take the bytes. If a
      // handler is still running, wait for data before checking it again in Serve.
      if (peer.Reader.Input is LinuxLoopbackStream local && (!peer.Accepting || !HandlersBusy))
      {
        polling = local;
        return true;
      }

      var end = Stopwatch.GetTimestamp() + PollTicks;
      do
      {
        if (socket.Available != 0)
        {
          misses = 0;
          return true;
        }
        Thread.SpinWait(1);
      } while (Stopwatch.GetTimestamp() < end);
      ++misses;
      return socket.Poll(microseconds, SelectMode.SelectRead);
    }

    // No thread pool thread or user synchronization context can enter here. Keep
    // cancellation bounded even for an infinite request with a silent remote.
    public void ReadReply(PendingRequest request)
    {
      var stamp = Volatile.Read(ref state);
      if (stamp <= 0 || Interlocked.CompareExchange(ref state, Reading, stamp) != stamp)
        return;
      try
      {
        const int wait = 1000;
        while (!request.Task.IsCompleted && Volatile.Read(ref peer.InFlightCount) == 1 && Ready(wait, out var polling))
        {
          if (!ReadOne(SocketMessageKind.Response, polling, wait))
            return;
        }
        if (!request.Task.IsCompleted || peer.Reader.Buffered || peer.Lifetime.IsCancellationRequested ||
            Volatile.Read(ref peer.InFlightCount) != 1)
          Return(Reading);
        else
          Volatile.Write(ref state, Stopwatch.GetTimestamp());
      }
      catch (Exception ex)
      {
        Returned.TrySetException(ex);
      }
    }

    public void StartServer()
    {
      try
      {
        new Thread(Serve) { IsBackground = true, Name = "PureGate.Socket requests" }.UnsafeStart();
      }
      catch
      {
        Interlocked.Decrement(ref ServerThreads);
        Return(Reading);
      }
    }

    void Serve()
    {
      try
      {
        // A handler may have yielded and still finish before the next request. Check for
        // overlap when data arrives, so short async handlers do not churn dedicated threads.
        const int wait = 4000;
        while (!peer.Lifetime.IsCancellationRequested && Ready(wait, out var polling))
        {
          if (HandlersBusy || !ReadOne(SocketMessageKind.Request, polling, wait))
            break;
        }
      }
      catch (Exception ex)
      {
        Returned.TrySetException(ex);
      }
      finally
      {
        Interlocked.Decrement(ref ServerThreads);
        Return(Reading);
      }
    }

    bool ReadOne(SocketMessageKind kind, LinuxLoopbackStream polling, int microseconds)
    {
      polling?.PollNextRead(PollTicks, microseconds);
      var read = peer.Reader.ReadAsync(peer.Lifetime.Token, socketReady: true);
      if (!read.IsCompletedSuccessfully)
      {
        Return(Reading, read);
        return false;
      }
      if (polling != null)
        misses = polling.SpinExpired ? misses + 1 : 0;
      var frame = read.Result;
      // If the next request is already buffered, let the normal dispatcher schedule both.
      if (frame == null || (frame.Kind != kind && frame.Kind != SocketMessageKind.Credit) ||
          (frame.Kind == SocketMessageKind.Request && peer.Reader.Buffered))
      {
        Return(Reading, ValueTask.FromResult(frame));
        return false;
      }
      peer.ProcessFrame(frame, this);
      return Volatile.Read(ref state) == Reading;
    }

    // Enter only after the frame is fully decoded and the worker is reserved. The worker keeps
    // its usual concurrency slot and credits. Once it yields, the reader is free.
    public void StartHandler(SocketFrame frame)
    {
      var stamp = Stopwatch.GetTimestamp();
      Volatile.Write(ref state, stamp);
      _ = peer.RunHandlerWorkerAsync(frame);
      Interlocked.CompareExchange(ref state, Reading, stamp);
    }
  }
}
