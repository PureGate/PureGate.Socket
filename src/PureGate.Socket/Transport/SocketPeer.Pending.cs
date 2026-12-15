using PureGate.Socket.Protocol;
using System.Threading.Tasks.Sources;

namespace PureGate.Socket.Transport;

public sealed partial class SocketPeer
{
  // A direct request usually has the connection to itself. It publishes the
  // same armed pending request as the dictionary, in a single per-peer slot.
  // Concurrent calls can still use the dictionary while this one is in flight.
  PendingRequest directPending;

  bool TryFindPending(long messageId, out PendingRequest pending)
  {
    pending = Volatile.Read(ref directPending);
    if (pending != null && messageId != 0 && pending.MessageId == messageId)
      return true;
    return PendingRequests.TryGetValue(messageId, out pending);
  }

  // Pooled, so one instance serves many requests over its life. A completer (the read loop, the close
  // path) can hold a reference across the moment the instance is returned and re-rented. To make a stale
  // completion impossible, the instance is armed with its request's message ID and completion atomically
  // swaps that exact ID for 0. A completer holding an old ID loses the swap and does nothing.
  sealed class PendingRequest : IValueTaskSource<SocketRequestResult>
  {
    ManualResetValueTaskSourceCore<SocketRequestResult> Source;
    long ArmedMessageId;
    public long MessageId => Volatile.Read(ref ArmedMessageId);
    int callerThreadId;
    bool completedInline;
    public bool Direct => callerThreadId != 0;

    // The requester deserializes the response and keeps no bytes, so its payload may be pooled. Set
    // before the request is registered, so the read loop sees the value for this request.
    public bool PooledResponse { get; set; }

    // A descriptor request: its reply may carry descriptors. Set like PooledResponse.
    public bool AcceptsFileDescriptors { get; set; }

    public PendingRequest()
    {
      Source.RunContinuationsAsynchronously = true;
    }

    public ValueTask<SocketRequestResult> Task => new(this, Source.Version);

    public void Arm(long messageId, bool direct)
    {
      callerThreadId = direct ? Environment.CurrentManagedThreadId : 0;
      completedInline = false;
      Source.Reset();
      Volatile.Write(ref ArmedMessageId, messageId);
    }

    // Called before the instance goes back to the pool. A request that never got a result (its write threw,
    // for example) is still armed; disarming it makes any completer still holding its ID fail the swap, so
    // it cannot complete the instance's next request or complete it twice.
    public bool TryDisarm() => Interlocked.Exchange(ref ArmedMessageId, 0) != 0;

    // A direct call only waits here if it never suspended during the send.
    // The calling thread can consume its own completion immediately. For all
    // other completions the lock pairs the status check with the wakeup.
    public SocketRequestResult WaitForReply()
    {
      if (completedInline)
        return Source.GetResult(Source.Version);
      lock (this)
      {
        var version = Source.Version;
        while (Source.GetStatus(version) == ValueTaskSourceStatus.Pending)
          Monitor.Wait(this);
        return Source.GetResult(version);
      }
    }

    public bool TrySetResult(long messageId, SocketRequestResult result)
    {
      if (messageId == 0 || Interlocked.CompareExchange(ref ArmedMessageId, 0, messageId) != messageId)
        return false;

      // A caller reading its own reply cannot already be asleep in WaitForReply.
      // Completions from another thread still publish and signal under the lock.
      if (Direct && callerThreadId == Environment.CurrentManagedThreadId)
      {
        completedInline = true;
        Source.SetResult(result);
      }
      else if (Direct)
      {
        lock (this)
        {
          Source.SetResult(result);
          Monitor.Pulse(this);
        }
      }
      else
        Source.SetResult(result);
      return true;
    }

    // Used only by the timeout and cancellation callbacks, whose registrations are disposed before the
    // instance goes back to the pool, so the currently armed ID is always theirs.
    void TrySetCurrentResult(SocketRequestResult result)
    {
      TrySetResult(Volatile.Read(ref ArmedMessageId), result);
    }

    public void TrySetClosed(long messageId)
    {
      TrySetResult(messageId, new SocketRequestResult
      {
        Succeeded = false,
        ErrorCode = SocketProtocolError.ConnectionClosed,
        ErrorMessage = "Connection closed."
      });
    }

    public void TrySetTimeout()
    {
      TrySetCurrentResult(new SocketRequestResult
      {
        Succeeded = false,
        ErrorCode = SocketProtocolError.Timeout,
        ErrorMessage = "Request timed out."
      });
    }

    public void TrySetCancelled()
    {
      TrySetCurrentResult(new SocketRequestResult
      {
        Succeeded = false,
        ErrorCode = SocketProtocolError.Cancelled,
        ErrorMessage = "Request was cancelled."
      });
    }

    public SocketRequestResult GetResult(short token)
    {
      return Source.GetResult(token);
    }

    public ValueTaskSourceStatus GetStatus(short token)
    {
      return Source.GetStatus(token);
    }

    public void OnCompleted(
        Action<object> continuation,
        object state,
        short token,
        ValueTaskSourceOnCompletedFlags flags)
    {
      Source.OnCompleted(continuation, state, token, flags);
    }
  }

  sealed class PendingStream
  {
    readonly TaskCompletionSource<Stream> Source = new(TaskCreationOptions.RunContinuationsAsynchronously);
    int Started;
    int Released;

    public PendingStream(SocketPullStream stream)
    {
      Stream = stream;
    }

    public SocketPullStream Stream { get; }
    public Task<Stream> Task => Source.Task;
    public bool IsStarted => Volatile.Read(ref Started) != 0;

    public void TrySetStarted()
    {
      Interlocked.Exchange(ref Started, 1);
      Source.TrySetResult(Stream);
    }

    public void TrySetFailed(Exception exception)
    {
      Source.TrySetException(exception);
    }

    public void TrySetCancelled()
    {
      Source.TrySetCanceled();
    }

    public void ReleaseInFlight(SocketPeer peer)
    {
      if (Interlocked.Exchange(ref Released, 1) == 0)
        peer.ReleaseInFlight();
    }
  }

  PendingRequest RentPendingRequest(long messageId, bool pooledResponse, bool acceptsFileDescriptors, bool direct)
  {
    if (!PendingRequestPool.TryDequeue(out var pending))
      pending = new PendingRequest();
    pending.PooledResponse = pooledResponse;
    pending.AcceptsFileDescriptors = acceptsFileDescriptors;
    pending.Arm(messageId, direct);
    return pending;
  }

  void ReturnPendingRequest(PendingRequest pending, bool consumed)
  {
    // A failed send or an interrupted wait can exit while a completer has claimed the ID but
    // has yet to publish its result. Do not let that completer write into the next rental.
    if (consumed || pending.TryDisarm())
      PendingRequestPool.Enqueue(pending);
  }

  CancellationTokenSource RentRequestCancellation()
  {
    return RequestCancellationPool.TryDequeue(out var source)
        ? source
        : new CancellationTokenSource();
  }

  void ReturnRequestCancellation(CancellationTokenSource source)
  {
    if (source is null)
      return;

    source.CancelAfter(Timeout.InfiniteTimeSpan);
    if (!source.TryReset())
    {
      source.Dispose();
      return;
    }

    RequestCancellationPool.Enqueue(source);
  }
}
