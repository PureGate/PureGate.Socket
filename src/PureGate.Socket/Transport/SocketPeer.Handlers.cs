using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using PureGate.Socket.Framing;
using PureGate.Socket.Protocol;

namespace PureGate.Socket.Transport;

// Runs request, stream and event handlers off the async read loop. A dedicated loopback
// reader can lend its thread to a worker while the async loop remains available for other frames.
//
// At most MaxConcurrentHandlers workers run at once, and at most MaxQueuedHandlers frames wait for one.
// Workers are started on demand and each drains the queue before it exits, so one incoming frame wakes
// at most one worker. (The previous design kept MaxConcurrentHandlers workers parked on a channel; every
// frame woke all of them and the losers allocated a new wait operation each time they re-parked.)
//
// Requests and stream requests of a handler lane run on the lane's own pool instead (SocketPeer.Lanes.cs).
public sealed partial class SocketPeer
{
  readonly ConcurrentQueue<SocketFrame> HandlerQueue = new();
  readonly TaskCompletionSource HandlersDrained = new(TaskCreationOptions.RunContinuationsAsynchronously);
  HandlerWorkItem HandlerWork;
  int QueuedHandlerFrames;
  int ActiveHandlerWorkers;

  // Event ordering (SocketEventOrdering). Events are routed through lanes: a lane lets one event run at a
  // time and holds the rest in arrival order. Sequential mode has one lane per connection, PerOperation
  // one per service and operation. A held event still counts as queued (against MaxQueuedHandlers and
  // the sender's message credit) and goes through the same worker pool, so concurrency and flow control
  // limits stay exact. Requests never wait behind events.
  readonly Lock LaneSync = new();
  readonly Dictionary<(string Service, string Operation), EventLane> EventLanes = new();

  bool TryEnqueueHandlerFrame(SocketFrame frame, ReadBurst burst)
  {
    var queued = Interlocked.Increment(ref QueuedHandlerFrames);
    if (queued > Options.MaxQueuedHandlers)
    {
      Interlocked.Decrement(ref QueuedHandlerFrames);
      return false;
    }

    if (frame.Kind == SocketMessageKind.Event)
    {
      if (HoldInLane(frame))
        return true;
    }
    else if (LanePools is not null && TryPushLaneFrame(frame))
    {
      return true;
    }

    // The local reader can give its worker the first request directly. The queue
    // reservation includes lanes, so a count of one rules out older waiting frames.
    // Claim a normal worker slot before the reader can hand off to another thread.
    if (burst != null && queued == 1 && frame.Kind == SocketMessageKind.Request &&
        ConnectedTask.IsCompletedSuccessfully && !Lifetime.IsCancellationRequested &&
        Interlocked.CompareExchange(ref ActiveHandlerWorkers, 1, 0) == 0)
    {
      burst.StartHandler(frame);
      return true;
    }

    PushHandlerFrame(frame);
    return true;
  }

  void PushHandlerFrame(SocketFrame frame)
  {
    HandlerQueue.Enqueue(frame);
    TryStartHandlerWorker();
  }

  (string Service, string Operation) LaneKey(SocketFrame frame)
  {
    return Options.EventOrdering == SocketEventOrdering.PerOperation
        ? (frame.Service, frame.Operation)
        : (string.Empty, string.Empty);
  }

  // True when the event has to wait for an earlier one in its lane; false when it may run now (its lane
  // is then marked busy until ReleaseLane).
  bool HoldInLane(SocketFrame frame)
  {
    if (Options.EventOrdering == SocketEventOrdering.Concurrent)
      return false;

    var key = LaneKey(frame);
    lock (LaneSync)
    {
      if (EventLanes.TryGetValue(key, out var lane))
      {
        lane.Waiting.Enqueue(frame);
        return true;
      }

      EventLanes[key] = new EventLane();
      return false;
    }
  }

  // An event finished: start the next one in its lane, or retire the lane.
  void ReleaseLane(SocketFrame frame)
  {
    if (Options.EventOrdering == SocketEventOrdering.Concurrent)
      return;

    var key = LaneKey(frame);
    SocketFrame next;
    lock (LaneSync)
    {
      if (!EventLanes.TryGetValue(key, out var lane))
        return;

      if (!lane.Waiting.TryDequeue(out next))
      {
        EventLanes.Remove(key);
        return;
      }
    }

    PushHandlerFrame(next);
  }

  void DrainEventLanes()
  {
    lock (LaneSync)
    {
      foreach (var lane in EventLanes.Values)
      {
        while (lane.Waiting.TryDequeue(out var frame))
        {
          Interlocked.Decrement(ref QueuedHandlerFrames);
          ReleaseFrame(frame);
        }
      }

      EventLanes.Clear();
    }
  }

  sealed class EventLane
  {
    public Queue<SocketFrame> Waiting { get; } = new();
  }

  void TryStartHandlerWorker()
  {
    while (!Lifetime.IsCancellationRequested)
    {
      var active = Volatile.Read(ref ActiveHandlerWorkers);
      if (active >= Options.MaxConcurrentHandlers)
        return;

      if (Interlocked.CompareExchange(ref ActiveHandlerWorkers, active + 1, active) == active)
      {
        ThreadPool.UnsafeQueueUserWorkItem(HandlerWork ??= new HandlerWorkItem(this), preferLocal: false);
        return;
      }
    }
  }

  async Task RunHandlerWorkerAsync(SocketFrame frame = null)
  {
    try
    {
      // Handlers start only after OnConnectedAsync has returned. Frames that arrive meanwhile wait in the
      // queue, and their credit comes back only when a worker takes them, so a sender that keeps going runs
      // out of credit and waits. The read loop is not held back: responses, credits and pings keep flowing,
      // so OnConnectedAsync can itself send requests and wait for their responses. Once connected, this is
      // a single check per worker start.
      if (!ConnectedTask.IsCompleted)
        await ConnectedTask;

      while (frame != null || HandlerQueue.TryDequeue(out frame))
      {
        // The queue slot is free again: hand the sender its credit back. Credits are returned on pickup,
        // not on completion, so they track queue space; MaxConcurrentHandlers bounds what is running.
        Interlocked.Decrement(ref QueuedHandlerFrames);
        ReturnMessageCredit();
        if (Lifetime.IsCancellationRequested)
          ReleaseFrame(frame);
        else
          await DispatchHandlerFrameAsync(frame);
        frame = null;
      }
    }
    finally
    {
      var remaining = Interlocked.Decrement(ref ActiveHandlerWorkers);

      // A frame enqueued while this worker was exiting may have seen every worker busy; pick it up.
      if (!HandlerQueue.IsEmpty)
        TryStartHandlerWorker();
      if (remaining == 0 && Volatile.Read(ref ClosedFlag) != 0 && Volatile.Read(ref ActiveLaneWorkers) == 0)
        HandlersDrained.TrySetResult();
    }
  }

  [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
  async ValueTask DispatchHandlerFrameAsync(SocketFrame frame)
  {
    try
    {
      if (frame.IsCompressed && !TryDecompressHandlerFrame(frame))
      {
        DropActiveRequest(frame);
        return;
      }

      switch (frame.Kind)
      {
        case SocketMessageKind.Request:
          await DispatchRequestAsync(frame);
          break;
        case SocketMessageKind.StreamRequest:
          await DispatchStreamRequestAsync(frame);
          break;
        case SocketMessageKind.Event:
          await DispatchEventAsync(frame);
          break;
      }
    }
    catch (Exception ex) when (!Lifetime.IsCancellationRequested)
    {
      // Dispatch methods turn every handler failure into a response, so what reaches this point is a
      // transport failure while answering. The connection is unusable; close it.
      await CloseAsync(ex);
    }
    catch
    {
      // The connection is closing; there is nobody left to answer.
    }
    finally
    {
      if (frame.Kind == SocketMessageKind.Event)
        ReleaseLane(frame);
      ReleaseFrame(frame);
    }
  }

  void DrainHandlerQueue()
  {
    Drain(HandlerQueue);
    if (LanePools is not null)
    {
      foreach (var pool in LanePools)
        Drain(pool.Queue);
    }
    DrainEventLanes();

    void Drain(ConcurrentQueue<SocketFrame> queue)
    {
      while (queue.TryDequeue(out var frame))
      {
        Interlocked.Decrement(ref QueuedHandlerFrames);
        // A late frame can have registered its deadline after the peer closed.
        DropActiveRequest(frame);
        ReleaseFrame(frame);
      }
    }
  }

  // Completes once the peer has closed and every callback of its handler has returned: OnConnectedAsync,
  // the request, stream and event handlers (in handler lanes too), and OnDisconnectedAsync. DisposeAsync does
  // not wait for them; await this after it before releasing what the handlers use. Called before the peer
  // closes, it completes after the close. Do not await it from one of this peer's own callbacks: it would
  // wait for that callback. cancellationToken stops only the wait.
  public Task WaitForHandlersAsync(CancellationToken cancellationToken = default)
  {
    return Task.WhenAll(ConnectedTask, HandlersDrained.Task, Closed.Task).WaitAsync(cancellationToken);
  }

  // Called by CloseAsync once the peer is closed and its queues are drained. When no worker is running,
  // none is left to signal HandlersDrained on its way out. ClosedFlag is set before the counts are read and
  // a worker lowers its count before reading ClosedFlag, so at least one side sees the other.
  void SignalHandlersDrainedIfIdle()
  {
    if (Volatile.Read(ref ActiveHandlerWorkers) == 0 && Volatile.Read(ref ActiveLaneWorkers) == 0)
      HandlersDrained.TrySetResult();
  }

  sealed class HandlerWorkItem(SocketPeer peer) : IThreadPoolWorkItem
  {
    public void Execute()
    {
      _ = peer.RunHandlerWorkerAsync();
    }
  }
}
