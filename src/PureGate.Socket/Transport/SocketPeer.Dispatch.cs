using System.Runtime.CompilerServices;
using PureGate.Socket.Framing;
using PureGate.Socket.Protocol;

namespace PureGate.Socket.Transport;

public sealed partial class SocketPeer
{
  async Task ReadLoopAsync()
  {
    Exception closeException = null;
    try
    {
      ValueTask<SocketFrame>? pending = null;
      while (!Lifetime.IsCancellationRequested || pending.HasValue)
      {
        var frame = await (pending ?? Reader.ReadAsync(Lifetime.Token));
        pending = null;
        if (frame is null)
          break;

        var startBurst = LocalSocket != null && CanStartBurst(frame);
        // Dispatch can release the frame immediately, even on a different worker.
        var messageId = frame.MessageId;
        ProcessFrame(frame);
        if (startBurst && !Lifetime.IsCancellationRequested && !Reader.Buffered)
          pending = await RunBurstAsync(messageId);
      }
    }
    catch (Exception ex) when (ex is not OperationCanceledException)
    {
      closeException = ex;
    }
    finally
    {
      await CloseAsync(closeException);
      // A concurrent close may have drained the queues while we were still
      // decoding the last frame. No reader can enqueue another one after this.
      if (Volatile.Read(ref QueuedHandlerFrames) != 0)
        DrainHandlerQueue();
    }
  }

  void ProcessFrame(SocketFrame frame, ReadBurst burst = null)
  {
    Volatile.Write(ref LastReceivedTicks, Environment.TickCount64);
    ObserveFrameReceived(frame);
    PruneExpiredChunks();
    if (frame.Kind == SocketMessageKind.Chunk)
    {
      // A chunk's payload is a pooled buffer; reassembly keeps it, and any it did not keep goes back here.
      var chunk = frame;
      try
      {
        frame = ReassembleChunk(chunk);
      }
      finally
      {
        chunk.ReleasePayload();
      }

      if (frame is null)
        return;
    }

    var releasePayload = true;
    try
    {
      releasePayload = Dispatch(frame, burst);
    }
    finally
    {
      if (releasePayload)
        ReleaseFrame(frame);
    }
  }

  // The async read loop never waits for handlers. A dedicated loopback reader can run a worker
  // itself, but gives up the reader while doing so (ReadBurst.StartHandler). Both paths use the
  // same queue limits and credit checks so two peers flooding each other can keep draining their sockets.
  bool Dispatch(SocketFrame frame, ReadBurst burst)
  {
    // The reader let only descriptor requests and their successful replies carry descriptors.
    if (frame is DescriptorFrame descriptorFrame)
    {
      if (descriptorFrame.DescriptorsRefused)
      {
        RejectOverBudget(frame.Kind, frame.MessageId, creditTaken: true, DescriptorBudgetMessage);
        return true;
      }
      if (IsInternalBatch(frame.Service, frame.Operation))
        throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Batch messages cannot carry file descriptors.");
    }

    switch (frame.Kind)
    {
      case SocketMessageKind.Request:
      case SocketMessageKind.StreamRequest:
      case SocketMessageKind.Event:
        if (!TryReserveFrame(frame))
        {
          RejectOverBudget(frame.Kind, frame.MessageId, creditTaken: true);
          return true;
        }

        // A request is active from the moment it is read: a Cancel frame that comes while it waits for a
        // handler worker reaches it, and so does its deadline.
        if (frame.Kind != SocketMessageKind.Event && Scoped?.Frame != frame)
          ActiveRequests[frame.MessageId] = StartActiveRequest(frame);

        // Message credits guarantee the queue has room; a full queue means the peer overran its credit.
        if (!TryEnqueueHandlerFrame(frame, burst))
          throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Peer sent more messages than its credit allows.");
        return false;
      case SocketMessageKind.Response:
        DispatchResponse(frame);
        break;
      case SocketMessageKind.StreamStart:
        DispatchStreamStart(frame);
        break;
      case SocketMessageKind.StreamItem:
        DispatchStreamItem(frame);
        break;
      case SocketMessageKind.StreamEnd:
        DispatchStreamEnd(frame);
        break;
      case SocketMessageKind.Credit:
        DispatchCredit(frame);
        break;
      case SocketMessageKind.Ping:
        SendControl(new SocketFrame
        {
          MessageId = frame.MessageId,
          Kind = SocketMessageKind.Pong,
          Ok = true
        });
        break;
      case SocketMessageKind.Pong:
        break;
      case SocketMessageKind.Close:
        Lifetime.Cancel();
        break;
      case SocketMessageKind.Cancel:
        CancelActiveRequest(frame.MessageId);
        break;
      default:
        throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Unknown frame kind.");
    }

    return true;
  }

  // Runs the handler's OnConnectedAsync, which finishes before any other callback of the handler starts:
  // handler workers wait for this task before they take their first frame, and a close that happens
  // meanwhile leaves OnDisconnectedAsync to this method. The task never faults.
  async Task NotifyConnectedAsync()
  {
    // Lets DisposeAsync, called from inside the callback, see that it must not wait for the callback.
    LifecycleCallback.Value = LifecycleCallbackMarker;
    try
    {
      ObservePeerConnected();
      await Handler.OnConnectedAsync(this, Lifetime.Token);
    }
    catch (Exception ex)
    {
      // A cancellation because the peer closed is not a failure of the callback.
      if (ex is not OperationCanceledException || !Lifetime.IsCancellationRequested)
        await CloseAsync(ex);
    }

    if (Interlocked.CompareExchange(ref ConnectState, ConnectStateConnected, ConnectStateConnecting) == ConnectStateClosedWhileConnecting)
    {
      // The peer closed while the callback ran; CloseAsync left the disconnect callback to run now.
      await NotifyDisconnectedAsync();
      Closed.TrySetResult();
    }
  }

  async Task HeartbeatLoopAsync()
  {
    try
    {
      while (!Lifetime.IsCancellationRequested)
      {
        await Task.Delay(Options.HeartbeatInterval, Lifetime.Token);
        PruneExpiredIdempotentRequests();
        var idle = TimeSpan.FromMilliseconds(Environment.TickCount64 - Volatile.Read(ref LastReceivedTicks));
        if (idle > Options.IdleTimeout)
          throw new SocketProtocolException(SocketProtocolError.Timeout, "Socket peer idle timeout elapsed.");

        await WriteFrameAsync(new SocketFrame
        {
          MessageId = Interlocked.Increment(ref NextMessageId),
          Kind = SocketMessageKind.Ping
        }, Lifetime.Token);
      }
    }
    catch (Exception ex) when (ex is not OperationCanceledException)
    {
      await CloseAsync(ex);
    }
  }

  // A cancel frame is best effort and never makes the caller wait: it already has its timeout or cancelled
  // result.
  void SendCancelInBackground(long messageId)
  {
    SendControl(new SocketFrame
    {
      MessageId = messageId,
      Kind = SocketMessageKind.Cancel
    });
  }

  // Requests in the dictionary keep their own cancellation sources. A read loop can hold
  // a reference past removal, so those sources are never reset or disposed. The scoped
  // slot transfers ownership of its source atomically between cancellation and release.
  void CancelActiveRequest(long messageId)
  {
    if (Scoped?.Cancel(messageId) == true)
      return;
    if (!ActiveRequests.TryGetValue(messageId, out var active))
      return;

    active.CancelledByRemote = true;
    active.Source.Cancel();
  }

  static ActiveRequest StartActiveRequest(SocketFrame frame)
  {
    var active = new ActiveRequest();
    if (frame.DeadlineMs > 0)
      active.Source.CancelAfter(TimeSpan.FromMilliseconds(frame.DeadlineMs));
    return active;
  }

  // A handler worker takes the request the read loop made active. It is there unless the connection
  // closed meanwhile, which cleared every request; one made now is never cancelled by the peer.
  ActiveRequest TakeActiveRequest(SocketFrame frame) =>
      ActiveRequests.TryGetValue(frame.MessageId, out var active) ? active : StartActiveRequest(frame);

  // A request that never reached its handler, as when its payload could not be decompressed.
  void DropActiveRequest(SocketFrame frame)
  {
    if (frame.Kind != SocketMessageKind.Event && ActiveRequests.TryRemove(frame.MessageId, out var active))
      EndActiveRequest(active);
  }

  static void EndActiveRequest(ActiveRequest active)
  {
    // Stops a pending deadline timer so it does not keep the source alive until the deadline.
    active.Source.CancelAfter(Timeout.InfiniteTimeSpan);
  }

  // One handler invocation on this side. CancelledByRemote tells a Cancel frame from the remote apart from
  // a deadline or idle timeout, which all cancel the same source.
  sealed class ActiveRequest
  {
    public CancellationTokenSource Source { get; } = new();
    public volatile bool CancelledByRemote;
  }
}
