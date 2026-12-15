using PureGate.Socket.Framing;
using PureGate.Socket.Observability;
using PureGate.Socket.Protocol;
using PureGate.Socket.Serialization;

namespace PureGate.Socket.Transport;

// Sending events without ever waiting, for a caller that must not wait on its remote: an event loop's own
// thread, or a daemon serving many clients that must not be held up by a slow one. Where SendEventAsync
// waits for the remote's room and for the connection's write buffer, TrySendEvent sends at once or not at
// all. The caller keeps what it wanted to say (typically coalescing it with what follows) and sends it once
// WaitForEventRoomAsync completes.
public sealed partial class SocketPeer
{
  /// <summary>
  /// Sends an event if that needs no waiting. True once it is on its way, as with SendEventAsync; false when
  /// it cannot go now: the remote has no room for another message, the connection's write buffer is full, or
  /// the connection is closed. Nothing is queued on false: send it again after
  /// <see cref="WaitForEventRoomAsync"/>. The event must fit in one frame (MaxFrameSizeBytes); a larger one
  /// throws a payload_too_large SocketProtocolException.
  /// </summary>
  public bool TrySendEvent<TPayload>(string service, string operation, TPayload payload)
  {
    if (!TryTakeEventRoom())
      return false;

    SocketPayload serialized;
    try
    {
      serialized = SocketPayloadWriter.Serialize(Options.Codec, payload);
    }
    catch
    {
      MessageCredits.Release(1);
      throw;
    }

    try
    {
      return TryWriteEvent(service, operation, serialized.Memory);
    }
    finally
    {
      serialized.Dispose();
    }
  }

  /// <summary><see cref="TrySendEvent{TPayload}"/> with a raw payload.</summary>
  public bool TrySendEvent(string service, string operation, byte[] payload)
  {
    return TryTakeEventRoom() && TryWriteEvent(service, operation, payload ?? []);
  }

  /// <summary>
  /// Completes once an event would go without waiting: the remote has room for it and the write buffer has
  /// drained. Other senders may take that room first, so TrySendEvent can still return false: then wait again.
  /// Throws a connection_closed SocketProtocolException when the connection closes.
  /// </summary>
  public async ValueTask WaitForEventRoomAsync(CancellationToken cancellationToken = default)
  {
    ThrowIfClosed();
    try
    {
      // Room at the remote: a credit taken as SendEventAsync takes it, and given straight back.
      await MessageCredits.AcquireAsync(cancellationToken);
      MessageCredits.Release(1);
      await WaitForRoomAsync(cancellationToken);
    }
    catch (OperationCanceledException) when (Lifetime.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
    {
      throw new SocketProtocolException(SocketProtocolError.ConnectionClosed, "Connection is closed.");
    }

    // Room left by a connection that closed meanwhile is no room.
    ThrowIfClosed();
  }

  // Takes a message credit if the event can go now. False, holding nothing, when it would have to wait. The
  // write buffer is looked at here only to skip serializing an event that cannot go; TryWriteEvent decides.
  bool TryTakeEventRoom()
  {
    return !Lifetime.IsCancellationRequested
        && Interlocked.Read(ref UnflushedBytes) < WriteHighWaterBytes
        && MessageCredits.TryAcquire();
  }

  // Encodes the event, its credit taken; never waits. The write buffer is checked again under the write lock,
  // where it is counted, so an event serialized while others filled it still finds it full. The flush it may
  // start runs on the thread pool.
  bool TryWriteEvent(string service, string operation, ReadOnlyMemory<byte> payload)
  {
    var frame = new SocketFrame
    {
      MessageId = Interlocked.Increment(ref NextMessageId),
      Kind = SocketMessageKind.Event,
      Service = service ?? string.Empty,
      Operation = operation ?? string.Empty
    };

    var sent = false;
    var flush = false;
    try
    {
      lock (WriteSync)
      {
        if (!WritesClosed && !Lifetime.IsCancellationRequested && UnflushedBytes < WriteHighWaterBytes)
        {
          var before = Pending.Length;
          if (Writer.Encode(frame, payload) is not null)
            throw new SocketProtocolException(SocketProtocolError.PayloadTooLarge, "An event sent without waiting must fit in one frame.");
          frame.WriteStarted = true;
          sent = true;
          flush = CommitLocked(before, inline: false);
        }
      }
    }
    finally
    {
      if (!sent)
        MessageCredits.Release(1);
    }

    if (!sent)
      return false;
    ObserveFrameSent(frame, payload.Length);
    if (flush)
      QueueBackgroundFlush();
    SocketMetrics.EventSent(frame.Service, frame.Operation);
    return true;
  }
}
