using PureGate.Socket.Framing;
using PureGate.Socket.Protocol;

namespace PureGate.Socket.Transport;

public sealed partial class SocketPeer
{
  readonly ScopedRequestSlot Scoped;

  // One bounded slot per opted-in peer. A second request never waits for the slot:
  // it has its own payload, dictionary entry, cancellation source and reply as usual.
  sealed class ScopedRequestSlot((string Service, string Operation)[] methods)
  {
    const int MaxBytes = 4096;
    byte[] buffer = [];
    // Only the reader publishes a request and processes Cancel frames. A worker can
    // release the slot and the connection can close on other threads.
    long currentId;
    ActiveRequest cancellable;
    public volatile SocketFrame Frame;
    public SocketRequest.Scoped Request = new();
    public ActiveRequest Active = new();

    public byte[] TryBorrow(SocketFrame frame, int length)
    {
      if (Frame != null || length > MaxBytes || frame.Value != 0 || frame.IdempotencyKey.Length != 0 ||
          IsInternalBatch(frame.Service, frame.Operation))
        return null;
      foreach (var method in methods)
      {
        if (method.Service != frame.Service || method.Operation != frame.Operation)
          continue;
        if (buffer.Length < length)
          buffer = new byte[Math.Max(128, length)];
        currentId = frame.MessageId;
        Request.Set(currentId, frame.Service, frame.Operation, buffer.AsMemory(0, length));
        if (frame.DeadlineMs > 0)
          Active.Source.CancelAfter(TimeSpan.FromMilliseconds(frame.DeadlineMs));
        Volatile.Write(ref cancellable, Active);
        Frame = frame;
        return buffer;
      }
      return null;
    }

    public bool Cancel(long? messageId)
    {
      // No other reader can publish a new ID between this check and the exchange.
      // Close cancels whichever request is active, regardless of its ID.
      if (messageId.HasValue && currentId != messageId.Value)
        return false;
      var active = Interlocked.Exchange(ref cancellable, null);
      if (active == null)
        return false;
      active.CancelledByRemote = true;
      active.Source.Cancel();
      return true;
    }

    public void Release()
    {
      // Only the winner of the exchange may touch the source. If cancellation
      // won, callbacks may still be using the old request. TryReset also disarms
      // the deadline and fails if its timer could already have queued a callback.
      if (Interlocked.Exchange(ref cancellable, null) == null || !Active.Source.TryReset())
      {
        Active = new ActiveRequest();
        Request = new SocketRequest.Scoped();
        buffer = [];
      }
      else
      {
        buffer.AsSpan(0, Request.Payload.Length).Clear();
        Request.Set(0, string.Empty, string.Empty, default);
      }
      // Publish availability only after all reusable state has been reset.
      Frame = null;
    }
  }
}
