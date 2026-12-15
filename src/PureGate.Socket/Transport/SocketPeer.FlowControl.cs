using System.Collections.Concurrent;
using PureGate.Socket.Framing;
using PureGate.Socket.Protocol;

namespace PureGate.Socket.Transport;

// Flow control. Two kinds of credit, both granted by the receiver with Credit frames:
//
// Message credits (per connection). The handshake tells each side how many handler-bound messages
// (requests, fast requests, events, stream requests) the other can queue: its MaxQueuedHandlers. A sender
// spends one credit per message and waits when it has none; the receiver returns credits as its handlers
// pick messages up. The receiver's queue therefore never overflows, so a busy receiver slows its senders
// down instead of rejecting requests or closing the connection on an event burst. With handler lanes, the
// sender keeps part of its credit for lane messages (MessageCredits), and the receiver returns a lane
// message's credit at once (ReturnMessageCreditNow).
//
// Stream credits (per stream, in bytes). See SocketPullStream (consumer) and StreamSendWindow (producer).
//
// Together they let the read loop accept everything that arrives without ever waiting: what a peer may
// send is bounded by what it was granted, and a peer that sends more is breaking the protocol.
public sealed partial class SocketPeer
{
  readonly MessageCredits MessageCredits;
  readonly ConcurrentDictionary<long, StreamSendWindow> OutgoingStreams = new();
  int UnreturnedMessageCredits;

  // Returned credits are batched: one Credit frame per quarter of the window.
  int MessageCreditBatch => Math.Max(1, Options.MaxQueuedHandlers / 4);

  // Gives a credit back when the frame it was taken for never reached the write lock (the caller gave up
  // first, or the connection closed), so a cancelled send does not leak window.
  void RefundUnsentMessage(SocketFrame frame)
  {
    if (!frame.WriteStarted)
      MessageCredits.Release(1);
  }

  // A handler picked a message up, freeing its queue slot.
  void ReturnMessageCredit()
  {
    if (Interlocked.Increment(ref UnreturnedMessageCredits) < MessageCreditBatch)
      return;

    var amount = Interlocked.Exchange(ref UnreturnedMessageCredits, 0);
    if (amount > 0)
      SendCreditInBackground(0, amount);
  }

  // A lane's handler picked a message up. Its credit, and any batched with it, goes back at once: while the
  // general handlers are all waiting, nothing else would complete the batch, and the sender's reserve for
  // lane messages would not come back.
  void ReturnMessageCreditNow()
  {
    Interlocked.Increment(ref UnreturnedMessageCredits);
    var amount = Interlocked.Exchange(ref UnreturnedMessageCredits, 0);
    if (amount > 0)
      SendCreditInBackground(0, amount);
  }

  // A message was dropped before reaching a handler (refused over budget, or its chunks expired). With lanes
  // its credit may have come from the sender's lane reserve, so it goes back at once; these paths are rare.
  void ReturnDroppedMessageCredit()
  {
    if (LaneMap is not null)
      ReturnMessageCreditNow();
    else
      ReturnMessageCredit();
  }

  // Takes a credit for a request or stream request; one that runs in a handler lane at the remote may use
  // the credit kept for lanes. Without lanes this is AcquireAsync.
  ValueTask AcquireMessageCreditAsync(SocketFrame frame, CancellationToken cancellationToken)
  {
    return LaneMap is not null && LaneMap.Find(frame.Service, frame.Operation) >= 0
        ? MessageCredits.AcquireReservedAsync(cancellationToken)
        : MessageCredits.AcquireAsync(cancellationToken);
  }

  // Read loop: a Credit frame from the remote.
  void DispatchCredit(SocketFrame frame)
  {
    if (frame.Value <= 0)
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Credit frame carries no credit.");

    if (frame.MessageId == 0)
    {
      MessageCredits.Release(frame.Value);
      return;
    }

    // A grant for a stream that already ended is harmless and ignored.
    if (OutgoingStreams.TryGetValue(frame.MessageId, out var window))
      window.Grant(frame.Value);
  }

  internal void SendCreditInBackground(long messageId, long amount)
  {
    var frame = SocketFrame.RentOutgoing();
    try
    {
      frame.MessageId = messageId;
      frame.Kind = SocketMessageKind.Credit;
      // Grants are capped well below int.MaxValue by the window limits, so this never truncates.
      frame.Value = (int)amount;
      SendControl(frame);
    }
    finally
    {
      // SendControl encodes synchronously. Only the encoded bytes wait for a flush.
      frame.ReturnOutgoing();
    }
  }

  // The handshake's proof (client to server) and ready (server to client) frames carry the sender's
  // message window in their value.
  internal static int ReadHandshakeWindow(SocketFrame frame)
  {
    if (frame.Value <= 0)
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Handshake carries no flow-control window.");
    return frame.Value;
  }
}
