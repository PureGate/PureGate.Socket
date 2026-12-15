using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;

namespace PureGate.Socket.Framing;

// Not sealed only for DescriptorFrame, so that frames that carry no descriptors pay nothing for them.
class SocketFrame
{
  SocketPayload PayloadValue;

  // One incoming and one outgoing header per thread. Rent removes the slot before
  // any callbacks can run. Suspended and overlapping operations own distinct frames.
  [ThreadStatic] static SocketFrame incoming;
  [ThreadStatic] static SocketFrame outgoing;

  internal static SocketFrame RentIncoming() => Rent(ref incoming);
  internal static SocketFrame RentOutgoing() => Rent(ref outgoing);

  static SocketFrame Rent(ref SocketFrame slot)
  {
    var frame = slot;
    slot = null;
    return frame ?? new SocketFrame();
  }

  // The reader has released the payload and budget. Outgoing frames only borrow
  // their payload, which the caller remains responsible for releasing.
  internal void ReturnIncoming() => Return(ref incoming);
  internal void ReturnOutgoing() => Return(ref outgoing);

  void Return(ref SocketFrame slot)
  {
    if (this is DescriptorFrame || slot != null)
      return;
    PayloadValue = default;
    MessageId = ReservedBytes = 0;
    Kind = OriginalKind = default;
    Value = Flags = DeadlineMs = ChunkIndex = ChunkCount = TotalPayloadLength = 0;
    Service = Operation = IdempotencyKey = string.Empty;
    Ok = WriteStarted = false;
    ErrorCode = ErrorMessage = null;
    slot = this;
  }

  public long MessageId { get; set; }
  public SocketMessageKind Kind { get; set; }
  public SocketMessageKind OriginalKind { get; set; }
  // A small integer whose meaning depends on the kind: credit amount (Credit), initial stream window
  // (StreamRequest), message window (handshake proof and ready).
  public int Value { get; set; }
  public string Service { get; set; } = string.Empty;
  public string Operation { get; set; } = string.Empty;
  public string IdempotencyKey { get; set; } = string.Empty;
  public int Flags { get; set; }
  public int DeadlineMs { get; set; }
  public int ChunkIndex { get; set; }
  public int ChunkCount { get; set; }
  public int TotalPayloadLength { get; set; }
  public bool Ok { get; set; }
  public string ErrorCode { get; set; }
  public string ErrorMessage { get; set; }
  public byte[] Payload
  {
    get => PayloadValue.ToArray();
    set
    {
      PayloadValue.Dispose();
      PayloadValue = SocketPayload.Wrap(value ?? []);
    }
  }

  // Set once the frame holds the connection's write lock. From then on it reaches the wire (or the
  // connection closes), so a message credit spent on it is not given back.
  internal bool WriteStarted { get; set; }

  // Bytes this frame holds against its connection's memory budget. Whoever takes the payload over takes
  // this over too; SocketPeer.ReleaseFrame gives back what is left.
  internal long ReservedBytes { get; set; }

  internal bool PayloadIsPooled => PayloadValue.IsPooled;

  // Received payloads stay compressed until they are needed, so decompression happens off the read loop.
  internal bool IsCompressed => (Flags & SocketFrameFlags.PayloadCompressed) != 0;

  public int PayloadLength => PayloadValue.Length;
  public ReadOnlyMemory<byte> PayloadMemory => PayloadValue.Memory;

  internal void SetPayload(SocketPayload payload)
  {
    PayloadValue.Dispose();
    PayloadValue = payload;
  }

  internal SocketPayload TakePayload()
  {
    var payload = PayloadValue;
    PayloadValue = SocketPayload.Empty;
    return payload;
  }

  internal void ReleasePayload()
  {
    PayloadValue.Dispose();
    PayloadValue = SocketPayload.Empty;
  }
}

// A frame of a descriptor request or of its reply, on a connection that passes Unix file descriptors (see
// UnixDescriptorStream). Only those are made as DescriptorFrame, so every other frame stays as small as before.
sealed class DescriptorFrame : SocketFrame
{
  // Received: the descriptors that came with the frame. The frame owns them until a request or a reply
  // takes them over; SocketPeer.ReleaseFrame closes any left.
  internal UnixFileDescriptorSet ReceivedDescriptors { get; set; }
  // Received: the frame came with descriptors this side had no room for. They were closed, and the message
  // is refused as overloaded.
  internal bool DescriptorsRefused { get; set; }
  // To send: descriptors borrowed from the application. Encoding the frame hands them to the stream.
  internal UnixDescriptorAttachment SendDescriptors { get; set; }

  internal UnixDescriptorAttachment TakeSendDescriptors()
  {
    var descriptors = SendDescriptors;
    SendDescriptors = null;
    return descriptors;
  }

  internal UnixFileDescriptorSet TakeReceivedDescriptors()
  {
    var descriptors = ReceivedDescriptors;
    ReceivedDescriptors = null;
    return descriptors;
  }
}
