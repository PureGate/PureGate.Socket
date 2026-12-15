using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Text;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;

namespace PureGate.Socket.Framing;

// Decodes frames in the wire format (see SocketWire). Used by one reader at a time: the connection's read
// loop (or the handshake before it). It owns the receive side of the method table.
sealed class SocketFrameReader(
    Stream stream,
    int maxFrameSizeBytes,
    SocketPayloadCompression compression = SocketPayloadCompression.None)
{
  const int MinimumReadHint = 4096;

  internal Stream Input { get; } = stream;
  readonly PipeReader Reader = PipeReader.Create(stream);
  // Set on a connection that offers file descriptors; its frames claim them once both ends agreed.
  readonly UnixDescriptorStream Descriptors = stream as UnixDescriptorStream;
  readonly List<(string Service, string Operation)> Methods = [];

  // Starts at the handshake limit; SocketPeer raises it to MaxFrameSizeBytes once the peer has
  // authenticated.
  internal int MaxFrameSizeBytes { get; set; } = maxFrameSizeBytes;

  // Bytes of complete frames read so far, length prefixes included. Written by the reading thread, read
  // by metrics.
  internal long BytesRead;

  // Set only for opted-in plain TCP loopback connections.
  internal System.Net.Sockets.Socket LocalSocket { get; set; }

  // A read can bring part or all of the following frame. Never wait for new socket data
  // before giving the pipe a chance to deliver those bytes.
  internal bool Buffered { get; private set; }

  // Asked before a response payload is read: true when it should go into a pooled buffer because the
  // requester only deserializes it and never keeps the bytes. Set by the connection.
  internal Func<SocketFrame, bool> PoolPayload { get; set; }

  // A scoped handler can borrow a small request buffer until the peer releases this frame.
  internal Func<SocketFrame, int, byte[]> BorrowRequestBuffer { get; set; }

  [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
  public async ValueTask<SocketFrame> ReadAsync(CancellationToken cancellationToken, bool socketReady = false)
  {
    var readHint = 0;
    while (true)
    {
      // A pending NetworkStream read can leave this socket on the runtime event
      // loop for every subsequent burst. Wait for the first bytes separately. A
      // burst already checked readiness, and the pipe may hold another frame.
      if (!socketReady && !Buffered && OperatingSystem.IsLinux() && LocalSocket is { } socket &&
          !socket.Poll(0, System.Net.Sockets.SelectMode.SelectRead))
        await LinuxUnixSocket.WaitReadableAsync(socket.SafeHandle, cancellationToken).ConfigureAwait(false);

      // Once a frame's length is known, ask the pipe for more of it per read, so a large frame arrives in a
      // few big reads instead of many small ones. The hint grows with what has actually arrived (at most
      // twice the buffered bytes plus 4 KB), so a peer that only announces a large frame cannot make this
      // side reserve memory for bytes it never sends.
      var result = readHint > 0
          ? await Reader.ReadAtLeastAsync(readHint, cancellationToken)
          : await Reader.ReadAsync(cancellationToken);
      var buffer = result.Buffer;
      if (TryReadFrame(buffer, out var frame, out var consumed, out var required))
      {
        Buffered = !buffer.Slice(consumed).IsEmpty;
        Reader.AdvanceTo(consumed);
        return frame;
      }

      if (result.IsCompleted)
      {
        Reader.AdvanceTo(buffer.End);
        return buffer.Length == 0
            ? null
            : throw Truncated();
      }

      Reader.AdvanceTo(buffer.Start, buffer.End);
      Buffered = false;
      socketReady = false;
      readHint = required <= 0
          ? 0
          : (int)Math.Min(required, buffer.Length * 2L + MinimumReadHint);
    }
  }

  // required is the total number of bytes the frame in progress needs (length prefix included), or 0 when
  // even the length prefix has not arrived yet.
  bool TryReadFrame(
      ReadOnlySequence<byte> buffer,
      out SocketFrame frame,
      out SequencePosition consumed,
      out long required)
  {
    frame = null;
    consumed = buffer.Start;
    required = 0;
    var reader = new SequenceReader<byte>(buffer);
    if (!reader.TryReadBigEndian(out int length))
      return false;

    // With descriptors negotiated, the prefix's top bits count the descriptors that came with the frame.
    var descriptors = Descriptors is { Negotiated: true };
    var descriptorCount = 0;
    if (descriptors)
    {
      descriptorCount = (int)((uint)length >> SocketWire.DescriptorCountShift);
      length &= SocketWire.FrameLengthMask;
    }

    if (length < 2 || length > MaxFrameSizeBytes)
      throw new SocketProtocolException(SocketProtocolError.PayloadTooLarge, "Frame size is invalid.");

    if (reader.Remaining < length)
    {
      required = 4L + length;
      return false;
    }

    var body = buffer.Slice(reader.Position, length);
    consumed = buffer.GetPosition(length, reader.Position);
    frame = descriptors
        ? DecodeWithDescriptors(body, descriptorCount)
        : DecodeBody(body, alias: null);
    BytesRead += 4L + length;
    return true;
  }

  // Decodes a frame of a connection that passes descriptors, with the descriptors that came with it. Only a
  // descriptor request and a successful reply to one may carry them.
  SocketFrame DecodeWithDescriptors(ReadOnlySequence<byte> body, int count)
  {
    var descriptors = Descriptors.TakeFrameDescriptors(BytesRead, count, out var refused);
    if (descriptors is null && !refused)
      return DecodeBody(body, alias: null);

    DescriptorFrame frame = null;
    try
    {
      frame = (DescriptorFrame)DecodeBody(body, alias: null, carriesDescriptors: true);
      if (!SocketWire.MayCarryDescriptors(frame))
        throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Only descriptor requests and their successful replies carry file descriptors.");
      frame.ReceivedDescriptors = descriptors;
      frame.DescriptorsRefused = refused;
      return frame;
    }
    catch
    {
      frame?.ReleasePayload();
      descriptors?.Dispose();
      throw;
    }
  }

  // Decodes one frame body. When alias is the array the body lives in (a reassembled chunked frame, which
  // nobody else uses), the payload is exposed in place instead of being copied. A frame that came with
  // descriptors is made as a DescriptorFrame, to hold them.
  internal SocketFrame DecodeBody(ReadOnlySequence<byte> body, byte[] alias, bool carriesDescriptors = false)
  {
    var reader = new SequenceReader<byte>(body);
    var kind = (SocketMessageKind)ReadByte(ref reader);
    if (kind is not (SocketMessageKind.Request or SocketMessageKind.Response) && !Enum.IsDefined(kind))
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Unknown frame kind.");

    int flags = ReadByte(ref reader);
    var frame = carriesDescriptors ? new DescriptorFrame() : SocketFrame.RentIncoming();
    frame.Kind = kind;
    frame.MessageId = SocketWire.UnZigZag(ReadVarint(ref reader));
    frame.Ok = (flags & SocketWire.Ok) != 0;
    frame.Flags = flags & SocketFrameFlags.Known;

    if ((flags & SocketWire.HasMethod) != 0)
      ReadMethod(ref reader, frame);
    if ((flags & SocketWire.HasDeadline) != 0)
      frame.DeadlineMs = ReadInt32(ref reader);
    if ((flags & SocketWire.HasIdempotencyKey) != 0)
      frame.IdempotencyKey = ReadString(ref reader);
    if ((flags & SocketWire.HasValue) != 0)
      frame.Value = ReadValue(ref reader);
    if ((flags & SocketWire.HasError) != 0)
    {
      var index = ReadVarint(ref reader);
      frame.ErrorCode = index == 0 ? ReadString(ref reader) : SocketWire.ErrorCodeAt(index);
      frame.ErrorMessage = ReadString(ref reader);
    }

    if (kind == SocketMessageKind.Chunk)
    {
      frame.OriginalKind = (SocketMessageKind)ReadByte(ref reader);
      frame.ChunkIndex = ReadInt32(ref reader);
      frame.ChunkCount = ReadInt32(ref reader);
      frame.TotalPayloadLength = ReadInt32(ref reader);
    }

    if (kind == SocketMessageKind.Request && alias is null && !carriesDescriptors && !frame.IsCompressed &&
        BorrowRequestBuffer?.Invoke(frame, checked((int)reader.Remaining)) is { } buffer)
    {
      reader.UnreadSequence.CopyTo(buffer);
      frame.SetPayload(SocketPayload.Wrap(buffer, (int)reader.Remaining));
      return FinishFrame(frame);
    }

    var pooled = kind == SocketMessageKind.Response && alias is null && PoolPayload?.Invoke(frame) == true;
    frame.SetPayload(ReadPayload(ref reader, kind, alias, pooled));
    return FinishFrame(frame);
  }

  void ReadMethod(ref SequenceReader<byte> reader, SocketFrame frame)
  {
    var code = ReadVarint(ref reader);
    if (code == 0)
    {
      frame.Service = ReadMethodName(ref reader);
      frame.Operation = ReadMethodName(ref reader);
      return;
    }

    var id = code >> 1;
    if ((code & 1) != 0)
    {
      // Definitions arrive in order, numbered from 1, so the table only ever grows by one.
      if (id != (ulong)Methods.Count + 1 || id > SocketWire.MaxMethods)
        throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Frame defines a method out of order or past the limit.");

      frame.Service = ReadMethodName(ref reader);
      frame.Operation = ReadMethodName(ref reader);
      Methods.Add((frame.Service, frame.Operation));
      return;
    }

    if (id == 0 || id > (ulong)Methods.Count)
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Frame references an undefined method.");

    (frame.Service, frame.Operation) = Methods[(int)id - 1];
  }

  static string ReadMethodName(ref SequenceReader<byte> reader)
  {
    var length = ReadVarint(ref reader);
    if (length > SocketWire.MaxMethodNameBytes)
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Method name exceeds the limit.");
    return ReadStringBytes(ref reader, length);
  }

  static SocketPayload ReadPayload(ref SequenceReader<byte> reader, SocketMessageKind kind, byte[] alias, bool pooled)
  {
    var length = checked((int)reader.Remaining);
    if (length == 0)
      return SocketPayload.Empty;

    if (alias is not null && kind != SocketMessageKind.StreamItem)
    {
      var offset = checked((int)reader.Consumed);
      reader.Advance(length);
      return SocketPayload.Wrap(alias, offset, length);
    }

    var source = reader.UnreadSequence;
    SocketPayload payload;
    if (kind is SocketMessageKind.StreamItem or SocketMessageKind.Chunk || pooled)
    {
      // Pooled: stream data (the pull stream returns the buffer once the application has read it), chunks of
      // a large message (returned once it is reassembled), and a typed request's response (returned once it
      // has been deserialized).
      payload = SocketPayload.Rent(length);
      source.CopyTo(System.Runtime.InteropServices.MemoryMarshal.AsMemory(payload.Memory).Span);
    }
    else
    {
      // Uninitialized: every byte is overwritten by the copy before anything can read it.
      var value = GC.AllocateUninitializedArray<byte>(length);
      source.CopyTo(value);
      payload = SocketPayload.Wrap(value);
    }

    reader.Advance(length);
    return payload;
  }

  // Final step of every decode. A compressed payload is left compressed (see SocketCompression): the
  // connection decompresses it where it is used, not on the read loop. Only support is checked here.
  SocketFrame FinishFrame(SocketFrame frame)
  {
    if (frame.IsCompressed && compression != SocketPayloadCompression.Brotli)
    {
      frame.ReleasePayload();
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Compressed payload is not supported by this peer.");
    }

    return frame;
  }

  static byte ReadByte(ref SequenceReader<byte> reader)
  {
    if (!reader.TryRead(out var value))
      throw Truncated();
    return value;
  }

  static ulong ReadVarint(ref SequenceReader<byte> reader)
  {
    ulong value = 0;
    for (var shift = 0; shift < 64; shift += 7)
    {
      var b = ReadByte(ref reader);
      value |= (ulong)(b & 0x7F) << shift;
      if ((b & 0x80) == 0)
        return value;
    }

    throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Frame contains an invalid varint.");
  }

  static int ReadValue(ref SequenceReader<byte> reader)
  {
    var value = SocketWire.UnZigZag(ReadVarint(ref reader));
    if (value is < int.MinValue or > int.MaxValue)
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Frame value is out of range.");
    return (int)value;
  }

  static int ReadInt32(ref SequenceReader<byte> reader)
  {
    var value = ReadVarint(ref reader);
    if (value > int.MaxValue)
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Frame field is out of range.");
    return (int)value;
  }

  static string ReadString(ref SequenceReader<byte> reader)
  {
    return ReadStringBytes(ref reader, ReadVarint(ref reader));
  }

  static string ReadStringBytes(ref SequenceReader<byte> reader, ulong length)
  {
    if (length > (ulong)reader.Remaining)
      throw Truncated();
    if (length == 0)
      return string.Empty;

    var value = Encoding.UTF8.GetString(reader.UnreadSequence.Slice(0, (long)length));
    reader.Advance((long)length);
    return value;
  }

  static SocketProtocolException Truncated()
  {
    return new SocketProtocolException(SocketProtocolError.ProtocolError, "Frame is truncated.");
  }
}
