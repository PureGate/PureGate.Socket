using System.Net.Sockets;
using Microsoft.Win32.SafeHandles;
using PureGate.Socket.Framing;
using PureGate.Socket.Protocol;
using PureGate.Socket.Transport;
using NetSocket = System.Net.Sockets.Socket;

namespace PureGate.Socket.Linux;

// The stream of a Linux Unix domain connection that offers file descriptor passing (SCM_RIGHTS). Bytes move
// as on a NetworkStream, in reads and writes just as large; descriptors travel beside them:
//
// - Receiving: every read is one recvmsg with room for descriptors. Linux delivers a descriptor set with
//   the read that reaches the first byte of the sendmsg that carried it, and never two sets in one read. So
//   each set is queued with the stream range of its read, and the frame reader hands it to the frame whose
//   length prefix announces it, which must start inside that range (TakeFrameDescriptors).
// - Sending: the connection's writer queues a frame's descriptors with the frame's stream offset
//   (QueueSend). Writes go out as on a plain stream, except that each frame with descriptors starts a
//   sendmsg of its own that carries them.
//
// Until the handshake decides, reads already go through recvmsg, so descriptors the remote sends right
// after the handshake stay with their frames. When the remote does not take part, the stream turns plain.
sealed class UnixDescriptorStream : NetworkStream
{
  enum StreamMode
  {
    Handshake,
    Descriptors,
    Plain
  }

  readonly SafeSocketHandle Handle;
  readonly int MaxHeld;
  readonly Lock Sync = new();
  // Received sets the frame reader has not claimed yet, oldest first. The read loop adds and takes them.
  readonly Queue<ReceivedDescriptors> Received = new();
  // Descriptors to send, by stream offset of their frame. The writer adds them under the connection's write
  // lock, before the flusher can reach the frame's bytes; the flusher takes them.
  readonly Queue<(long Offset, UnixDescriptorAttachment Descriptors)> Sends = new();
  readonly SafeFileHandle[] Scratch = new SafeFileHandle[SocketWire.MaxDescriptorsPerFrame];
  readonly byte[] PeekBuffer = new byte[1];
  volatile StreamMode Mode;
  // Bytes read and written since the stream was created and since the handshake decided, respectively:
  // the read offset matches the frame reader's count, the write offset the connection writer's.
  long ReadOffset;
  long WriteOffset;
  int ReceivedCount;
  int SendCount;
  int Held;
  bool Drained;
  bool Disposed;

  internal UnixDescriptorStream(NetSocket socket, int maxHeldDescriptors) : base(socket, ownsSocket: true)
  {
    Handle = socket.SafeHandle;
    MaxHeld = maxHeldDescriptors;
  }

  readonly record struct ReceivedDescriptors(long Start, long End, int Count, UnixFileDescriptorSet Set);

  // Both ends agreed to pass descriptors.
  internal bool Negotiated => Mode == StreamMode.Descriptors;

  // Throws unless a connection can pass descriptors: Linux, a Unix domain socket, and no stream filter (the
  // descriptors travel on the socket itself, beside the bytes a filter would transform).
  internal static void Validate(AddressFamily family, ISocketStreamFilter filter)
  {
    if (!OperatingSystem.IsLinux() || family != AddressFamily.Unix)
      throw new PlatformNotSupportedException("File descriptor passing requires a Linux Unix domain socket.");
    if (filter is not NoSocketStreamFilter)
      throw new InvalidOperationException("File descriptor passing requires a connection without a stream filter.");
  }

  // Called once the handshake has decided, before the connection reads or writes anything else. Without
  // agreement the stream turns plain, and any descriptors that arrived are closed.
  internal void FinishHandshake(bool negotiated)
  {
    Mode = negotiated ? StreamMode.Descriptors : StreamMode.Plain;
    if (!negotiated)
    {
      lock (Sync)
        CloseReceived();
    }
  }

  public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
  {
    if (Mode == StreamMode.Plain)
      return base.ReadAsync(buffer, cancellationToken);
    if (buffer.IsEmpty)
      return WaitForDataAsync(cancellationToken);
    // After a short read the socket was drained, and another recvmsg now would only find it empty.
    if (!Drained && TryRead(buffer.Span, out var read))
      return new ValueTask<int>(read);
    return ReadWhenReadyAsync(buffer, cancellationToken);
  }

  async ValueTask<int> ReadWhenReadyAsync(Memory<byte> buffer, CancellationToken cancellationToken)
  {
    while (true)
    {
      await WaitForDataAsync(cancellationToken);
      if (TryRead(buffer.Span, out var read))
        return read;
    }
  }

  // The runtime waits for data without consuming any: a peeked byte leaves descriptors where they are, for
  // the recvmsg that follows. Completes with 0, at the end of the stream too.
  async ValueTask<int> WaitForDataAsync(CancellationToken cancellationToken)
  {
    await Socket.ReceiveAsync(PeekBuffer, SocketFlags.Peek, cancellationToken);
    return 0;
  }

  // The other overloads lead to the two above, so no read can miss descriptors and no write can skip them.
  // Synchronous I/O is for the plain mode only.
  public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
      ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

  public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
      WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

  public override int Read(Span<byte> buffer) =>
      Mode == StreamMode.Plain ? base.Read(buffer) : throw SynchronousIo();

  public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

  public override void Write(ReadOnlySpan<byte> buffer)
  {
    if (Mode != StreamMode.Plain)
      throw SynchronousIo();
    base.Write(buffer);
  }

  public override void Write(byte[] buffer, int offset, int count) => Write(buffer.AsSpan(offset, count));

  static NotSupportedException SynchronousIo() =>
      new("A connection that passes file descriptors reads and writes asynchronously only.");

  bool TryRead(Span<byte> buffer, out int read)
  {
    if (!LinuxUnixSocket.TryReceiveCore(Handle, buffer, Scratch, out read, out var count))
      return false;
    Drained = read < buffer.Length;
    if (count != 0)
      Keep(ReadOffset, ReadOffset + read, count);
    ReadOffset += read;
    return true;
  }

  // A read in [start, end) brought descriptors: queued for the frame that announces them. Over budget, they
  // are closed at once and the frame is refused.
  void Keep(long start, long end, int count)
  {
    var handles = Scratch.AsSpan(0, count).ToArray();
    Array.Clear(Scratch, 0, count);
    UnixFileDescriptorSet set = null;
    lock (Sync)
    {
      if (!Disposed)
      {
        // Only this reader adds to Held, so the room it sees cannot shrink before the add.
        if (Volatile.Read(ref Held) + count <= MaxHeld)
        {
          Interlocked.Add(ref Held, count);
          set = new UnixFileDescriptorSet(handles, this);
        }
        Received.Enqueue(new ReceivedDescriptors(start, end, count, set));
        Volatile.Write(ref ReceivedCount, Received.Count);
      }
    }

    if (set is null)
    {
      foreach (var handle in handles)
        handle.Dispose();
    }
  }

  // The frame reader calls this for every frame of a negotiated connection, in stream order, with the
  // frame's stream offset and the descriptor count its length prefix announces. Returns the frame's
  // descriptors, or null with refused set when they came over budget and were closed. Descriptors that are
  // announced but missing, that came with another frame, or that no frame announces break the protocol.
  internal UnixFileDescriptorSet TakeFrameDescriptors(long frameStart, int count, out bool refused)
  {
    refused = false;
    if (Volatile.Read(ref ReceivedCount) == 0)
      return count == 0 ? null : throw Missing();

    lock (Sync)
    {
      if (!Received.TryPeek(out var next))
        return count == 0 ? null : throw Missing();
      if (next.End <= frameStart)
        throw ProtocolError("File descriptors arrived that no frame announced.");
      if (count == 0)
        return null;
      if (next.Start > frameStart || next.Count != count)
        throw Missing();

      Received.Dequeue();
      Volatile.Write(ref ReceivedCount, Received.Count);
      refused = next.Set is null;
      return next.Set;
    }

    static SocketProtocolException Missing() =>
        ProtocolError("A frame announced file descriptors that did not come with it.");
  }

  internal void ReleaseHeld(int count) => Interlocked.Add(ref Held, -count);

  // The connection's writer, under its write lock: the frame encoded at stream offset `offset` goes out with
  // these descriptors. Takes the attachment over.
  internal void QueueSend(long offset, UnixDescriptorAttachment descriptors)
  {
    lock (Sync)
    {
      if (!Disposed)
      {
        Sends.Enqueue((offset, descriptors));
        Volatile.Write(ref SendCount, Sends.Count);
        return;
      }
    }

    descriptors.Release();
  }

  public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
  {
    if (Mode != StreamMode.Descriptors)
      return base.WriteAsync(buffer, cancellationToken);
    // Descriptors are queued before the flusher takes their frame's bytes, so none can be due in a buffer
    // that finds the queue empty.
    if (Volatile.Read(ref SendCount) == 0)
    {
      WriteOffset += buffer.Length;
      return base.WriteAsync(buffer, cancellationToken);
    }
    return WriteWithDescriptorsAsync(buffer, cancellationToken);
  }

  async ValueTask WriteWithDescriptorsAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken)
  {
    while (!buffer.IsEmpty)
    {
      // The next run of bytes: up to the next frame with descriptors, and that frame's run carries them.
      var end = WriteOffset + buffer.Length;
      var runEnd = end;
      UnixDescriptorAttachment descriptors = null;
      lock (Sync)
      {
        if (Sends.TryPeek(out var send) && send.Offset < end)
        {
          if (send.Offset < WriteOffset)
            throw new InvalidOperationException("File descriptors were queued for bytes already sent.");
          if (send.Offset > WriteOffset)
          {
            runEnd = send.Offset;
          }
          else
          {
            descriptors = Sends.Dequeue().Descriptors;
            Volatile.Write(ref SendCount, Sends.Count);
            if (Sends.TryPeek(out var after) && after.Offset < end)
              runEnd = after.Offset;
          }
        }
      }

      var run = buffer[..(int)(runEnd - WriteOffset)];
      int written;
      if (descriptors is null)
      {
        await base.WriteAsync(run, cancellationToken);
        written = run.Length;
      }
      else
      {
        try
        {
          written = await SendWithDescriptorsAsync(run, descriptors, cancellationToken);
        }
        finally
        {
          // Sent with the first byte, or the connection is failing: either way they are no longer needed.
          descriptors.Release();
        }
      }

      WriteOffset += written;
      buffer = buffer[written..];
    }
  }

  // One sendmsg with the descriptors; returns how many bytes it took (the rest goes out as plain bytes).
  async ValueTask<int> SendWithDescriptorsAsync(
      ReadOnlyMemory<byte> bytes, UnixDescriptorAttachment descriptors, CancellationToken cancellationToken)
  {
    while (true)
    {
      if (LinuxUnixSocket.TrySendCore(Handle, bytes.Span, descriptors.Span, out var sent))
        return sent;
      await LinuxUnixSocket.WaitWritableAsync(Handle, cancellationToken);
    }
  }

  protected override void Dispose(bool disposing)
  {
    if (disposing)
    {
      lock (Sync)
      {
        Disposed = true;
        CloseReceived();
        while (Sends.TryDequeue(out var send))
          send.Descriptors.Release();
        Volatile.Write(ref SendCount, 0);
      }
    }
    base.Dispose(disposing);
  }

  // Under Sync.
  void CloseReceived()
  {
    while (Received.TryDequeue(out var received))
      received.Set?.Dispose();
    Volatile.Write(ref ReceivedCount, 0);
  }

  static SocketProtocolException ProtocolError(string message) =>
      new(SocketProtocolError.ProtocolError, message);
}
