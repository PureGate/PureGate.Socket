using System.ComponentModel;
using System.Net.Sockets;
using System.Runtime.InteropServices;

namespace PureGate.Socket.Linux;

// Only used on opted-in plain loopback TCP. The reader already checks readiness,
// and a small write usually completes immediately. Try one nonblocking call before
// asking NetworkStream to arrange an asynchronous operation. The pipe still owns
// framing and the normal flusher still owns ordering and backpressure.
sealed partial class LinuxLoopbackStream(NetworkStream stream) : Stream
{
  const int MsgDontWait = 0x40;
  const int MsgNoSignal = 0x4000;
  const int WouldBlock = 11;
  const int Interrupted = 4;

  internal NetworkStream Inner => stream;

  public override unsafe ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
  {
    if (stream.CanRead && !buffer.IsEmpty && !cancellationToken.IsCancellationRequested)
    {
      fixed (byte* data = buffer.Span)
      {
        var count = Receive(stream.Socket.SafeHandle, data, (nuint)buffer.Length, MsgDontWait);
        if (count >= 0)
          return new ValueTask<int>((int)count);
        CheckError("recv");
      }
    }
    return stream.ReadAsync(buffer, cancellationToken);
  }

  public override unsafe ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
  {
    if (stream.CanWrite && !buffer.IsEmpty && !cancellationToken.IsCancellationRequested)
    {
      fixed (byte* data = buffer.Span)
      {
        var count = Send(stream.Socket.SafeHandle, data, (nuint)buffer.Length, MsgDontWait | MsgNoSignal);
        if (count == buffer.Length)
          return default;
        if (count < 0)
          CheckError("send");
        else
          buffer = buffer[(int)count..];
      }
    }
    return stream.WriteAsync(buffer, cancellationToken);
  }

  static void CheckError(string operation)
  {
    var error = Marshal.GetLastPInvokeError();
    if (error is not (WouldBlock or Interrupted))
      throw new IOException(operation + " failed.", new Win32Exception(error));
  }

  protected override void Dispose(bool disposing)
  {
    if (disposing)
      stream.Dispose();
    base.Dispose(disposing);
  }

  public override bool CanRead => stream.CanRead;
  public override bool CanWrite => stream.CanWrite;
  public override bool CanSeek => false;
  public override long Length => throw new NotSupportedException();
  public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
  public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
  public override void SetLength(long value) => throw new NotSupportedException();
  public override void Flush() => stream.Flush();
  public override int Read(byte[] buffer, int offset, int count) => stream.Read(buffer, offset, count);
  public override void Write(byte[] buffer, int offset, int count) => stream.Write(buffer, offset, count);

#if NET7_0_OR_GREATER
  [LibraryImport("libc", EntryPoint = "recv", SetLastError = true)]
  private static unsafe partial nint Receive(SafeSocketHandle socket, byte* address, nuint length, int flags);

  [LibraryImport("libc", EntryPoint = "send", SetLastError = true)]
  private static unsafe partial nint Send(SafeSocketHandle socket, byte* address, nuint length, int flags);
#else
  [DllImport("libc", EntryPoint = "recv", SetLastError = true)]
  private static unsafe extern nint Receive(SafeSocketHandle socket, byte* address, nuint length, int flags);

  [DllImport("libc", EntryPoint = "send", SetLastError = true)]
  private static unsafe extern nint Send(SafeSocketHandle socket, byte* address, nuint length, int flags);
#endif
}
