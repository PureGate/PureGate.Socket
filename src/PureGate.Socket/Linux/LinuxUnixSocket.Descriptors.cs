using System.Net.Sockets;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace PureGate.Socket.Linux;

public static partial class LinuxUnixSocket
{
  const int ScmRights = 1;
  const int ScmPidFd = 4;
  const int ScmThreadPidFd = 5;
  const int MsgControlTruncated = 0x08;
  const int MsgDontWait = 0x40;
  const int MsgNoSignal = 0x4000;
  const int MsgControlCloseOnExec = 0x40000000;

  public const int MaxDescriptorsPerMessage = 253;

  /// <summary>
  /// Turns a received socket descriptor (from <c>TakeFileDescriptors</c>, for example) into a
  /// <see cref="System.Net.Sockets.Socket"/> that owns it, without duplicating it. The handle gives up the
  /// descriptor: it ends up closed without closing the descriptor, and must not be in use elsewhere. Throws,
  /// leaving the handle as it was, when the handle is closed or does not hold a socket.
  /// </summary>
  public static System.Net.Sockets.Socket AdoptSocket(SafeFileHandle descriptor)
  {
    ArgumentNullException.ThrowIfNull(descriptor);
    if (!OperatingSystem.IsLinux())
      throw new PlatformNotSupportedException("This operation requires Linux.");
    if (descriptor.IsInvalid || descriptor.IsClosed)
      throw new ArgumentException("An open file descriptor is required.", nameof(descriptor));

    // For a moment both handles name the descriptor; exactly one of them is left owning it.
    var owned = new SafeSocketHandle(descriptor.DangerousGetHandle(), ownsHandle: true);
    try
    {
      if (!IsSocket(owned))
        throw new ArgumentException("The handle does not hold a socket.", nameof(descriptor));
      var socket = new System.Net.Sockets.Socket(owned);
      descriptor.SetHandleAsInvalid();
      return socket;
    }
    catch
    {
      owned.SetHandleAsInvalid();
      owned.Dispose();
      throw;
    }
  }

  static unsafe bool IsSocket(SafeSocketHandle handle)
  {
    const int soType = 3;
    int type;
    uint size = sizeof(int);
    return GetSocketOption(handle, SolSocket, soType, &type, &size) == 0;
  }

  /// <summary>
  /// Attempts a nonblocking send of bytes and optional borrowed file descriptors. False means the socket
  /// would block. After a successful partial send, send the remaining bytes with an empty descriptor span.
  /// The caller still owns every input handle.
  /// </summary>
  public static bool TrySend(
      System.Net.Sockets.Socket socket,
      ReadOnlySpan<byte> payload,
      ReadOnlySpan<SafeHandle> descriptors,
      out int bytesSent)
  {
    ValidateSocket(socket);
    if (payload.IsEmpty)
      throw new ArgumentException("At least one payload byte is required.", nameof(payload));
    ValidateDescriptorCapacity(descriptors.Length);
    return TrySendCore(socket.SafeHandle, payload, descriptors, out bytesSent);
  }

  // TrySend without the argument checks, for callers that made them once (UnixDescriptorStream).
  internal static unsafe bool TrySendCore(
      SafeSocketHandle socketHandle,
      ReadOnlySpan<byte> payload,
      ReadOnlySpan<SafeHandle> descriptors,
      out int bytesSent)
  {
    var controlSize = descriptors.IsEmpty ? 0 : ControlSpace(descriptors.Length);
    Span<byte> control = stackalloc byte[controlSize];
    control.Clear();
    var acquired = 0;
    try
    {
      if (!descriptors.IsEmpty)
      {
        var header = new ControlHeader
        {
          Length = (nuint)(sizeof(ControlHeader) + descriptors.Length * sizeof(int)),
          Level = SolSocket,
          Type = ScmRights
        };
        MemoryMarshal.AsRef<ControlHeader>(control) = header;
        var rawHandles = MemoryMarshal.Cast<byte, int>(control.Slice(sizeof(ControlHeader), descriptors.Length * sizeof(int)));
        for (var i = 0; i < descriptors.Length; i++)
        {
          var handle = descriptors[i] ?? throw new ArgumentNullException(nameof(descriptors));
          var added = false;
          handle.DangerousAddRef(ref added);
          acquired++;
          var descriptor = handle.DangerousGetHandle().ToInt64();
          if (handle.IsInvalid || (ulong)descriptor > int.MaxValue)
            throw new ArgumentException("Every handle must hold a valid file descriptor.", nameof(descriptors));
          rawHandles[i] = (int)descriptor;
        }
      }

      fixed (byte* data = payload)
      fixed (byte* ancillary = control)
      {
        var vector = new IoVector { Data = data, Length = (nuint)payload.Length };
        var message = new MessageHeader
        {
          Vectors = &vector,
          VectorCount = 1,
          Control = ancillary,
          ControlLength = (nuint)controlSize
        };
        while (true)
        {
          var sent = SendMessage(socketHandle, &message, MsgDontWait | MsgNoSignal);
          if (sent >= 0)
          {
            bytesSent = (int)sent;
            return true;
          }
          var error = Marshal.GetLastPInvokeError();
          if (error == Interrupted)
            continue;
          if (error != WouldBlock)
            throw NativeError("sendmsg", error);
          bytesSent = 0;
          return false;
        }
      }
    }
    finally
    {
      for (var i = 0; i < acquired; i++)
        descriptors[i].DangerousRelease();
    }
  }

  /// <summary>
  /// Attempts a nonblocking receive. False means the socket would block. A successful receive of zero
  /// bytes means EOF. The caller owns the first <paramref name="descriptorCount"/> returned handles.
  /// Truncated ancillary data consumes the bytes, releases any delivered descriptors and throws.
  /// Use this API as the socket's only reader so another read cannot consume ancillary data.
  /// </summary>
  public static bool TryReceive(
      System.Net.Sockets.Socket socket,
      Span<byte> payload,
      Span<SafeFileHandle> descriptors,
      out int bytesReceived,
      out int descriptorCount)
  {
    ValidateSocket(socket);
    if (payload.IsEmpty)
      throw new ArgumentException("Provide room for at least one payload byte.", nameof(payload));
    ValidateDescriptorCapacity(descriptors.Length);
    return TryReceiveCore(socket.SafeHandle, payload, descriptors, out bytesReceived, out descriptorCount);
  }

  // TryReceive without the argument checks, for callers that made them once (UnixDescriptorStream).
  internal static unsafe bool TryReceiveCore(
      SafeSocketHandle socketHandle,
      Span<byte> payload,
      Span<SafeFileHandle> descriptors,
      out int bytesReceived,
      out int descriptorCount)
  {
    var controlSize = descriptors.IsEmpty ? 0 : ControlSpace(descriptors.Length);
    Span<byte> control = stackalloc byte[controlSize];
    int flags;
    fixed (byte* data = payload)
    fixed (byte* ancillary = control)
    {
      var vector = new IoVector { Data = data, Length = (nuint)payload.Length };
      var message = new MessageHeader
      {
        Vectors = &vector,
        VectorCount = 1,
        Control = ancillary,
        ControlLength = (nuint)controlSize
      };
      while (true)
      {
        var received = ReceiveMessage(socketHandle, &message, MsgDontWait | MsgControlCloseOnExec);
        if (received >= 0)
        {
          bytesReceived = (int)received;
          control = control[..(int)message.ControlLength];
          flags = message.Flags;
          break;
        }
        var error = Marshal.GetLastPInvokeError();
        if (error == Interrupted)
          continue;
        if (error != WouldBlock)
          throw NativeError("recvmsg", error);
        bytesReceived = 0;
        descriptorCount = 0;
        return false;
      }
    }

    descriptorCount = ReadDescriptors(control, flags, descriptors);
    return true;
  }

  static unsafe int ReadDescriptors(ReadOnlySpan<byte> control, int flags, Span<SafeFileHandle> descriptors)
  {
    if (control.IsEmpty && (flags & MsgControlTruncated) == 0)
      return 0;

    // CMSG_SPACE padding can let the kernel place one more descriptor than the caller requested.
    Span<int> received = stackalloc int[MaxDescriptorsPerMessage + 1];
    var count = 0;
    var owned = 0;
    try
    {
      while (control.Length >= sizeof(ControlHeader))
      {
        var header = MemoryMarshal.Read<ControlHeader>(control);
        if (header.Length < (nuint)sizeof(ControlHeader) || header.Length > (nuint)control.Length)
          throw new IOException("The kernel returned an invalid ancillary data header.");
        var length = (int)header.Length;
        if (header.Level == SolSocket && header.Type == ScmRights)
        {
          var rawHandles = MemoryMarshal.Cast<byte, int>(control[sizeof(ControlHeader)..length]);
          rawHandles.CopyTo(received[count..]);
          count += rawHandles.Length;
        }
        else if (header.Level == SolSocket && header.Type is ScmPidFd or ScmThreadPidFd
            && length == sizeof(ControlHeader) + sizeof(int))
        {
          // A caller may have enabled automatic pidfds on the socket. Only SCM_RIGHTS handles are returned.
          Close(MemoryMarshal.Read<int>(control[sizeof(ControlHeader)..length]));
        }
        control = control[Math.Min(AlignControl(length), control.Length)..];
      }

      if ((flags & MsgControlTruncated) != 0 || count > descriptors.Length)
        throw new IOException("The received ancillary data exceeded the descriptor buffer.");
      for (; owned < count; owned++)
        descriptors[owned] = new SafeFileHandle((IntPtr)received[owned], ownsHandle: true);
      return owned;
    }
    catch
    {
      for (var i = 0; i < owned; i++)
      {
        descriptors[i].Dispose();
        descriptors[i] = null;
      }
      for (var i = owned; i < count; i++)
        Close(received[i]);
      throw;
    }
  }

  static void ValidateDescriptorCapacity(int count)
  {
    if (count > MaxDescriptorsPerMessage)
      throw new ArgumentOutOfRangeException("descriptors", "Too many file descriptors for a Unix socket message.");
  }

  static unsafe int ControlSpace(int count) => sizeof(ControlHeader) + AlignControl(count * sizeof(int));

  static int AlignControl(int length) => (length + IntPtr.Size - 1) & -IntPtr.Size;

  [StructLayout(LayoutKind.Sequential)]
  unsafe struct IoVector
  {
    public byte* Data;
    public nuint Length;
  }

  [StructLayout(LayoutKind.Sequential)]
  unsafe struct MessageHeader
  {
    public void* Name;
    public uint NameLength;
    public IoVector* Vectors;
    public nuint VectorCount;
    public byte* Control;
    public nuint ControlLength;
    public int Flags;
  }

  [StructLayout(LayoutKind.Sequential)]
  struct ControlHeader
  {
    public nuint Length;
    public int Level;
    public int Type;
  }

#if NET7_0_OR_GREATER
  [LibraryImport("libc", EntryPoint = "sendmsg", SetLastError = true)]
  private static unsafe partial nint SendMessage(SafeSocketHandle socket, MessageHeader* message, int flags);

  [LibraryImport("libc", EntryPoint = "recvmsg", SetLastError = true)]
  private static unsafe partial nint ReceiveMessage(SafeSocketHandle socket, MessageHeader* message, int flags);

  [LibraryImport("libc", EntryPoint = "close")]
  private static partial int Close(int descriptor);
#else
  [DllImport("libc", EntryPoint = "sendmsg", SetLastError = true)]
  private static unsafe extern nint SendMessage(SafeSocketHandle socket, MessageHeader* message, int flags);

  [DllImport("libc", EntryPoint = "recvmsg", SetLastError = true)]
  private static unsafe extern nint ReceiveMessage(SafeSocketHandle socket, MessageHeader* message, int flags);

  [DllImport("libc", EntryPoint = "close")]
  private static extern int Close(int descriptor);
#endif
}
