using System.ComponentModel;
using System.Net.Sockets;
using System.Runtime.InteropServices;

namespace PureGate.Socket.Linux;

/// <summary>Linux Unix domain socket operations for caller-managed sockets.</summary>
public static partial class LinuxUnixSocket
{
  const int SolSocket = 1;
  const int SoPeerCred = 17;
  const int SoPeerGroups = 59;
  const int Interrupted = 4;
  const int WouldBlock = 11;
  const int RangeError = 34;

  /// <summary>Reads the kernel identity of the peer on a connected Linux Unix stream socket.</summary>
  public static unsafe UnixPeerCredentials GetPeerCredentials(
      System.Net.Sockets.Socket socket, bool includeSupplementaryGroups = false)
  {
    ValidateSocket(socket);
    if (!socket.Connected)
      throw new InvalidOperationException("The Unix domain socket must be connected.");
    var handle = socket.SafeHandle;
    PeerCredentials credentials = default;
    uint size = (uint)sizeof(PeerCredentials);
    if (GetSocketOption(handle, SolSocket, SoPeerCred, &credentials, &size) != 0)
      throw NativeError("getsockopt(SO_PEERCRED)", Marshal.GetLastPInvokeError());
    if (size != sizeof(PeerCredentials) || credentials.UserId == uint.MaxValue || credentials.GroupId == uint.MaxValue)
      throw new IOException("The socket has no kernel peer credentials.");

    return new UnixPeerCredentials(credentials.ProcessId, credentials.UserId, credentials.GroupId,
        includeSupplementaryGroups ? GetSupplementaryGroups(handle) : null);
  }

  static unsafe uint[] GetSupplementaryGroups(SafeSocketHandle socket)
  {
    const int maxGroupBytes = 65536 * sizeof(uint);
    var scratch = stackalloc uint[32];
    uint size = 32 * sizeof(uint);
    if (GetSocketOption(socket, SolSocket, SoPeerGroups, scratch, &size) == 0)
      return new ReadOnlySpan<uint>(scratch, GroupCount(size, 32 * sizeof(uint))).ToArray();

    var error = Marshal.GetLastPInvokeError();
    if (error != RangeError)
      throw NativeError("getsockopt(SO_PEERGROUPS)", error);

    var groups = new uint[GroupCount(size, maxGroupBytes)];
    fixed (uint* buffer = groups)
    {
      if (GetSocketOption(socket, SolSocket, SoPeerGroups, buffer, &size) != 0)
        throw NativeError("getsockopt(SO_PEERGROUPS)", Marshal.GetLastPInvokeError());
    }
    var count = GroupCount(size, (uint)groups.Length * sizeof(uint));
    return count == groups.Length ? groups : groups.AsSpan(0, count).ToArray();
  }

  static int GroupCount(uint bytes, uint capacity)
  {
    if (bytes > capacity || bytes % sizeof(uint) != 0)
      throw new IOException("The kernel returned an invalid supplementary group length.");
    return (int)(bytes / sizeof(uint));
  }

  static void ValidateSocket(System.Net.Sockets.Socket socket)
  {
    ArgumentNullException.ThrowIfNull(socket);
    if (!OperatingSystem.IsLinux())
      throw new PlatformNotSupportedException("This operation requires Linux.");
    if (socket.AddressFamily != AddressFamily.Unix || socket.SocketType != SocketType.Stream)
      throw new ArgumentException("A Unix domain stream socket is required.", nameof(socket));
  }

  static IOException NativeError(string operation, int error) =>
      new(operation + " failed.", new Win32Exception(error));

  [StructLayout(LayoutKind.Sequential)]
  struct PeerCredentials
  {
    public int ProcessId;
    public uint UserId;
    public uint GroupId;
  }

#if NET7_0_OR_GREATER
  [LibraryImport("libc", EntryPoint = "getsockopt", SetLastError = true)]
  private static unsafe partial int GetSocketOption(
      SafeSocketHandle socket, int level, int option, void* buffer, uint* length);
#else
  [DllImport("libc", EntryPoint = "getsockopt", SetLastError = true)]
  private static unsafe extern int GetSocketOption(
      SafeSocketHandle socket, int level, int option, void* buffer, uint* length);
#endif
}
