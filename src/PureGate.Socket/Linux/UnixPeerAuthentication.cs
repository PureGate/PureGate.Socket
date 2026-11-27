using System.Net.Sockets;
using PureGate.Socket.Protocol;

namespace PureGate.Socket.Linux;

/// <summary>Requires a kernel peer identity on a Linux Unix domain connection.</summary>
public sealed class UnixPeerAuthentication
{
  /// <summary>Requires a snapshot of the peer's supplementary groups as well.</summary>
  public bool IncludeSupplementaryGroups { get; init; }

  /// <summary>Optionally authorizes the protocol node ID against the kernel identity before the peer is published.</summary>
  public Func<UnixPeerCredentials, string, CancellationToken, ValueTask<bool>> AuthorizePeerAsync { get; init; }

  internal static void Validate(AddressFamily family)
  {
    if (!OperatingSystem.IsLinux() || family != AddressFamily.Unix)
      throw new PlatformNotSupportedException("Kernel peer authentication requires a Linux Unix domain socket.");
  }

  internal async ValueTask VerifyAsync(UnixPeerCredentials credentials, string nodeId, CancellationToken cancellationToken)
  {
    if (AuthorizePeerAsync is { } authorize && !await authorize(credentials, nodeId, cancellationToken))
      throw new SocketProtocolException(SocketProtocolError.Unauthorized, "Unix peer identity was rejected.");
  }
}
