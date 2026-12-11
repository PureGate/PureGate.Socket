using System.Net;
using System.Net.Sockets;
using PureGate.Socket.Linux;

namespace PureGate.Socket.Transport;

public sealed partial class SocketPeer
{
  /// <summary>
  /// The address of the remote end of the connection, read once when the connection was established and still
  /// reported after it closes. For TCP, an <see cref="IPEndPoint"/> as the socket reports it; under a stream
  /// filter such as TLS, the address of the socket beneath it. For a Unix domain connection, the
  /// <see cref="UnixDomainSocketEndPoint"/> the remote's socket is bound to (a path or an abstract name), or null
  /// when it is bound to none. A connecting client's socket usually is not, so this is null on the end that
  /// accepted it and the listener's path on the client; both ends of a socket pair report null. Identify a Unix
  /// client by <see cref="UnixPeerCredentials"/>. Null too when the address could not be read, as when the
  /// connection was reset while it was established.
  /// </summary>
  public EndPoint RemoteEndPoint { get; }

  /// <summary>
  /// The address of this end of the connection, read and reported as <see cref="RemoteEndPoint"/> is. On the end
  /// that accepted a Unix domain connection, the listener's path; null on the end that connected, unless its
  /// socket was bound.
  /// </summary>
  public EndPoint LocalEndPoint { get; }

  // What SocketConnector and SocketListener hand a peer is its socket, the TcpClient around it, or an
  // AuthenticatedUnixConnection around it.
  static (EndPoint Local, EndPoint Remote) ReadEndPoints(IDisposable connection)
  {
    var socket = connection switch
    {
      AuthenticatedUnixConnection authenticated => authenticated.Connection as System.Net.Sockets.Socket,
      TcpClient client => client.Client,
      _ => connection as System.Net.Sockets.Socket
    };
    if (socket is null)
      return (null, null);

    var local = ReadEndPoint(socket, remote: false);
    var remote = ReadEndPoint(socket, remote: true);
    // .NET 6 and 7 report the listener's own path as the remote address of every Unix domain connection they
    // accept. No Unix domain connection has the same address at both ends, so that one is not the remote's.
    if (remote is UnixDomainSocketEndPoint && string.Equals(remote.ToString(), local?.ToString(), StringComparison.Ordinal))
      remote = null;
    return (local, remote);
  }

  // Null for a Unix domain socket bound to no address, and when the socket cannot tell.
  static EndPoint ReadEndPoint(System.Net.Sockets.Socket socket, bool remote)
  {
    try
    {
      var endpoint = remote ? socket.RemoteEndPoint : socket.LocalEndPoint;
      return endpoint is UnixDomainSocketEndPoint && string.IsNullOrEmpty(endpoint.ToString()) ? null : endpoint;
    }
    catch
    {
      return null;
    }
  }
}
