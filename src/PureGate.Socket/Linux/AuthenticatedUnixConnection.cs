namespace PureGate.Socket.Linux;

// Only authenticated Unix peers need an owner that also carries credentials.
internal sealed class AuthenticatedUnixConnection(IDisposable connection, UnixPeerCredentials credentials) : IDisposable
{
  internal UnixPeerCredentials Credentials { get; } = credentials;

  // The connected socket.
  internal IDisposable Connection { get; } = connection;

  public void Dispose() => Connection.Dispose();
}
