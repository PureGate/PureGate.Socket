using PureGate.Socket.Observability;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using PureGate.Socket.Framing;
using PureGate.Socket.Handling;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;
using PureGate.Socket.Serialization;

namespace PureGate.Socket.Transport;

public sealed class SocketConnector(SocketFabricOptions options, UnixPeerAuthentication unixPeerAuthentication)
{
  readonly SocketFabricOptions Options = (options ?? new SocketFabricOptions()).Normalize();

  public SocketConnector(SocketFabricOptions options = null) : this(options, null)
  {
  }

  // Accepts IP, DNS and Unix domain endpoints. A host name is resolved on every call, so a reconnect
  // follows an address change, and each resolved address is tried in turn. HandshakeTimeout covers
  // resolution, connecting and the handshake together. A connect that HandshakeTimeout ends throws
  // SocketException(TimedOut), like any other unreachable node; only the caller's own token throws
  // OperationCanceledException.
  public ValueTask<SocketPeer> ConnectAsync(
      EndPoint endpoint,
      ISocketPeerHandler handler,
      CancellationToken cancellationToken = default) =>
      endpoint is UnixDomainSocketEndPoint unixEndpoint
          ? ConnectUnixPeerAsync(unixEndpoint, handler, cancellationToken)
          : ConnectTcpPeerAsync(endpoint, handler, cancellationToken);

  async ValueTask<SocketPeer> ConnectTcpPeerAsync(
      EndPoint endpoint, ISocketPeerHandler handler, CancellationToken cancellationToken)
  {
    ArgumentNullException.ThrowIfNull(endpoint);
    TcpClient client = null;
    Stream stream = null;

    try
    {
      ValidateFamily(endpoint.AddressFamily);
      using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
      timeout.CancelAfter(Options.HandshakeTimeout);
      try
      {
        client = await ConnectTcpAsync(endpoint, Options.SocketBufferBytes, timeout.Token);
        stream = await Options.StreamFilter.WrapClientAsync(client.GetStream(), Options.NodeId, timeout.Token);
        var reader = SocketPeer.CreateReader(stream, Options);
        var (remoteNodeId, remoteWindow) = await RunClientHandshakeAsync(stream, reader, null, timeout.Token);
        return new SocketPeer(client, stream, reader, Options.NodeId, remoteNodeId, remoteWindow, Options, handler);
      }
      // HandshakeTimeout ended it, not the caller: an unreachable node, at any step.
      catch (OperationCanceledException) when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
      {
        throw new SocketException((int)SocketError.TimedOut);
      }
    }
    catch (Exception ex)
    {
      SocketMetrics.HandshakeFailed("client", ex);
      try
      {
        stream?.Dispose();
      }
      finally
      {
        client?.Dispose();
      }
      throw;
    }
  }

  /// <summary>
  /// Runs the client side of the handshake on a stream socket that is already connected: one end of a
  /// socket pair, a descriptor inherited from a parent process, or one received over another connection
  /// (<see cref="LinuxUnixSocket.AdoptSocket"/>). The other end runs the server side
  /// (<see cref="SocketListener.AcceptAsync(System.Net.Sockets.Socket, ISocketPeerHandler, CancellationToken)"/>).
  /// The socket is the peer's from the call on, and is closed when the handshake fails; only argument errors,
  /// thrown first, leave it to the caller. HandshakeTimeout applies as it does to connecting to an endpoint.
  /// </summary>
  public async ValueTask<SocketPeer> ConnectAsync(
      System.Net.Sockets.Socket connected,
      ISocketPeerHandler handler,
      CancellationToken cancellationToken = default)
  {
    SocketPeer.ValidateConnectedSocket(connected, nameof(connected));
    ValidateFamily(connected.AddressFamily);
    try
    {
      using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
      timeout.CancelAfter(Options.HandshakeTimeout);
      try
      {
        if (connected.AddressFamily != AddressFamily.Unix)
          connected.NoDelay = true;
        return await StartPeerAsync(connected, handler, timeout.Token);
      }
      catch (OperationCanceledException) when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
      {
        throw new SocketException((int)SocketError.TimedOut);
      }
    }
    catch (Exception ex)
    {
      SocketMetrics.HandshakeFailed("client", ex);
      connected.Dispose();
      throw;
    }
  }

  async ValueTask<SocketPeer> ConnectUnixPeerAsync(
      UnixDomainSocketEndPoint endpoint, ISocketPeerHandler handler, CancellationToken cancellationToken)
  {
    System.Net.Sockets.Socket socket = null;
    try
    {
      ValidateFamily(AddressFamily.Unix);
      using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
      timeout.CancelAfter(Options.HandshakeTimeout);
      try
      {
        socket = new System.Net.Sockets.Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
        await socket.ConnectAsync(endpoint, timeout.Token);
        return await StartPeerAsync(socket, handler, timeout.Token);
      }
      catch (OperationCanceledException) when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
      {
        throw new SocketException((int)SocketError.TimedOut);
      }
    }
    catch (Exception ex)
    {
      SocketMetrics.HandshakeFailed("client", ex);
      socket?.Dispose();
      throw;
    }
  }

  // Throws when this connector's options cannot be used on a connection of this family.
  void ValidateFamily(AddressFamily family)
  {
    if (unixPeerAuthentication is not null)
      UnixPeerAuthentication.Validate(family);
    if (Options.EnableUnixFileDescriptors)
      UnixDescriptorStream.Validate(family, Options.StreamFilter);
  }

  // The client side of the handshake on a connected socket, then its peer. On failure, closes the stream it
  // made; the caller closes the socket.
  async ValueTask<SocketPeer> StartPeerAsync(
      System.Net.Sockets.Socket socket, ISocketPeerHandler handler, CancellationToken cancellationToken)
  {
    Stream stream = null;
    try
    {
      var credentials = unixPeerAuthentication is null
          ? null
          : LinuxUnixSocket.GetPeerCredentials(socket, unixPeerAuthentication.IncludeSupplementaryGroups);
      stream = Options.EnableUnixFileDescriptors
          ? new UnixDescriptorStream(socket, Options.MaxHeldUnixFileDescriptors)
          : new NetworkStream(socket, ownsSocket: true);
      stream = await Options.StreamFilter.WrapClientAsync(stream, Options.NodeId, cancellationToken);
      var reader = SocketPeer.CreateReader(stream, Options);
      var (remoteNodeId, remoteWindow) = await RunClientHandshakeAsync(stream, reader, credentials, cancellationToken);
      IDisposable connection = credentials is null ? socket : new AuthenticatedUnixConnection(socket, credentials);
      return new SocketPeer(connection, stream, reader, Options.NodeId, remoteNodeId, remoteWindow, Options, handler);
    }
    catch
    {
      stream?.Dispose();
      throw;
    }
  }

  // cancellationToken must end: when a connect gets no answer, the addresses are tried again until it does.
  async ValueTask<TcpClient> ConnectTcpAsync(EndPoint endpoint, int socketBufferBytes, CancellationToken cancellationToken)
  {
    IPAddress[] addresses;
    int port;
    switch (endpoint)
    {
      case IPEndPoint ip:
        addresses = [ip.Address];
        port = ip.Port;
        break;
      case DnsEndPoint dns:
        addresses = await Dns.GetHostAddressesAsync(dns.Host, dns.AddressFamily, cancellationToken);
        port = dns.Port;
        if (addresses.Length == 0)
          throw new SocketException((int)SocketError.HostNotFound);
        break;
      default:
        throw new ArgumentException("Only IP, DNS and Unix domain endpoints are supported.", nameof(endpoint));
    }

    while (true)
    {
      SocketException lastFailure = null;
      var unanswered = false;
      foreach (var address in addresses)
      {
        // A socket whose connect failed cannot connect again, so each attempt takes a new one.
        var client = new TcpClient(address.AddressFamily) { NoDelay = true };
        SocketPeer.ApplySocketBuffers(client.Client, socketBufferBytes);
        var retriedHere = DisableSynRetransmissions(client.Client);
        try
        {
          var target = new IPEndPoint(address, port);
          if (OperatingSystem.IsLinux() && SocketPeer.OptimizeLocal(Options, address))
            await ConnectLocalAsync(client.Client, target, cancellationToken);
          else
            await client.ConnectAsync(target, cancellationToken);
          return client;
        }
        catch (SocketException ex)
        {
          client.Dispose();
          lastFailure = ex;
          unanswered |= retriedHere && ex.SocketErrorCode == SocketError.TimedOut;
        }
        catch
        {
          client.Dispose();
          throw;
        }
      }

      // Every address refused: no point trying again. One that got no answer may have lost its SYN, which
      // the OS no longer resends, so the round starts again from the first address.
      if (!unanswered)
        throw lastFailure ?? new SocketException((int)SocketError.HostNotFound);

      // An attempt with no answer normally takes the first timeout (about 1 s). Should a network driver report
      // the timeout sooner, this pause keeps the rounds from opening sockets non-stop.
      await Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken);
    }
  }

  // Keep the socket off the runtime event loop from the very first operation.
  // Nonblocking connect still observes the handshake deadline if the backlog fills.
  static async ValueTask ConnectLocalAsync(System.Net.Sockets.Socket socket, IPEndPoint target, CancellationToken cancellationToken)
  {
    cancellationToken.ThrowIfCancellationRequested();
    socket.Blocking = false;
    try
    {
      socket.Connect(target);
    }
    catch (SocketException ex) when (ex.SocketErrorCode is SocketError.WouldBlock or SocketError.InProgress)
    {
      if (!socket.Poll(0, SelectMode.SelectWrite))
        await LinuxUnixSocket.WaitWritableAsync(socket.SafeHandle, cancellationToken).ConfigureAwait(false);
      cancellationToken.ThrowIfCancellationRequested();
      var error = (int)socket.GetSocketOption(SocketOptionLevel.Socket, SocketOptionName.Error);
      if (error != 0)
        throw new SocketException(error);
      if (!socket.Connected)
        throw new SocketException((int)SocketError.NotConnected);
    }
    socket.Blocking = true;
  }

  // SIO_TCP_INITIAL_RTO: keep the default first timeout (0xFFFF), no SYN retransmissions (0xFE).
  const int SioTcpInitialRto = unchecked((int)0x98000011);
  static readonly byte[] NoSynRetransmissions = [0xFF, 0xFF, 0xFE, 0x00];

  // Windows answers a refused connect by sending the SYN again, for about 2 s by default, before it fails.
  // With SYN retransmissions off, a refused connect fails at once, as on Linux; a connect that gets no
  // answer fails after the first timeout (about 1 s), and ConnectTcpAsync tries it again. So a silent
  // address costs about 1 s, not the whole HandshakeTimeout. Returns whether retransmissions are off: a
  // Windows version that rejects the setting keeps its own retries.
  static bool DisableSynRetransmissions(System.Net.Sockets.Socket socket)
  {
    if (!OperatingSystem.IsWindows())
      return false;
    try
    {
      socket.IOControl(SioTcpInitialRto, NoSynRetransmissions, null);
      return true;
    }
    catch (SocketException)
    {
      return false;
    }
  }

  async ValueTask<(string NodeId, int MessageWindow)> RunClientHandshakeAsync(
      Stream stream, SocketFrameReader reader, UnixPeerCredentials credentials, CancellationToken cancellationToken)
  {
    // Set when this side offers file descriptors: the hello offers them and the challenge says whether the
    // server takes part.
    var descriptors = stream as UnixDescriptorStream;
    var writer = new SocketFrameWriter(
        stream,
        Options.MaxHandshakeFrameBytes);
    var hello = await Options.Authenticator.CreateHelloAsync(
        Options.NodeId,
        SocketFabricOptions.CurrentProtocolVersion,
        cancellationToken);
    await writer.WriteAsync(new SocketFrame
    {
      Kind = SocketMessageKind.Event,
      Service = "socket",
      Operation = "hello",
      Value = descriptors is null ? 0 : SocketWire.DescriptorOffer,
      Payload = SocketHandshakeJson.Codec.Serialize(hello)
    }, cancellationToken);

    var challengeFrame = await reader.ReadAsync(cancellationToken);
    if (challengeFrame is null)
      throw new SocketProtocolException(SocketProtocolError.ConnectionClosed, "Connection closed during handshake.");
    if (challengeFrame.Kind != SocketMessageKind.Event
        || !string.Equals(challengeFrame.Service, "socket", StringComparison.Ordinal)
        || !string.Equals(challengeFrame.Operation, "challenge", StringComparison.Ordinal))
    {
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Invalid handshake challenge.");
    }

    if (!challengeFrame.Ok)
      throw new SocketProtocolException(challengeFrame.ErrorCode ?? SocketProtocolError.Unauthorized, challengeFrame.ErrorMessage ?? "Handshake rejected.");

    var challenge = SocketHandshakeJson.Codec.Deserialize<SocketHandshakeChallenge>(challengeFrame.PayloadMemory)
        ?? throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Invalid handshake challenge.");
    if (challenge.Version != SocketFabricOptions.CurrentProtocolVersion)
      throw new SocketProtocolException(SocketProtocolError.UnsupportedVersion, "Unsupported protocol version.");

    var challengeAuth = await Options.Authenticator.AuthenticateChallengeAsync(hello, challenge, cancellationToken);
    if (!challengeAuth.Succeeded)
      throw new SocketProtocolException(SocketProtocolError.Unauthorized, challengeAuth.Error);
    await Options.StreamFilter.VerifyRemoteNodeAsync(stream, challengeAuth.RemoteNodeId, cancellationToken);
    if (credentials is not null)
      await unixPeerAuthentication.VerifyAsync(credentials, challengeAuth.RemoteNodeId, cancellationToken);

    var proof = await Options.Authenticator.CreateProofAsync(
        Options.NodeId,
        hello,
        challenge,
        cancellationToken);
    await writer.WriteAsync(new SocketFrame
    {
      Kind = SocketMessageKind.Event,
      Service = "socket",
      Operation = "proof",
      Value = Options.MaxQueuedHandlers,
      Payload = SocketHandshakeJson.Codec.Serialize(proof)
    }, cancellationToken);

    var ready = await reader.ReadAsync(cancellationToken);
    if (ready is null)
      throw new SocketProtocolException(SocketProtocolError.ConnectionClosed, "Connection closed during handshake.");
    if (ready.Kind != SocketMessageKind.Event
        || !string.Equals(ready.Service, "socket", StringComparison.Ordinal)
        || !string.Equals(ready.Operation, "ready", StringComparison.Ordinal))
    {
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Invalid handshake response.");
    }

    if (!ready.Ok)
      throw new SocketProtocolException(ready.ErrorCode ?? SocketProtocolError.Unauthorized, ready.ErrorMessage ?? "Handshake rejected.");

    var window = SocketPeer.ReadHandshakeWindow(ready);
    var completionAuth = await Options.Authenticator.AuthenticateCompletionAsync(
        hello,
        challenge,
        proof,
        ReadHandshakeCompletion(ready),
        cancellationToken);
    if (!completionAuth.Succeeded)
      throw new SocketProtocolException(SocketProtocolError.Unauthorized, completionAuth.Error);

    descriptors?.FinishHandshake(challengeFrame.Value == SocketWire.DescriptorOffer);
    return (challengeAuth.RemoteNodeId, window);
  }

  // The server's completion that ready carries, or null when it carries none.
  static SocketHandshakeCompletion ReadHandshakeCompletion(SocketFrame ready)
  {
    if (ready.PayloadLength == 0)
      return null;
    try
    {
      var completion = SocketHandshakeJson.Codec.Deserialize<SocketHandshakeCompletion>(ready.PayloadMemory);
      if (completion is not null)
        return completion;
    }
    catch (JsonException)
    {
    }

    throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Invalid handshake completion.");
  }
}
