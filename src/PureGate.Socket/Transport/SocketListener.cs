using PureGate.Socket.Observability;
using System.Net;
using System.Net.Sockets;
using PureGate.Socket.Framing;
using PureGate.Socket.Handling;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;
using PureGate.Socket.Serialization;

namespace PureGate.Socket.Transport;

public sealed class SocketListener(SocketFabricOptions options, UnixPeerAuthentication unixPeerAuthentication) : IAsyncDisposable
{
  readonly SocketFabricOptions Options = (options ?? new SocketFabricOptions()).Normalize();
  readonly List<SocketPeer> Peers = [];
  readonly Lock Sync = new();
  // Cancelled when the listener is disposed: ends every handshake in progress.
  readonly CancellationTokenSource Lifetime = new();
  // Cancelled by StopAcceptingAsync and DisposeAsync: ends the accept loop.
  readonly CancellationTokenSource Accepting = new();
  System.Net.Sockets.Socket Listener;
  EndPoint BoundEndPoint;
  Task AcceptTask;
  // Handshakes in progress, each holding a slot against MaxPendingHandshakes and MaxConnections; under Sync.
  // A handshake that succeeds hands its slot to its peer, which counts as established from then on.
  int PendingHandshakes;
  // Set by DisposeAsync while handshakes are in progress: completes once the last one has ended.
  TaskCompletionSource HandshakesEnded;
  bool Disposed;
  // Set by StopAcceptingAsync: the listener cannot be bound or started from then on.
  bool StoppedAccepting;

  public SocketListener(SocketFabricOptions options = null) : this(options, null)
  {
  }

  // The bound endpoint, with the port the system chose when port 0 was asked for. Null before Bind; still
  // reported after DisposeAsync.
  public IPEndPoint EndPoint => BoundEndPoint as IPEndPoint;

  /// <summary>The bound IP or Unix domain endpoint. Available after binding and after disposal.</summary>
  public EndPoint LocalEndPoint => BoundEndPoint;

  // Reserves the endpoint without accepting anything: until StartAsync, connection attempts are refused at
  // once, so a caller learns the port (and can tell others about it) before it serves.
  public void Bind(IPEndPoint endpoint) => Bind((EndPoint)endpoint);

  /// <summary>Reserves an IP or Unix domain endpoint without listening for connections.</summary>
  public void Bind(EndPoint endpoint)
  {
    ArgumentNullException.ThrowIfNull(endpoint);
    lock (Sync)
    {
      EnsureUnbound();
      Listener = BindSocket(endpoint);
    }
  }

  System.Net.Sockets.Socket BindSocket(EndPoint endpoint)
  {
    var protocol = endpoint switch
    {
      IPEndPoint => ProtocolType.Tcp,
      UnixDomainSocketEndPoint => ProtocolType.Unspecified,
      _ => throw new ArgumentException("Only IP and Unix domain endpoints are supported.", nameof(endpoint))
    };
    ValidateFamily(endpoint.AddressFamily);

    var listener = new System.Net.Sockets.Socket(endpoint.AddressFamily, SocketType.Stream, protocol);
    try
    {
      // TCP connections inherit these before they are established.
      if (protocol == ProtocolType.Tcp)
        SocketPeer.ApplySocketBuffers(listener, Options.SocketBufferBytes);
      listener.Bind(endpoint);
      BoundEndPoint = listener.LocalEndPoint;
      return listener;
    }
    catch
    {
      listener.Dispose();
      throw;
    }
  }

  // Starts accepting connections on the endpoint given to Bind.
  public ValueTask StartAsync(
      ISocketPeerHandler handler,
      CancellationToken cancellationToken = default)
  {
    cancellationToken.ThrowIfCancellationRequested();
    lock (Sync)
    {
      if (Disposed)
        throw new ObjectDisposedException(nameof(SocketListener));
      if (StoppedAccepting)
        throw new InvalidOperationException(StoppedAcceptingMessage);
      if (Listener is null)
        throw new InvalidOperationException("Socket listener is not bound; call Bind first.");
      if (AcceptTask is not null)
        throw new InvalidOperationException("Socket listener is already started.");

      Listener.Listen((int)SocketOptionName.MaxConnections); // the system's largest backlog, as TcpListener uses
      BeginAccepting(handler);
    }

    return ValueTask.CompletedTask;
  }

  // Binds and starts accepting in one step.
  public ValueTask StartAsync(
      IPEndPoint endpoint,
      ISocketPeerHandler handler,
      CancellationToken cancellationToken = default) =>
      StartAsync((EndPoint)endpoint, handler, cancellationToken);

  /// <summary>Binds and starts accepting on an IP or Unix domain endpoint.</summary>
  public ValueTask StartAsync(
      EndPoint endpoint,
      ISocketPeerHandler handler,
      CancellationToken cancellationToken = default)
  {
    ArgumentNullException.ThrowIfNull(endpoint);
    cancellationToken.ThrowIfCancellationRequested();
    lock (Sync)
    {
      EnsureUnbound();
      var listener = BindSocket(endpoint);
      try
      {
        cancellationToken.ThrowIfCancellationRequested();
        listener.Listen((int)SocketOptionName.MaxConnections);
        Listener = listener;
        BeginAccepting(handler);
      }
      catch
      {
        Listener = null;
        BoundEndPoint = null;
        listener.Dispose();
        throw;
      }
    }
    return ValueTask.CompletedTask;
  }

  /// <summary>
  /// Starts accepting from an already-listening TCP or Unix domain stream socket.
  /// Ownership transfers on success. The caller retains ownership on failure.
  /// </summary>
  public ValueTask StartFromListenerAsync(
      System.Net.Sockets.Socket listener,
      ISocketPeerHandler handler,
      CancellationToken cancellationToken = default)
  {
    ArgumentNullException.ThrowIfNull(listener);
    cancellationToken.ThrowIfCancellationRequested();
    lock (Sync)
    {
      EnsureUnbound();
      var endpoint = listener.LocalEndPoint;
      if (listener.SocketType != SocketType.Stream
          || endpoint is not (IPEndPoint or UnixDomainSocketEndPoint)
          || (int)listener.GetSocketOption(SocketOptionLevel.Socket, SocketOptionName.AcceptConnection) != 1)
      {
        throw new ArgumentException("An already-listening TCP or Unix domain stream socket is required.", nameof(listener));
      }
      ValidateFamily(listener.AddressFamily);
      cancellationToken.ThrowIfCancellationRequested();

      Listener = listener;
      BoundEndPoint = endpoint;
      try
      {
        BeginAccepting(handler);
      }
      catch
      {
        Listener = null;
        BoundEndPoint = null;
        throw;
      }
    }
    return ValueTask.CompletedTask;
  }

  // Throws when this listener's options cannot be used on a connection of this family.
  void ValidateFamily(AddressFamily family)
  {
    if (unixPeerAuthentication is not null)
      UnixPeerAuthentication.Validate(family);
    if (Options.EnableUnixFileDescriptors)
      UnixDescriptorStream.Validate(family, Options.StreamFilter);
  }

  void EnsureUnbound()
  {
    if (Disposed)
      throw new ObjectDisposedException(nameof(SocketListener));
    if (StoppedAccepting)
      throw new InvalidOperationException(StoppedAcceptingMessage);
    if (Listener is not null)
      throw new InvalidOperationException("Socket listener is already bound.");
  }

  const string StoppedAcceptingMessage = "Socket listener has stopped accepting connections.";

  // Called under Sync once Listener is installed.
  void BeginAccepting(ISocketPeerHandler handler)
  {
    AcceptTask = Task.Run(() => AcceptLoopAsync(handler ?? EmptySocketPeerHandler.Shared));
  }

  async Task AcceptLoopAsync(ISocketPeerHandler handler)
  {
    var listener = Listener;
    var accepting = Accepting;
    var tcp = listener.AddressFamily != AddressFamily.Unix;
    while (!accepting.IsCancellationRequested)
    {
      System.Net.Sockets.Socket client = null;
      try
      {
        client = await listener.AcceptAsync(accepting.Token);
        if (tcp)
          client.NoDelay = true;
        if (!TryAdmit(client, out _))
        {
          client = null;
          continue;
        }

        _ = Task.Run(() => AcceptPeerAsync(client, handler));
      }
      catch (OperationCanceledException)
      {
        client?.Dispose();
        break;
      }
      catch (Exception ex)
      {
        client?.Dispose();
        if (accepting.IsCancellationRequested)
          break;

        ObserveListenerAcceptFailed(ex);
      }
    }
  }

  // Takes a handshake slot for a new connection, checking the limits and taking the slot in one step, so
  // concurrent admissions cannot pass the limits together. Closes the connection at once when the listener is
  // at its limits (so unauthenticated peers cannot hold an unbounded number of handshakes or connections
  // open) or closed.
  bool TryAdmit(System.Net.Sockets.Socket client, out string reason)
  {
    lock (Sync)
    {
      reason = Disposed
          ? ListenerClosed
          : PendingHandshakes >= Options.MaxPendingHandshakes
              ? "Too many handshakes are in progress."
              : (long)Peers.Count + PendingHandshakes >= Options.MaxConnections
                  ? "The listener is at its connection limit."
                  : null;
      if (reason is null)
      {
        PendingHandshakes++;
        return true;
      }
    }

    ObservePeerAcceptFailed(client, new SocketProtocolException(SocketProtocolError.Overloaded, reason));
    client.Dispose();
    return false;
  }

  const string ListenerClosed = "The listener is closed.";

  // Gives back the slot of a handshake that failed, once its socket is closed.
  void ReleaseHandshake()
  {
    TaskCompletionSource ended = null;
    lock (Sync)
    {
      if (--PendingHandshakes == 0 && Disposed)
        ended = HandshakesEnded;
    }

    ended?.TrySetResult();
  }

  /// <summary>
  /// Runs the server side of the handshake on a stream socket that is already connected (one end of a socket
  /// pair, a descriptor inherited from a parent process or received over another connection) and serves it
  /// as a connection this listener accepted: it counts against MaxConnections and MaxPendingHandshakes, and
  /// closes when the listener is disposed. The listener need not be bound or started. The other end runs
  /// <see cref="SocketConnector.ConnectAsync(System.Net.Sockets.Socket, ISocketPeerHandler, CancellationToken)"/>.
  /// The socket is the peer's from the call on, and is closed when the handshake fails; only argument errors,
  /// thrown first, leave it to the caller. A handshake that HandshakeTimeout ends throws
  /// SocketException(TimedOut); only the caller's own token throws OperationCanceledException.
  /// </summary>
  public async ValueTask<SocketPeer> AcceptAsync(
      System.Net.Sockets.Socket connected,
      ISocketPeerHandler handler,
      CancellationToken cancellationToken = default)
  {
    SocketPeer.ValidateConnectedSocket(connected, nameof(connected));
    ValidateFamily(connected.AddressFamily);
    if (!TryAdmit(connected, out var refusal))
    {
      throw refusal == ListenerClosed
          ? new ObjectDisposedException(nameof(SocketListener))
          : new SocketProtocolException(SocketProtocolError.Overloaded, refusal);
    }

    if (connected.AddressFamily != AddressFamily.Unix)
      connected.NoDelay = true;
    return await HandshakeAsync(connected, handler ?? EmptySocketPeerHandler.Shared, cancellationToken);
  }

  // A connection the accept loop admitted.
  async Task AcceptPeerAsync(System.Net.Sockets.Socket client, ISocketPeerHandler handler)
  {
    try
    {
      await HandshakeAsync(client, handler, CancellationToken.None);
    }
    catch
    {
      // Observed and closed by HandshakeAsync.
    }
  }

  // The server side of the handshake on an admitted connection (its slot taken by TryAdmit), then its peer,
  // tracked until it closes. Takes the socket over: on failure the attempt is observed, the socket closed,
  // and only then the slot given back, so DisposeAsync never returns with a handshake's socket still open.
  async ValueTask<SocketPeer> HandshakeAsync(
      System.Net.Sockets.Socket client, ISocketPeerHandler handler, CancellationToken cancellationToken)
  {
    Stream stream = null;
    var holdsSlot = true;
    try
    {
      using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Lifetime.Token, cancellationToken);
      timeout.CancelAfter(Options.HandshakeTimeout);
      SocketPeer peer;
      try
      {
        var authentication = unixPeerAuthentication;
        var credentials = authentication is null
            ? null
            : LinuxUnixSocket.GetPeerCredentials(client, authentication.IncludeSupplementaryGroups);
        stream = Options.EnableUnixFileDescriptors
            ? new UnixDescriptorStream(client, Options.MaxHeldUnixFileDescriptors)
            : new NetworkStream(client, ownsSocket: true);
        stream = await Options.StreamFilter.WrapServerAsync(stream, Options.NodeId, timeout.Token);
        var reader = SocketPeer.CreateReader(stream, Options);
        var (remoteNodeId, remoteWindow) = await RunServerHandshakeAsync(stream, reader, credentials, timeout.Token);
        IDisposable connection = credentials is null ? client : new AuthenticatedUnixConnection(client, credentials);
        peer = new SocketPeer(connection, stream, reader, Options.NodeId, remoteNodeId, remoteWindow, Options, handler, accepted: true);
      }
      catch (OperationCanceledException) when (Lifetime.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
      {
        throw new ObjectDisposedException(nameof(SocketListener));
      }
      catch (OperationCanceledException) when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
      {
        throw new SocketException((int)SocketError.TimedOut);
      }

      lock (Sync)
      {
        if (!Disposed)
        {
          // Established from now on: the handshake's slot becomes the peer's, in the same step.
          Peers.Add(peer);
          PendingHandshakes--;
          holdsSlot = false;
          ForgetWhenClosed(peer);
        }
      }

      if (!holdsSlot)
        return peer;
      // Disposed meanwhile, and its closing may have run past this peer already.
      await peer.DisposeAsync();
      throw new ObjectDisposedException(nameof(SocketListener));
    }
    catch (Exception ex)
    {
      ObservePeerAcceptFailed(client, ex);
      try
      {
        stream?.Dispose();
      }
      finally
      {
        client.Dispose();
      }
      throw;
    }
    finally
    {
      if (holdsSlot)
        ReleaseHandshake();
    }
  }

  void ForgetWhenClosed(SocketPeer peer)
  {
    _ = Task.Run(async () =>
    {
      await peer.Completion;
      lock (Sync)
        Peers.Remove(peer);
    });
  }

  void ObserveListenerAcceptFailed(Exception exception)
  {
    try
    {
      if (LocalEndPoint is IPEndPoint ipEndPoint)
        Options.Observer.ListenerAcceptFailed(ipEndPoint, exception);
      else
        Options.Observer.ListenerAcceptFailed(LocalEndPoint, exception);
    }
    catch
    {
    }
  }

  void ObservePeerAcceptFailed(System.Net.Sockets.Socket client, Exception exception)
  {
    SocketMetrics.HandshakeFailed("server", exception);
    EndPoint remoteEndPoint = null;
    try
    {
      remoteEndPoint = client.RemoteEndPoint;
    }
    catch
    {
    }

    try
    {
      if (LocalEndPoint is IPEndPoint)
        Options.Observer.PeerAcceptFailed(remoteEndPoint as IPEndPoint, exception);
      else
        Options.Observer.PeerAcceptFailed(remoteEndPoint, exception);
    }
    catch
    {
    }
  }

  async ValueTask<(string NodeId, int MessageWindow)> RunServerHandshakeAsync(
      Stream stream, SocketFrameReader reader, UnixPeerCredentials credentials, CancellationToken cancellationToken)
  {
    // Set when this side offers file descriptors: they are used when the hello offers them too.
    var descriptors = stream as UnixDescriptorStream;
    var writer = new SocketFrameWriter(
        stream,
        Options.MaxHandshakeFrameBytes);
    var frame = await reader.ReadAsync(cancellationToken);
    if (frame is null)
      throw new SocketProtocolException(SocketProtocolError.ConnectionClosed, "Connection closed during handshake.");
    var descriptorsAgreed = descriptors is not null && frame.Value == SocketWire.DescriptorOffer;
    if (frame.Kind != SocketMessageKind.Event
        || !string.Equals(frame.Service, "socket", StringComparison.Ordinal)
        || !string.Equals(frame.Operation, "hello", StringComparison.Ordinal))
    {
      throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Invalid handshake request.");
    }

    try
    {
      var remoteHello = SocketHandshakeJson.Codec.Deserialize<SocketHandshakeHello>(frame.PayloadMemory)
        ?? throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Invalid handshake hello.");
      if (remoteHello.Version != SocketFabricOptions.CurrentProtocolVersion)
        throw new SocketProtocolException(SocketProtocolError.UnsupportedVersion, "Unsupported protocol version.");

      var challenge = await Options.Authenticator.CreateChallengeAsync(
          Options.NodeId,
          remoteHello,
          cancellationToken);
      await writer.WriteAsync(new SocketFrame
      {
        Kind = SocketMessageKind.Event,
        Service = "socket",
        Operation = "challenge",
        Ok = true,
        Value = descriptorsAgreed ? SocketWire.DescriptorOffer : 0,
        Payload = SocketHandshakeJson.Codec.Serialize(challenge)
      }, cancellationToken);

      var proofFrame = await reader.ReadAsync(cancellationToken);
      if (proofFrame is null)
        throw new SocketProtocolException(SocketProtocolError.ConnectionClosed, "Connection closed during handshake.");
      if (proofFrame.Kind != SocketMessageKind.Event
          || !string.Equals(proofFrame.Service, "socket", StringComparison.Ordinal)
          || !string.Equals(proofFrame.Operation, "proof", StringComparison.Ordinal))
      {
        throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Invalid handshake proof.");
      }

      var proof = SocketHandshakeJson.Codec.Deserialize<SocketHandshakeProof>(proofFrame.PayloadMemory)
        ?? throw new SocketProtocolException(SocketProtocolError.ProtocolError, "Invalid handshake proof.");
      var remoteWindow = SocketPeer.ReadHandshakeWindow(proofFrame);
      var auth = await Options.Authenticator.AuthenticateProofAsync(
          remoteHello,
          challenge,
          proof,
          cancellationToken);
      if (!auth.Succeeded)
        throw new SocketProtocolException(SocketProtocolError.Unauthorized, auth.Error);
      await Options.StreamFilter.VerifyRemoteNodeAsync(stream, auth.RemoteNodeId, cancellationToken);
      if (credentials is not null)
        await unixPeerAuthentication.VerifyAsync(credentials, auth.RemoteNodeId, cancellationToken);

      // Made only now that the client is accepted: it may carry what an unauthenticated client must not see.
      var completion = await Options.Authenticator.CreateCompletionAsync(
          Options.NodeId,
          remoteHello,
          challenge,
          proof,
          cancellationToken);
      await writer.WriteAsync(new SocketFrame
      {
        Kind = SocketMessageKind.Event,
        Service = "socket",
        Operation = "ready",
        Ok = true,
        Value = Options.MaxQueuedHandlers,
        Payload = completion is null ? null : SocketHandshakeJson.Codec.Serialize(completion)
      }, cancellationToken);
      descriptors?.FinishHandshake(descriptorsAgreed);
      return (auth.RemoteNodeId, remoteWindow);
    }
    catch (SocketProtocolException ex)
    {
      await writer.WriteAsync(new SocketFrame
      {
        Kind = SocketMessageKind.Event,
        Service = "socket",
        Operation = "ready",
        Ok = false,
        ErrorCode = ex.ErrorCode,
        ErrorMessage = ex.Message
      }, cancellationToken);
      throw;
    }
  }

  /// <summary>
  /// Stops taking new connections and keeps the ones it has, as a server does while it drains: closes the
  /// listening socket and ends the accept loop, so the operating system refuses new connection attempts at once
  /// (those still waiting in the listen backlog are reset), while established peers and the handshakes in
  /// progress carry on. DisposeAsync still closes them all. Completes once the accept loop has ended: no
  /// connection is accepted from it after that. The listener cannot be bound or started again;
  /// <see cref="AcceptAsync(System.Net.Sockets.Socket, ISocketPeerHandler, CancellationToken)"/> still serves
  /// the sockets it is handed, and <see cref="LocalEndPoint"/> is still reported. The file of a Unix domain
  /// socket the listener bound is removed here, as .NET removes it when the socket closes. A socket given to
  /// <see cref="StartFromListenerAsync"/> is closed too, and its file left to whoever supplied it; while another
  /// process still holds that socket open, it keeps listening. Can be called in any state, more than once, and
  /// concurrently with accepts and with DisposeAsync; after DisposeAsync it does nothing.
  /// </summary>
  public async ValueTask StopAcceptingAsync()
  {
    System.Net.Sockets.Socket listener;
    Task acceptTask;
    lock (Sync)
    {
      StoppedAccepting = true;
      listener = Listener;
      acceptTask = AcceptTask;
    }

    Accepting.Cancel();
    listener?.Dispose();
    if (acceptTask is not null)
    {
      try
      {
        await acceptTask;
      }
      catch
      {
      }
    }
  }

  // Works in every state (never bound, bound, started, stopped accepting) and releases the port. Only the first
  // call does the work; later calls, including concurrent ones, return at once.
  public async ValueTask DisposeAsync()
  {
    System.Net.Sockets.Socket listener;
    Task acceptTask;
    TaskCompletionSource handshakesEnded = null;
    lock (Sync)
    {
      if (Disposed)
        return;
      Disposed = true;
      listener = Listener;
      acceptTask = AcceptTask;
      // No handshake starts from now on (TryAdmit refuses), so this completes once those in progress end.
      if (PendingHandshakes > 0)
        handshakesEnded = HandshakesEnded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    Accepting.Cancel();
    Lifetime.Cancel();
    listener?.Dispose();
    if (acceptTask is not null)
    {
      try
      {
        await acceptTask;
      }
      catch
      {
      }
    }

    // Established peers close while the handshakes in progress, cancelled above, unwind: each of those
    // closes its socket, or its peer if it finished meanwhile, before it ends.
    await CloseEstablishedPeersAsync();
    if (handshakesEnded is not null)
      await handshakesEnded.Task;
  }

  async ValueTask CloseEstablishedPeersAsync()
  {
    SocketPeer[] peers;
    lock (Sync)
    {
      peers = [.. Peers];
      Peers.Clear();
    }
    foreach (var peer in peers)
      await peer.DisposeAsync();
  }
}
