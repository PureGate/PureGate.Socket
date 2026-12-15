using PureGate.Socket.Observability;
using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Threading.Channels;
using PureGate.Socket.Framing;
using PureGate.Socket.Handling;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;
using PureGate.Socket.Serialization;

namespace PureGate.Socket.Transport;

public sealed partial class SocketPeer : IAsyncDisposable
{
  const string InternalService = "socket";
  const string BatchRequestOperation = "batch.request";
  const string BatchEventOperation = "batch.event";
  const string BatchEventRequestOperation = "batch.event.request";

  // Owns the connected socket and is disposed when the peer closes.
  readonly IDisposable Connection;
  readonly Stream Stream;
  // The same stream, on a connection that offers file descriptors; null otherwise.
  readonly UnixDescriptorStream DescriptorStream;
  readonly SocketFabricOptions Options;
  readonly ISocketPeerHandler Handler;
  readonly SocketFrameReader Reader;
  readonly SocketFrameWriter Writer;
  readonly CancellationTokenSource Lifetime = new();
  readonly ConcurrentDictionary<long, PendingRequest> PendingRequests = new();
  readonly ConcurrentDictionary<long, PendingStream> PendingStreams = new();
  readonly ConcurrentDictionary<long, ActiveRequest> ActiveRequests = new();
  readonly ConcurrentDictionary<ChunkKey, IncomingChunkedFrame> IncomingChunks = new();
  readonly ConcurrentQueue<PendingRequest> PendingRequestPool = new();
  readonly ConcurrentQueue<CancellationTokenSource> RequestCancellationPool = new();
  readonly TaskCompletionSource Closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
  readonly Task ReadTask;
  readonly Task HeartbeatTask;
  readonly Task ConnectedTask;

  long NextMessageId;
  // Environment.TickCount64 (milliseconds) of the last frame received; cheaper to read than the wall clock.
  long LastReceivedTicks = Environment.TickCount64;
  int InFlightCount;
  int ClosedFlag;

  // reader must be the reader that ran the handshake. A frame reader buffers ahead, so it may already hold
  // frames the remote sent right after the handshake; a fresh reader would silently lose them.
  // remoteMessageWindow is the number of handler-bound messages the remote said it can queue.
  internal SocketPeer(
      IDisposable connection,
      Stream stream,
      SocketFrameReader reader,
      string localNodeId,
      string remoteNodeId,
      int remoteMessageWindow,
      SocketFabricOptions options,
      ISocketPeerHandler handler,
      bool accepted = false)
  {
    Connection = connection;
    (LocalEndPoint, RemoteEndPoint) = ReadEndPoints(connection);
    Reader = reader ?? throw new ArgumentNullException(nameof(reader));
    // A peer can have separate input and output streams. Share the loopback
    // wrapper only when it wraps the actual output stream.
    Stream = Reader.Input is LinuxLoopbackStream local && ReferenceEquals(local.Inner, stream)
        ? local
        : stream;
    DescriptorStream = stream as UnixDescriptorStream;
    LocalNodeId = localNodeId ?? string.Empty;
    RemoteNodeId = remoteNodeId ?? string.Empty;
    Options = options.Normalize();
    LaneMap = Options.LaneMap;
    MessageCredits = new MessageCredits(remoteMessageWindow, LaneMap?.CreditReserve(remoteMessageWindow) ?? 0);
    LanePools = CreateLanePools(LaneMap);
    MemoryBudget = new SocketMemoryBudget(Options.MaxConnectionMemoryBytes);
    if (Options.WriteStallTimeout > TimeSpan.Zero)
    {
      WriteStall = new SocketWriteStall(Options.WriteStallTimeout, () => _ = CloseAsync(new SocketProtocolException(
          SocketProtocolError.Timeout, "The remote stopped reading: a write waited longer than WriteStallTimeout.")).AsTask());
    }
    Handler = handler ?? EmptySocketPeerHandler.Shared;
    Reader.MaxFrameSizeBytes = Options.MaxFrameSizeBytes;
    Reader.PoolPayload = PoolResponsePayload;
    // A custom authorizer may retain its request or token beyond the handler.
    if (ReferenceEquals(Options.Authorizer, Security.NoSocketAuthorizer.Shared) &&
        Handler.ScopedRequests is { Count: > 0 } methods)
    {
      Scoped = new ScopedRequestSlot(methods.ToArray());
      Reader.BorrowRequestBuffer = Scoped.TryBorrow;
    }
    LocalSocket = Reader.LocalSocket;
    Accepting = accepted;
    Writer = new SocketFrameWriter(
        stream,
        Options.MaxFrameSizeBytes,
        Options.PayloadCompression,
        Options.CompressionMinPayloadBytes,
        useMethodTable: true,
        output: Pending);
    SocketMetrics.Opened(this);
    State = SocketPeerState.Connected;

    // ConnectedTask is assigned before the read loop starts, because handler workers wait for it, and the
    // callback starts only after every task is assigned, because it may dispose the peer, which waits for
    // them.
    var connected = new Task<Task>(NotifyConnectedAsync, TaskCreationOptions.DenyChildAttach);
    ConnectedTask = connected.Unwrap();
    ReadTask = Task.Run(ReadLoopAsync);
    HeartbeatTask = Task.Run(HeartbeatLoopAsync);
    connected.Start(TaskScheduler.Default);
  }

  // The in-flight limit is only ever checked without waiting, so a counter replaces the semaphore (which
  // took a lock on every request).
  bool TryAcquireInFlight()
  {
    while (true)
    {
      var current = Volatile.Read(ref InFlightCount);
      if (current >= Options.MaxInFlightRequests)
        return false;
      if (Interlocked.CompareExchange(ref InFlightCount, current + 1, current) == current)
        return true;
    }
  }

  void ReleaseInFlight()
  {
    Interlocked.Decrement(ref InFlightCount);
  }

  public string LocalNodeId { get; }
  public string RemoteNodeId { get; }

  /// <summary>The opt-in kernel identity snapshot of the remote Linux Unix socket peer.</summary>
  public UnixPeerCredentials UnixPeerCredentials => (Connection as AuthenticatedUnixConnection)?.Credentials;
  public string ConnectionId { get; } = Guid.NewGuid().ToString("N");
  public SocketPeerState State { get; private set; } = SocketPeerState.Connecting;
  public Task Completion => Closed.Task;
  public ISocketMessageCodec Codec => Options.Codec;

  // Sets the kernel send and receive buffers (see SocketFabricOptions.SocketBufferBytes); 0 leaves them.
  internal static void ApplySocketBuffers(System.Net.Sockets.Socket socket, int bytes)
  {
    if (bytes <= 0)
      return;

    socket.SendBufferSize = bytes;
    socket.ReceiveBufferSize = bytes;
  }

  // Checks a connected socket before it is taken over (SocketConnector.ConnectAsync and
  // SocketListener.AcceptAsync): a connected TCP or Unix domain stream socket. A socket made from a
  // descriptor (a socket pair's end, an inherited or received one) reports Connected as well.
  internal static void ValidateConnectedSocket(System.Net.Sockets.Socket connected, string parameterName)
  {
    ArgumentNullException.ThrowIfNull(connected, parameterName);
    if (connected.SocketType != SocketType.Stream
        || connected.AddressFamily is not (AddressFamily.Unix or AddressFamily.InterNetwork or AddressFamily.InterNetworkV6)
        || !connected.Connected)
      throw new ArgumentException("A connected TCP or Unix domain stream socket is required.", parameterName);
  }

  internal static bool OptimizeLocal(SocketFabricOptions options, System.Net.IPAddress address) =>
      options.OptimizeLocalRequests && options.StreamFilter == NoSocketStreamFilter.Shared &&
      options.Observer == NoSocketObserver.Shared && System.Net.IPAddress.IsLoopback(address);

  internal static SocketFrameReader CreateReader(Stream stream, SocketFabricOptions options)
  {
    // Created for the handshake, so it starts with the pre-authentication frame limit.
    System.Net.Sockets.Socket local = null;
    if (options.OptimizeLocalRequests && stream is NetworkStream network &&
        network.Socket.RemoteEndPoint is System.Net.IPEndPoint remote && OptimizeLocal(options, remote.Address))
    {
      local = network.Socket;
      if (OperatingSystem.IsLinux() && stream.GetType() == typeof(NetworkStream))
        stream = new LinuxLoopbackStream(network);
    }
    return new SocketFrameReader(stream, options.MaxHandshakeFrameBytes, options.PayloadCompression)
    {
      LocalSocket = local
    };
  }
}
