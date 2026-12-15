using PureGate.Socket.Framing;
using PureGate.Socket.Observability;
using PureGate.Socket.Security;
using PureGate.Socket.Serialization;
using PureGate.Socket.Transport;

namespace PureGate.Socket.Protocol;

public sealed class SocketFabricOptions
{
  // Sent in the handshake so peers built from mismatched sources fail at connect time.
  public const int CurrentProtocolVersion = 1;
  const int MaxWindowLimit = 512 * 1024 * 1024;
  // Longer than any timer can be armed for is as good as forever.
  static readonly TimeSpan MaxWriteStallTimeout = TimeSpan.FromDays(24);

  public string NodeId { get; init; } = Environment.MachineName;
  public int MaxFrameSizeBytes { get; init; } = 1024 * 1024;
  public int MaxDecompressedPayloadSizeBytes { get; init; } = 128 * 1024 * 1024;
  // Chunk size for messages larger than one frame. 64 KB keeps every chunk buffer off the large object heap.
  public int MaxChunkPayloadBytes { get; init; } = 64 * 1024;
  public int MaxChunkedMessages { get; init; } = 1024;
  // Memory one connection may hold for its remote peer: chunked messages being reassembled, received
  // messages until their handler finishes, decompressed payloads and unread stream data (see
  // SocketMemoryBudget). Past it, requests and stream requests are refused with overloaded, a stream
  // whose data does not fit fails with overloaded, and an event closes the connection.
  public long MaxConnectionMemoryBytes { get; init; } = 256L * 1024 * 1024;

  /// <summary>
  /// Optimize bursts of short requests over plain loopback TCP. A dedicated synchronous caller can
  /// read its own replies. A listener can temporarily serve requests on a bounded set of dedicated
  /// threads. Both may poll briefly before sleeping when few connections are active. On Linux
  /// up to 64 pending local reads share a readiness thread. Other reads use the runtime. Off by default.
  /// </summary>
  public bool OptimizeLocalRequests { get; init; }

  public int MaxInFlightRequests { get; init; } = 1024;
  // Handlers running at once on one connection. High enough that handlers waiting on I/O (a database, another
  // service) do not cap a connection's throughput; CPU-bound handlers are still limited by the thread pool.
  public int MaxConcurrentHandlers { get; init; } = 100;
  // Handler pools of their own for chosen services or operations, on top of MaxConcurrentHandlers (see
  // SocketHandlerLane). For handlers that call back the peer they serve: put the callback operations in a
  // lane, on both ends, and the callbacks never queue behind the handlers waiting for them. None by default.
  // A lane without a service, with an empty operation, or listed twice is rejected with ArgumentException.
  public IReadOnlyList<SocketHandlerLane> HandlerLanes { get; init; } = [];
  // Messages waiting for a handler, in the general queue and the lanes' queues together.
  public int MaxQueuedHandlers { get; init; } = 4096;
  public int MaxIdempotencyEntries { get; init; } = 100_000;
  // Bytes a stream consumer lets its producer send ahead of what the application has read. The window
  // doubles automatically, up to MaxStreamWindowBytes, when the producer runs out of window while the
  // consumer is waiting for data (the window, not the network, is then the limit).
  public int StreamWindowBytes { get; init; } = 1024 * 1024;
  public int MaxStreamWindowBytes { get; init; } = 64 * 1024 * 1024;
  public int StreamChunkBytes { get; init; } = 64 * 1024;
  public int CompressionMinPayloadBytes { get; init; } = 16 * 1024;
  public SocketPayloadCompression PayloadCompression { get; init; } = SocketPayloadCompression.None;
  // For every call that does not pass a timeout of its own. Timeout.InfiniteTimeSpan means no deadline: no
  // timer runs and none is sent, so such a call waits for its response until its cancellation token is
  // cancelled or the connection closes. Zero or another negative value is the default, 10 seconds.
  public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(10);
  public TimeSpan IdempotencyTtl { get; init; } = TimeSpan.FromMinutes(10);
  public TimeSpan ChunkTimeout { get; init; } = TimeSpan.FromSeconds(30);
  public TimeSpan HandshakeTimeout { get; init; } = TimeSpan.FromSeconds(5);

  // Limits on what a peer can cost before it has authenticated. Frames are capped at
  // MaxHandshakeFrameBytes until the handshake succeeds. A listener closes new connections while
  // MaxPendingHandshakes are still handshaking, or while MaxConnections (established plus handshaking)
  // are open.
  public int MaxHandshakeFrameBytes { get; init; } = 16 * 1024;
  public int MaxPendingHandshakes { get; init; } = 256;
  public int MaxConnections { get; init; } = int.MaxValue;

  // Kernel send and receive buffer size for TCP sockets created here. Zero keeps the operating system's default.
  // Applied before the connection is established, so TCP can scale its window to it, and used by the
  // kernel only for data actually buffered. The default is 1 MB on Windows, whose default buffers make
  // each socket write wait for the remote to drain the previous one: measured on loopback, 1 MB messages
  // from 16 callers ran 9x faster and 64 KB messages from 64 callers 3x faster with 1 MB buffers. Elsewhere
  // the default is 0: Linux tunes its buffers automatically, and setting them turns that tuning off.
  public int SocketBufferBytes { get; init; } = OperatingSystem.IsWindows() ? 1024 * 1024 : 0;

  // Unix file descriptor passing (SCM_RIGHTS) with requests and replies: offered in the handshake and used
  // when both ends enable it (SocketPeer.SupportsUnixFileDescriptors). Needs Linux, a Unix domain endpoint
  // and no StreamFilter; listening or connecting otherwise throws. Off by default.
  public bool EnableUnixFileDescriptors { get; init; }
  // Received descriptors one connection holds before the application takes them, in requests being handled
  // and in replies not yet disposed. A message whose descriptors do not fit is refused with overloaded.
  public int MaxHeldUnixFileDescriptors { get; init; } = 128;

  // Longest gap allowed between two stream chunks once a stream has started. The open timeout only
  // covers the time until the stream starts. Enforced by the producer: it bounds both the wait for the
  // next chunk from the handler's stream and the wait for the consumer to grant more window.
  // Timeout.InfiniteTimeSpan means no limit; zero or another negative value is the default, 30 seconds.
  public TimeSpan StreamIdleTimeout { get; init; } = TimeSpan.FromSeconds(30);

  // After a request times out without anything arriving from the remote, how long a liveness ping may
  // take before the connection is declared dead and closed. Detects half-open links long before
  // IdleTimeout would.
  public TimeSpan LivenessProbeTimeout { get; init; } = TimeSpan.FromSeconds(5);

  // When false (the default), handler exception messages are replaced with a generic message before
  // they are sent to the remote peer. The full exception always reaches ISocketObserver.HandlerFailed.
  public bool IncludeExceptionDetails { get; init; }

  // Whether an event rejected by the authorizer closes the connection. Events have no response, so
  // closing is the only signal the sender gets.
  public bool CloseOnUnauthorizedEvent { get; init; } = true;

  // Whether events from one connection are handled in order. Sequential by default.
  public SocketEventOrdering EventOrdering { get; init; } = SocketEventOrdering.Sequential;
  public TimeSpan HeartbeatInterval { get; init; } = TimeSpan.FromSeconds(15);
  public TimeSpan IdleTimeout { get; init; } = TimeSpan.FromSeconds(45);
  // Longest one socket write may wait for the remote to read. A remote that stops reading makes this side's
  // writes back up; once one has waited this long, the connection closes with a timeout. IdleTimeout only
  // sees what arrives, so a remote that keeps sending but stops reading is caught only here. Zero, the
  // default, waits as long as the connection lives.
  public TimeSpan WriteStallTimeout { get; init; }
  public ISocketMessageCodec Codec { get; init; } = JsonSocketMessageCodec.Shared;
  public ISocketAuthenticator Authenticator { get; init; } = NoSocketAuthenticator.Shared;
  public ISocketAuthorizer Authorizer { get; init; } = NoSocketAuthorizer.Shared;
  public ISocketStreamFilter StreamFilter { get; init; } = NoSocketStreamFilter.Shared;
  public ISocketObserver Observer { get; init; } = NoSocketObserver.Shared;
  internal SocketIdempotencyCache IdempotencyCache { get; init; } = new();
  // Built from HandlerLanes by Normalize; null when there are none.
  internal SocketHandlerLaneMap LaneMap { get; init; }

  internal SocketFabricOptions Normalize()
  {
    // Options that are already normalized keep their map: peers normalize again for every connection.
    var laneMap = LaneMap is not null && ReferenceEquals(HandlerLanes, LaneMap.Lanes)
        ? LaneMap
        : SocketHandlerLaneMap.Create(HandlerLanes);
    var heartbeatInterval = HeartbeatInterval <= TimeSpan.Zero ? TimeSpan.FromSeconds(15) : HeartbeatInterval;
    var minimumIdleTimeout = heartbeatInterval.Ticks > TimeSpan.MaxValue.Ticks / 3
        ? TimeSpan.MaxValue
        : TimeSpan.FromTicks(heartbeatInterval.Ticks * 3);
    var configuredIdleTimeout = IdleTimeout <= TimeSpan.Zero ? TimeSpan.FromSeconds(45) : IdleTimeout;
    var idleTimeout = configuredIdleTimeout < minimumIdleTimeout
        ? minimumIdleTimeout
        : configuredIdleTimeout;

    return new SocketFabricOptions
    {
      NodeId = string.IsNullOrWhiteSpace(NodeId) ? Environment.MachineName : NodeId.Trim(),
      MaxFrameSizeBytes = Math.Clamp(MaxFrameSizeBytes, 1024, SocketWire.MaxFrameBytes),
      MaxDecompressedPayloadSizeBytes = Math.Clamp(MaxDecompressedPayloadSizeBytes, 1024, 1024 * 1024 * 1024),
      MaxChunkPayloadBytes = Math.Clamp(MaxChunkPayloadBytes, 1, Math.Max(1, MaxFrameSizeBytes / 4)),
      MaxChunkedMessages = Math.Clamp(MaxChunkedMessages, 1, 100_000),
      MaxConnectionMemoryBytes = Math.Clamp(MaxConnectionMemoryBytes, 64 * 1024, 64L * 1024 * 1024 * 1024),
      OptimizeLocalRequests = OptimizeLocalRequests,
      MaxInFlightRequests = Math.Clamp(MaxInFlightRequests, 1, 100_000),
      MaxConcurrentHandlers = Math.Clamp(MaxConcurrentHandlers, 1, 1024),
      HandlerLanes = laneMap?.Lanes ?? [],
      LaneMap = laneMap,
      MaxQueuedHandlers = Math.Clamp(MaxQueuedHandlers, 1, 100_000),
      MaxIdempotencyEntries = Math.Clamp(MaxIdempotencyEntries, 1, 1_000_000),
      StreamWindowBytes = Math.Clamp(StreamWindowBytes, 64 * 1024, MaxWindowLimit),
      MaxStreamWindowBytes = Math.Clamp(MaxStreamWindowBytes, Math.Clamp(StreamWindowBytes, 64 * 1024, MaxWindowLimit), MaxWindowLimit),
      StreamChunkBytes = Math.Clamp(StreamChunkBytes, 1, Math.Max(1, MaxFrameSizeBytes / 4)),
      CompressionMinPayloadBytes = Math.Clamp(CompressionMinPayloadBytes, 0, 128 * 1024 * 1024),
      PayloadCompression = Enum.IsDefined(PayloadCompression) ? PayloadCompression : SocketPayloadCompression.None,
      RequestTimeout = RequestTimeout <= TimeSpan.Zero && RequestTimeout != Timeout.InfiniteTimeSpan ? TimeSpan.FromSeconds(10) : RequestTimeout,
      IdempotencyTtl = IdempotencyTtl <= TimeSpan.Zero ? TimeSpan.FromMinutes(10) : IdempotencyTtl,
      ChunkTimeout = ChunkTimeout <= TimeSpan.Zero ? TimeSpan.FromSeconds(30) : ChunkTimeout,
      HandshakeTimeout = HandshakeTimeout <= TimeSpan.Zero ? TimeSpan.FromSeconds(5) : HandshakeTimeout,
      MaxHandshakeFrameBytes = Math.Clamp(MaxHandshakeFrameBytes, 1024, Math.Clamp(MaxFrameSizeBytes, 1024, SocketWire.MaxFrameBytes)),
      MaxPendingHandshakes = Math.Max(1, MaxPendingHandshakes),
      MaxConnections = Math.Max(1, MaxConnections),
      SocketBufferBytes = Math.Clamp(SocketBufferBytes, 0, 64 * 1024 * 1024),
      EnableUnixFileDescriptors = EnableUnixFileDescriptors,
      MaxHeldUnixFileDescriptors = Math.Clamp(MaxHeldUnixFileDescriptors, SocketWire.MaxDescriptorsPerFrame, 1 << 20),
      StreamIdleTimeout = StreamIdleTimeout <= TimeSpan.Zero && StreamIdleTimeout != Timeout.InfiniteTimeSpan ? TimeSpan.FromSeconds(30) : StreamIdleTimeout,
      LivenessProbeTimeout = LivenessProbeTimeout <= TimeSpan.Zero ? TimeSpan.FromSeconds(5) : LivenessProbeTimeout,
      IncludeExceptionDetails = IncludeExceptionDetails,
      CloseOnUnauthorizedEvent = CloseOnUnauthorizedEvent,
      EventOrdering = Enum.IsDefined(EventOrdering) ? EventOrdering : SocketEventOrdering.Sequential,
      HeartbeatInterval = heartbeatInterval,
      IdleTimeout = idleTimeout,
      WriteStallTimeout = WriteStallTimeout <= TimeSpan.Zero
          ? TimeSpan.Zero
          : WriteStallTimeout > MaxWriteStallTimeout ? MaxWriteStallTimeout : WriteStallTimeout,
      Codec = Codec ?? JsonSocketMessageCodec.Shared,
      Authenticator = Authenticator ?? NoSocketAuthenticator.Shared,
      Authorizer = Authorizer ?? NoSocketAuthorizer.Shared,
      StreamFilter = StreamFilter ?? NoSocketStreamFilter.Shared,
      Observer = Observer ?? NoSocketObserver.Shared,
      IdempotencyCache = IdempotencyCache ?? new SocketIdempotencyCache()
    };
  }
}
