# PureGate.Socket

[![NuGet](https://img.shields.io/nuget/v/PureGate.Socket.svg)](https://www.nuget.org/packages/PureGate.Socket)
[![CI](https://github.com/PureGate/PureGate.Socket/actions/workflows/ci.yml/badge.svg)](https://github.com/PureGate/PureGate.Socket/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/PureGate/PureGate.Socket/blob/main/LICENSE)

A fast, dependency-free messaging layer for long-lived TCP and Unix domain connections between .NET services.

PureGate.Socket gives two processes one connection that both of them can use: either side can call the other, send it events, or stream data to it. Every message is framed, multiplexed and flow-controlled, so many concurrent calls share one socket without blocking each other or overrunning the receiver. There's no HTTP, no code generation and no runtime dependency beyond .NET itself.

```
dotnet add package PureGate.Socket
```

## Features

Everything two .NET services need to talk over one long-lived connection, in a single package with no dependencies.

**Messaging**
- Request/response, typed or raw bytes
- Fire-and-forget events, handled in order per connection
- Pull-based binary streams of any size
- Batches: many requests or events in one round trip
- Both ends are peers: a server calls its clients as easily as they call it
- Unix file descriptors passed with requests and replies, on Linux
- Large messages chunked automatically, with optional Brotli compression

**Under load**
- Credit-based flow control: a busy receiver slows its senders instead of being overrun
- A window per stream that grows to fit the link, so a slow reader holds back only its own stream
- A memory budget per connection: a message that doesn't fit is refused, not buffered
- Bounded handler concurrency and queues

**When things fail**
- Deadlines travel with the request, and cancelling a call cancels the remote handler
- Half-open connections detected in seconds, and peers that stop reading cut off (`WriteStallTimeout`)
- A client that reconnects on its own, by IP address, host name, or Unix socket path
- Idempotent retries that the server runs once

**Security**
- Mutual HMAC authentication with a secret per pair of nodes
- TLS and mutual TLS, with node IDs bound to certificates
- Authorization per request, stream and event
- Limits on handshakes and connections before a peer authenticates

**Operations**
- OpenTelemetry-ready metrics and observer hooks
- A peer registry to reach a node by ID or broadcast to all
- Pluggable serialization: JSON (source-generated for AOT), raw bytes, or your own codec, such as MessagePack
- Fuzz, chaos and soak tested

**Speed**
- 77% of a bare socket's call rate, and over half a million calls a second on one shared connection
- Faster than gRPC, SignalR and StreamJsonRpc in every column of the [benchmark](#performance), with the fewest allocations

**Compared with the alternatives**

|                                | PureGate.Socket        | gRPC                               | SignalR                  | StreamJsonRpc                |
|--------------------------------|------------------------|------------------------------------|--------------------------|------------------------------|
| Either side can call the other | ✓                      | Through streams only               | ✓                        | ✓                            |
| Hosting                        | Any process, TCP or Unix sockets | ASP.NET Core, HTTP/2               | ASP.NET Core, WebSockets | Any stream                   |
| Contract                       | Plain C# types         | `.proto` files and code generation | Hub methods              | Interfaces or method names   |
| Runtime dependencies           | None                   | gRPC, Protobuf, ASP.NET Core       | ASP.NET Core             | Several packages             |

## Performance

Echoing a 1 KB payload with libraries' recommended fast setup:

| Library                     | Sequential calls/s |       p50 |       p99 | 64 callers calls/s | Alloc per call |
|-----------------------------|-------------------:|----------:|----------:|-------------------:|---------------:|
| Raw socket (ceiling)        |             47,558 |     20 µs |     36 µs |                n/a |          128 B |
| **PureGate.Socket**         |         **36,668** | **26 µs** | **39 µs** |        **548,710** |    **3,253 B** |
| gRPC (HTTP/2)               |              6,063 |    161 µs |    236 µs |            120,166 |       10,345 B |
| SignalR (MessagePack)       |             24,335 |     37 µs |     65 µs |            329,210 |        4,422 B |
| StreamJsonRpc (MessagePack) |             27,067 |     32 µs |     50 µs |            279,519 |        5,162 B |

- **Lowest latency:** 77% of a bare socket's call rate, with the best p50 and p99 of the four libraries. That's 1.35× StreamJsonRpc, 1.5× SignalR and 6× gRPC.
- **Highest throughput on one connection:** with 64 callers sharing a single connection, 1.7× SignalR, 2× StreamJsonRpc and 4.6× gRPC.
- **Least memory:** the fewest bytes allocated per call, counting both client and server.

Measured on Windows, 20 cores, .NET 10, over loopback with client and server in one process. "Sequential" makes one call at a time; "64 callers" share one connection. Numbers vary by machine; the [benchmark](https://github.com/PureGate/PureGate.Socket/tree/main/benchmark/Competitors) and its methodology are in the repository, so you can run it yourself.

## Quick start

A server answers requests with an `ISocketPeerHandler`. Only `HandleRequestAsync` is required. Each request carries a service and an operation name to route on.

```csharp
using System.Net;
using PureGate.Socket.Fabric;
using PureGate.Socket.Handling;
using PureGate.Socket.Protocol;
using PureGate.Socket.Transport;

// Server
await using var listener = new SocketListener(new SocketFabricOptions { NodeId = "greeter" });
await listener.StartAsync(new IPEndPoint(IPAddress.Any, 5000), new GreeterHandler());

// Client: connects on first use and reconnects when the connection drops
await using var client = new SocketClient("localhost", 5000, handler: null, new SocketFabricOptions { NodeId = "web-1" });
var reply = await client.RequestAsync<Greeting, Reply>("greeter", "hello", new Greeting("Ada"));
Console.WriteLine(reply.Message); // Hello, Ada!

sealed record Greeting(string Name);
sealed record Reply(string Message);

sealed class GreeterHandler : ISocketPeerHandler
{
  public ValueTask<SocketResponse> HandleRequestAsync(SocketPeer peer, SocketRequest request, CancellationToken cancellationToken)
  {
    var greeting = request.ReadPayload<Greeting>(peer.Codec);
    return ValueTask.FromResult(SocketResponse.Success(peer.Codec, new Reply($"Hello, {greeting.Name}!")));
  }
}
```

Messages are JSON by default. Use `RawSocketMessageCodec` to send bytes as they are, or implement your own `ISocketMessageCodec`.

## Guide

### Scoped requests

For frequent small requests, a handler can opt in by implementing this property on `ISocketPeerHandler`.

```csharp
public IReadOnlyList<(string Service, string Operation)> ScopedRequests { get; } =
    [("greeter", "hello")];
```

For these operations, finish using the request, its payload and the cancellation token before
`HandleRequestAsync` completes. Dispose cancellation registrations and copy any data you want to keep.
You can return the incoming bytes as the reply. For an owned buffer, return
`request.SuccessOwned(owner, length)` once and let the transport dispose the owner after the write.

Each connection can reuse one request at a time and retain up to 4 KiB of input buffer. Overlapping
calls still run concurrently. Larger requests, streams, batches, compressed or chunked requests,
idempotent calls, file descriptors and custom authorizers keep their usual handling. The wire format
is unchanged.

### Synchronous requests

If you have a `SocketPeer` and a dedicated calling thread, `Request` waits for the reply on that thread.

```csharp
var reply = peer.Request<Greeting, Reply>("greeter", "hello", new Greeting("Ada"));
```

Use `peer.Request<TRequest>` for a `SocketRequestResult` or pass a byte array and a timeout for a raw request.
The synchronous calls use the same deadlines, cancellation, flow control and metrics as `RequestAsync`.
Other requests can still share the connection. In asynchronous code, await `RequestAsync` to keep the calling thread available.

For short, consecutive calls over plain loopback TCP, set `SocketFabricOptions.OptimizeLocalRequests` on
the connector, the listener, or both. The default is off. A dedicated calling thread can read its own replies,
and a busy listener can temporarily serve a connection on a dedicated thread. The process caps these threads
at twice the processor count, with a minimum of 4 and a maximum of 64. With few active connections, each side
can poll for up to 40 µs before sleeping. This trades CPU time for lower latency. Polling stops after repeated
misses or as concurrency grows. Idle connections return to asynchronous reads. TLS, custom stream filters,
custom observers and Unix sockets keep the normal asynchronous reader.

### Unix domain sockets

Use a `UnixDomainSocketEndPoint` from `System.Net.Sockets` on both sides. Use an absolute path in a directory
with access appropriate to your service.

```csharp
var endpoint = new UnixDomainSocketEndPoint("/run/my-service/rpc.sock");
await using var listener = new SocketListener(serverOptions);
await listener.StartAsync(endpoint, handler);
await using var client = new SocketClient(endpoint, handler: null, options: clientOptions);
```

Read the listener address through `LocalEndPoint`. The listener uses .NET's normal socket-path cleanup
for paths it binds: the file goes when the listening socket closes, at `StopAcceptingAsync` or
`DisposeAsync`. If a path already exists, binding fails and the service owner can handle recovery.
With socket activation, pass the already-listening `Socket` to `StartFromListenerAsync`. The listener
takes ownership on success. Whoever supplied the socket controls how its pathname is managed.

On Linux, pass a `UnixPeerAuthentication` policy to the listener or connector constructor to require
kernel credentials. With `SocketClient`, set `SocketClientOptions.UnixPeerAuthentication`. Set
`IncludeSupplementaryGroups` if you need them and use `AuthorizePeerAsync` to
check the kernel identity against the protocol node ID. After the handshake, handlers and authorizers can
read the snapshot from `SocketPeer.UnixPeerCredentials`. It is how a server tells its Unix clients apart:
a connecting socket usually has no address, so their `SocketPeer.RemoteEndPoint` is null.

### Sockets you already have

`SocketConnector.ConnectAsync(Socket)` and `SocketListener.AcceptAsync(Socket)` run a connection over a
socket that is already connected: one end of a `socketpair` shared with a child process, a descriptor
inherited from a parent, or one received with `TakeFileDescriptors` and `LinuxUnixSocket.AdoptSocket`.
One end takes the client side, the other the server side. A listener doesn't need to be bound or started
for `AcceptAsync`; it closes what it accepted when it is disposed, and counts it against `MaxConnections`.

```csharp
// The child process: the descriptor number came in its environment.
var socket = new Socket(new SafeSocketHandle((IntPtr)fd, ownsHandle: true));
await using var peer = await new SocketConnector(options).ConnectAsync(socket, handler);

// The parent process, on its own end of the pair
var child = await listener.AcceptAsync(parentEnd, handler);
```

The socket belongs to the connection from the call on, and is closed if the handshake fails. Only an
argument error, thrown first, leaves it to you.

### Passing file descriptors

On Linux Unix domain connections, set `EnableUnixFileDescriptors` on both ends to pass file descriptors
(sockets, memfds, files, pipes) with requests and their replies. Both ends must enable it, and the
connection must not use a `StreamFilter`. `SocketPeer.SupportsUnixFileDescriptors` tells whether a
connection passes them. Other traffic on the connection keeps its full throughput; only waking an idle
connection costs one more system call.

```csharp
var options = new SocketFabricOptions { EnableUnixFileDescriptors = true };

// Requester: the handles are borrowed, not duplicated, and may be disposed as soon as the call returns.
using var reply = await peer.RequestWithFileDescriptorsAsync("login", "hand-over", state, [connection.SafeHandle]);
if (reply.Result.Succeeded)
{
  using var memory = reply.TakeFileDescriptors().Single();   // yours to dispose
}

// Handler
public ValueTask<SocketResponse> HandleRequestAsync(SocketPeer peer, SocketRequest request, CancellationToken token)
{
  var socket = LinuxUnixSocket.AdoptSocket(request.TakeFileDescriptors().Single());   // no duplicate
  using var memory = CreateSharedMemory();
  return ValueTask.FromResult(SocketResponse.SuccessWithFileDescriptors(peer.Codec, "taken", [memory]));
}
```

A request carries at most 15 descriptors and so does its reply. Only requests sent with
`RequestWithFileDescriptorsAsync` accept descriptors in the reply (`SocketRequest.AcceptsFileDescriptors`).
Such a request is never chunked, so it and its reply must each fit in one frame (`MaxFrameSizeBytes`).
Descriptors a handler does not take are closed when it returns. Dispose the reply to close any you did
not take. A connection holds at most `MaxHeldUnixFileDescriptors` received descriptors that the
application has not taken; a message that brings more is refused with `overloaded`.

For applications with their own wire format, `PureGate.Socket.Linux.LinuxUnixSocket.TrySend` and
`TryReceive` offer nonblocking `SCM_RIGHTS` file descriptor passing. Use them on sockets whose reads
and writes your application owns. After a positive partial send, send the remaining payload without
descriptors. Dispose the received handles when you finish with them.

### Events

Events are one-way. By default, events from one connection are handled in the order they were sent (`EventOrdering`).

```csharp
await client.SendEventAsync("orders", "created", new OrderCreated(42));
```

```csharp
// In the handler
public ValueTask HandleEventAsync(SocketPeer peer, SocketEvent socketEvent, CancellationToken cancellationToken)
{
  var created = socketEvent.ReadPayload<OrderCreated>(peer.Codec);
  return ValueTask.CompletedTask;
}
```

`SendEventAsync` waits while the remote has no room for another message. A caller that must never wait,
such as an event loop's own thread or a daemon feeding many clients, uses `TrySendEvent`. It sends at once,
or returns `false` and queues nothing. Keep what you wanted to say, merging it with whatever comes next,
and send it once `WaitForEventRoomAsync` completes:

```csharp
if (!peer.TrySendEvent("shell", "state", snapshot))
{
  pending = true;   // the next snapshot replaces this one
  _ = ResumeAsync();
}

async Task ResumeAsync()
{
  await peer.WaitForEventRoomAsync();   // throws once the connection closes
  post(SendPendingState);               // back on the loop's thread
}
```

An event sent this way must fit in one frame (`MaxFrameSizeBytes`).

### Streams

A stream request returns a `Stream` that the caller reads at its own pace. The producer only sends what the reader has room for.

```csharp
// In the handler
public ValueTask<SocketStreamResponse> HandleStreamAsync(SocketPeer peer, SocketStreamRequest request, CancellationToken cancellationToken)
{
  var name = Path.GetFileName(request.ReadPayload<string>(peer.Codec));
  return ValueTask.FromResult(SocketStreamResponse.Success(File.OpenRead(Path.Combine("exports", name))));
}
```

```csharp
await using var download = await client.OpenStreamAsync("files", "export", "orders.csv");
await using var file = File.Create("orders.csv");
await download.CopyToAsync(file);
```

### Batches

Send many requests in one round trip, each with its own result.

```csharp
var results = await peer.RequestBatchAsync(
[
  new SocketBatchItem(1, "orders", "get", peer.Codec.Serialize(new OrderId(1))),
  new SocketBatchItem(2, "orders", "get", peer.Codec.Serialize(new OrderId(2)))
], TimeSpan.FromSeconds(5));
```

### Calling clients from the server

Every connection is a `SocketPeer`, and both of its ends can send. A `SocketPeerRegistry` is an observer that keeps track of the connected peers, so a server can reach a node by its ID or broadcast to all of them.

```csharp
var registry = new SocketPeerRegistry();
await using var hub = new SocketListener(new SocketFabricOptions { NodeId = "hub", Observer = registry });
// ...
var status = await registry.RequestAsync<StatusQuery, Status>("web-1", "health", "status", new StatusQuery());
```

### Connection addresses

`SocketPeer.RemoteEndPoint` and `LocalEndPoint` are the addresses of a connection's two ends, for listing
sessions or limiting attempts per client address. They are read once, when the connection is established, and
are still there after it closes. Over TCP they are `IPEndPoint`s, under TLS too. Over a Unix domain socket only
a bound socket has an address, which is usually just the listener's path: the server's `LocalEndPoint` and the
client's `RemoteEndPoint`. The other two are null, and all four are null on a socket pair.

### Handlers that call back the peer they serve

Each connection runs at most `MaxConcurrentHandlers` handlers at once, and a handler holds its slot until it returns. That allows a deadlock: node A's handler for a request from B calls B and waits for the answer, while B's handlers do the same to A. Once every handler on both sides is waiting, each callback is queued behind the handlers waiting for it, and every call runs into its timeout. A higher limit only moves the point where this happens.

Give the callback operations a handler lane, a pool of their own, on both nodes:

```csharp
var options = new SocketFabricOptions
{
    HandlerLanes = [new SocketHandlerLane("domain", "sync_columns", MaxConcurrentHandlers: 8)]
};
```

Requests and stream requests for a lane's operation, or for every operation of its service when `Operation` is null, run on the lane's own workers. They never wait behind the general handlers, and the general handlers never wait behind them. The sending side also keeps part of its message credit for lane requests, so general messages piling up at a busy node cannot stop a lane request from being sent. Events always run on the general handlers.

### Shutting down

`DisposeAsync` closes a connection without waiting for the handlers still running on it: they see their cancellation tokens cancelled and finish on their own, so a handler can even dispose its own connection. When you are about to release something the handlers use, wait for them first:

```csharp
await peer.DisposeAsync();
await peer.WaitForHandlersAsync(); // every handler callback has returned, OnDisconnectedAsync included
```

Don't await `WaitForHandlersAsync` from one of the connection's own handlers: it would wait for that handler.

To drain a server, stop taking connections first and let the open ones finish their work:

```csharp
await listener.StopAcceptingAsync(); // new connection attempts are refused from here on
// ... wait for the work in progress
await listener.DisposeAsync();       // closes the connections that are left
```

`StopAcceptingAsync` closes the listening socket, so the operating system refuses new connections at once, while
the connections already established and the handshakes in progress carry on. It can be called more than once
and at any time, and the listener can't be started again after it. A socket passed to `StartFromListenerAsync`
is closed too, but keeps listening while another process, such as a supervisor, still holds it open.

### Timeouts, retries and idempotency

Every call has a timeout (`RequestTimeout`, 10 seconds by default), and the deadline travels with the request: the remote handler's cancellation token fires when it passes. Cancelling a call cancels the remote handler too.

A timeout of `Timeout.InfiniteTimeSpan` means no deadline, whether a call passes it or it is the `RequestTimeout` that typed calls and `SocketClient` use. No timer runs and no deadline is sent: the call ends when the remote answers, when its cancellation token is cancelled, or when the connection closes, and only the last two cancel the remote handler. Use it for work that can legitimately run for a long time and enforces its own limits; a dead connection is still closed after `IdleTimeout`. A zero or other negative timeout means `RequestTimeout`. The timeout of `OpenStreamAsync` covers opening the stream. Once it has started, the producer's `StreamIdleTimeout` (30 seconds by default) bounds each wait for its next chunk and for the consumer to read; past it, the stream fails with `timeout`. Set it to `Timeout.InfiniteTimeSpan` for producers that may work a long time between chunks, or consumers that may pause reading.

`SocketClient` can retry. Mark a call idempotent and every attempt carries the same idempotency key, so the server runs it once and answers repeats from its cache:

```csharp
var id = await client.RequestAsync<CreateOrder, OrderId>(
    "orders", "create", order,
    new SocketClientRequestOptions { Idempotent = true, MaxAttempts = 3 });
```

When a call times out, the client first checks whether the connection is still alive. A half-open connection is closed, so the retry goes out on a new one instead of timing out again.

### Security

Authentication runs in the handshake, and nothing else is accepted before it succeeds.

```csharp
var options = new SocketFabricOptions
{
  NodeId = "api-1",

  // Each pair of nodes shares its own secret, so a node can only authenticate as itself.
  Authenticator = new HmacSocketAuthenticator(remoteNodeId => secrets.For(remoteNodeId)),

  // TLS, with each node's ID bound to its certificate.
  StreamFilter = TlsSocketStreamFilter.Create(certificate, "api-1", requireClientCertificate: true, bindNodeIdToCertificate: true),

  // Per-request, per-stream and per-event checks.
  Authorizer = new MyAuthorizer()
};
```

`new HmacSocketAuthenticator("shared-secret")` uses one secret for the whole cluster. Before a peer authenticates, handshake frames are limited to 16 KB, and a listener caps concurrent handshakes (`MaxPendingHandshakes`) and connections (`MaxConnections`).

A custom `ISocketAuthenticator` can also have the client authenticate the server last, as SCRAM does with its server signature. On the server, `CreateCompletionAsync` returns a completion, which is sent with the handshake's last frame only after the client's proof was accepted. On the client, `AuthenticateCompletionAsync` checks it before the connection counts as established; a refusal fails the connect with `unauthorized`. A server that sends none, including one built before completions existed, passes null. Both methods have defaults (no completion; accept), so existing authenticators work as before.

### Metrics

Everything is published under the meter `PureGate.Socket`:

```csharp
builder.Services.AddOpenTelemetry().WithMetrics(metrics => metrics.AddMeter(SocketMetrics.MeterName));
```

You can also watch them with `dotnet-counters monitor --counters PureGate.Socket`. Nothing is measured until a listener subscribes. For hooks into connection and request events, implement `ISocketObserver`.

### Serialization and AOT

`JsonSocketMessageCodec` uses System.Text.Json. For native AOT and trimming, give it a source-generated context:

```csharp
[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(Greeting))]
[JsonSerializable(typeof(Reply))]
partial class AppJson : JsonSerializerContext;

var options = new SocketFabricOptions { Codec = new JsonSocketMessageCodec(AppJson.Default) };
```

For the fastest typed calls, use a binary format such as MessagePack. Add the `MessagePack` package to your project and copy this codec; PureGate.Socket itself stays dependency-free:

```csharp
using System.Buffers;
using MessagePack;
using PureGate.Socket;

public sealed class MessagePackSocketMessageCodec : ISocketMessageCodec
{
    public static readonly MessagePackSocketMessageCodec Shared = new();

    public void Serialize<T>(T value, IBufferWriter<byte> output) => MessagePackSerializer.Serialize(output, value);

    public T Deserialize<T>(ReadOnlySequence<byte> payload) => MessagePackSerializer.Deserialize<T>(payload);
}

var options = new SocketFabricOptions { Codec = MessagePackSocketMessageCodec.Shared };
```

## Limits and defaults

Every limit is an option on `SocketFabricOptions`.

| Option | Default | What it bounds |
|---|---|---|
| `RequestTimeout` | 10 s | Each call, unless the call passes its own timeout; `Timeout.InfiniteTimeSpan` is no deadline |
| `MaxFrameSizeBytes` | 1 MB | One frame; larger messages are split into chunks automatically |
| `MaxDecompressedPayloadSizeBytes` | 128 MB | One message, after reassembly and decompression |
| `MaxConnectionMemoryBytes` | 256 MB | Everything a connection holds for its remote |
| `MaxInFlightRequests` | 1,024 | This side's outstanding calls and streams on a connection |
| `MaxConcurrentHandlers` | 100 | Handlers running at once on a connection |
| `HandlerLanes` | none | Operations with a handler pool of their own, each with its own limit (16 by default) |
| `MaxQueuedHandlers` | 4,096 | Messages waiting for a handler, which is also how many the remote may send ahead |
| `StreamWindowBytes` | 1 MB | Unread data per stream, growing up to `MaxStreamWindowBytes` (64 MB) |
| `StreamIdleTimeout` | 30 s | Each wait of a started stream's producer, for its next chunk or for the consumer to read; `Timeout.InfiniteTimeSpan` is no limit |
| `HeartbeatInterval` / `IdleTimeout` | 15 s / 45 s | Detection of dead connections |
| `MaxPendingHandshakes` / `MaxConnections` | 256 / unlimited | What a listener admits |
| `SocketBufferBytes` | 1 MB on Windows, system default elsewhere | Kernel buffers for TCP sockets created by the library |
| `MaxHeldUnixFileDescriptors` | 128 | Received file descriptors a connection holds before the application takes them |
| `WriteStallTimeout` | off | How long one socket write may wait for a remote that stopped reading before the connection closes |

## Documentation

- [Library guide](https://github.com/PureGate/PureGate.Socket/blob/main/src/PureGate.Socket/README.md): flow control, the memory budget, serialization and the full list of metrics.
- [Wire protocol](https://github.com/PureGate/PureGate.Socket/blob/main/docs/PROTOCOL.md): the frame format, the handshake, and flow control on the wire.
- [Competitor benchmark](https://github.com/PureGate/PureGate.Socket/tree/main/benchmark/Competitors): PureGate.Socket against gRPC, SignalR and StreamJsonRpc, with results.
- [Roadmap](https://github.com/PureGate/PureGate.Socket/blob/main/docs/ROADMAP.md).
- The [tests](https://github.com/PureGate/PureGate.Socket/tree/main/src/PureGate.Socket.Test) are working examples of every feature.

## Building and testing

```
dotnet build PureGate.Socket.slnx
dotnet test src/PureGate.Socket.Test
```

The suite includes seeded fuzz tests of the decoder and chaos tests through a proxy that fragments, delays and resets connections. A soak test, excluded by default, runs mixed chaotic traffic and then checks that every connection's state and every pooled buffer drains:

```
dotnet test src/PureGate.Socket.Test -c Release --filter Category=Soak
```

It runs for `PUREGATE_SOAK_SECONDS` (20 by default). The manual `soak` workflow on GitHub runs it for an hour.

When contributing: the build treats warnings as errors, and CI requires 85% line coverage.

## License

[MIT](https://github.com/PureGate/PureGate.Socket/blob/main/LICENSE)
