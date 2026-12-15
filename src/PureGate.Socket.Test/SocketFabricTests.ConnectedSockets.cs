using System.Buffers;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using PureGate.Socket.Protocol;
using PureGate.Socket.Serialization;
using PureGate.Socket.Transport;
using NetSocket = System.Net.Sockets.Socket;

namespace PureGate.Socket.Test;

// Connections over sockets that are already connected (SocketConnector.ConnectAsync(Socket) and
// SocketListener.AcceptAsync(Socket)), sending events without waiting (TrySendEvent), and closing connections
// whose remote stops reading (WriteStallTimeout).
public sealed partial class SocketFabricTests
{
  [Test]
  public async Task ConnectedSocket_SocketPairServesBothWaysAndPassesDescriptors()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var file = CreateIndexedFiles(path, 1)[0];
    var (serverEnd, clientEnd) = NewSocketPair();
    var options = new SocketFabricOptions { EnableUnixFileDescriptors = true };
    // Never bound or started: it only serves what it is handed.
    var listener = new SocketListener(options);
    var serving = listener.AcceptAsync(serverEnd, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) =>
      {
        using var received = request.TakeFileDescriptors().SingleOrDefault();
        return ValueTask.FromResult(SocketResponse.Success(peer.Codec,
            request.ReadPayload<string>(peer.Codec) + (received is null ? "" : ReadByte(received).ToString())));
      }
    }).AsTask();
    var connecting = new SocketConnector(options).ConnectAsync(clientEnd, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) => ValueTask.FromResult(SocketResponse.Success(peer.Codec, "client got " + request.ReadPayload<string>(peer.Codec)))
    }).AsTask();
    await Task.WhenAll(serving, connecting).WaitAsync(TimeSpan.FromSeconds(10));
    var server = await serving;
    await using var client = await connecting;

    Assert.That(client.SupportsUnixFileDescriptors, Is.True);
    Assert.That(await client.RequestAsync<string, string>("test", "echo", "plain"), Is.EqualTo("plain"));
    using (var source = File.OpenHandle(file))
    using (var reply = await client.RequestWithFileDescriptorsAsync("test", "echo", "file ", [source]))
      Assert.That(reply.Result.ReadPayload<string>(client.Codec), Is.EqualTo("file 0"));
    Assert.That(await server.RequestAsync<string, string>("test", "call", "back"), Is.EqualTo("client got back"));

    // The listener closes what it accepted, and takes no more.
    await listener.DisposeAsync();
    await client.Completion.WaitAsync(TimeSpan.FromSeconds(5));
    var (late, other) = NewSocketPair();
    using (other)
    {
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await listener.AcceptAsync(late, null));
      Assert.That(late.SafeHandle.IsClosed, Is.True);
    }
  }

  [Test]
  public async Task ConnectedSocket_TcpPairServes()
  {
    var (serverEnd, clientEnd) = await NewTcpPairAsync();
    using var acceptedSocket = serverEnd;
    using var connectedSocket = clientEnd;
    await using var listener = new SocketListener();
    var serving = listener.AcceptAsync(serverEnd, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) => ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<int>(peer.Codec) + 1))
    }).AsTask();
    var connecting = new SocketConnector().ConnectAsync(clientEnd, null).AsTask();
    await Task.WhenAll(serving, connecting).WaitAsync(TimeSpan.FromSeconds(10));
    await using var client = await connecting;
    Assert.That(await client.RequestAsync<int, int>("test", "next", 41), Is.EqualTo(42));
    Assert.That(serverEnd.NoDelay, Is.True);
  }

  [Test]
  public async Task AdoptedTcpListener_TransfersOwnershipAfterListening()
  {
    using var original = new NetSocket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    original.Bind(new IPEndPoint(IPAddress.Loopback, 0));
    var handle = original.SafeHandle;
    await using var listener = new SocketListener();

    await Assert.ThrowsAsync<ArgumentException>(async () => await listener.StartFromListenerAsync(original, null));
    Assert.That(handle.IsClosed, Is.False);
    original.Listen(1);

    await listener.StartFromListenerAsync(original, null);
    await using var peer = await new SocketConnector().ConnectAsync(listener.LocalEndPoint, null);
    Assert.That(peer.State, Is.EqualTo(SocketPeerState.Connected));

    await listener.DisposeAsync();
    await peer.Completion.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(handle.IsClosed, Is.True);
  }

  [TestCase(true)]
  [TestCase(false)]
  public async Task ConnectedSocket_SilentRemoteTimesOutAndClosesTheSocket(bool serverSide)
  {
    var (mine, silent) = await NewTcpPairAsync();
    using (silent)
    {
      var options = new SocketFabricOptions { HandshakeTimeout = TimeSpan.FromMilliseconds(300) };
      await using var listener = new SocketListener(options);
      var started = Stopwatch.StartNew();
      var error = await Assert.ThrowsAsync<SocketException>(async () =>
      {
        if (serverSide)
          await listener.AcceptAsync(mine, null);
        else
          await new SocketConnector(options).ConnectAsync(mine, null);
      });
      Assert.That(error.SocketErrorCode, Is.EqualTo(SocketError.TimedOut));
      Assert.That(started.Elapsed, Is.LessThan(TimeSpan.FromSeconds(5)));
      Assert.That(mine.SafeHandle.IsClosed, Is.True);
    }
  }

  [Test]
  public async Task ConnectedSocket_AcceptRespectsMaxConnectionsAndChecksArguments()
  {
    await using var listener = new SocketListener(new SocketFabricOptions { MaxConnections = 1 });
    var (serverEnd, clientEnd) = await NewTcpPairAsync();
    var serving = listener.AcceptAsync(serverEnd, null).AsTask();
    await using var client = await new SocketConnector().ConnectAsync(clientEnd, null);
    await serving.WaitAsync(TimeSpan.FromSeconds(10));

    var (refused, other) = await NewTcpPairAsync();
    using (other)
    {
      var error = await Assert.ThrowsAsync<SocketProtocolException>(async () => await listener.AcceptAsync(refused, null));
      Assert.That(error.ErrorCode, Is.EqualTo(SocketProtocolError.Overloaded));
      Assert.That(refused.SafeHandle.IsClosed, Is.True);
    }

    // Argument errors come first and leave the socket to the caller: a datagram socket, or one not connected.
    using var datagram = new NetSocket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
    using var unconnected = new NetSocket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    foreach (var socket in new[] { datagram, unconnected })
    {
      await Assert.ThrowsAsync<ArgumentException>(async () => await listener.AcceptAsync(socket, null));
      await Assert.ThrowsAsync<ArgumentException>(async () => await new SocketConnector().ConnectAsync(socket, null));
      Assert.That(socket.SafeHandle.IsClosed, Is.False);
    }
    await Assert.ThrowsAsync<ArgumentNullException>(async () =>
        await new SocketConnector().ConnectAsync((NetSocket)null, null));
  }

  [Test]
  public async Task TrySendEvent_SendsAtOnceRefusesWithoutRoomAndResumesAfterWaiting()
  {
    var received = new List<int>();
    var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    // A remote that queues one message and handles one at a time, stuck on the gate.
    await using var listener = new SocketListener(new SocketFabricOptions { MaxQueuedHandlers = 1 });
    await listener.StartAsync(new IPEndPoint(IPAddress.Loopback, 0), new DelegateSocketPeerHandler
    {
      OnEvent = async (peer, socketEvent, _) =>
      {
        lock (received)
          received.Add(socketEvent.Operation == "raw" ? socketEvent.Payload.Span[0] : socketEvent.ReadPayload<int>(peer.Codec));
        await gate.Task;
      }
    });
    await using var peer = await new SocketConnector().ConnectAsync(listener.EndPoint, null);

    var accepted = 0;
    Task room = null;
    while (accepted < 10)
    {
      if (peer.TrySendEvent("test", "tick", accepted))
      {
        accepted++;
        continue;
      }

      room = peer.WaitForEventRoomAsync().AsTask();
      if (await Task.WhenAny(room, Task.Delay(300)) != room)
        break;
    }

    // At most the one being handled, one queued and one in flight: the rest was refused, not queued.
    Assert.That(accepted, Is.InRange(1, 3));
    Assert.That(peer.TrySendEvent("test", "tick", -1), Is.False);
    Assert.That(room.IsCompleted, Is.False);

    gate.TrySetResult();
    await room.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(peer.TrySendEvent("test", "raw", new byte[] { 99 }), Is.True);
    await WaitUntilAsync(() => { lock (received) return received.Count == accepted + 1; }, TimeSpan.FromSeconds(5));
    lock (received)
      Assert.That(received, Is.EqualTo(Enumerable.Range(0, accepted).Append(99)));
  }

  [Test]
  public async Task TrySendEvent_TooLargeThrowsWithoutLosingRoomAndClosedReturnsFalse()
  {
    var events = 0;
    var options = new SocketFabricOptions { MaxQueuedHandlers = 1, MaxFrameSizeBytes = 1024 };
    var listener = new SocketListener(options);
    await listener.StartAsync(new IPEndPoint(IPAddress.Loopback, 0), new DelegateSocketPeerHandler
    {
      OnEvent = (_, _, _) =>
      {
        Interlocked.Increment(ref events);
        return ValueTask.CompletedTask;
      }
    });
    await using var peer = await new SocketConnector(options).ConnectAsync(listener.EndPoint, null);

    var error = Assert.Throws<SocketProtocolException>(() => peer.TrySendEvent("test", "large", new byte[4096]));
    Assert.That(error.ErrorCode, Is.EqualTo(SocketProtocolError.PayloadTooLarge));
    // The only credit was given back: the next event goes.
    Assert.That(peer.TrySendEvent("test", "small", 1), Is.True);
    await WaitUntilAsync(() => Volatile.Read(ref events) == 1, TimeSpan.FromSeconds(5));

    await listener.DisposeAsync();
    await peer.Completion.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(peer.TrySendEvent("test", "late", 2), Is.False);
    var closed = await Assert.ThrowsAsync<SocketProtocolException>(async () => await peer.WaitForEventRoomAsync());
    Assert.That(closed.ErrorCode, Is.EqualTo(SocketProtocolError.ConnectionClosed));
  }

  [TestCase(true)]
  [TestCase(false)]
  public async Task WriteStall_ClosesAConnectionWhoseRemoteStopsReading(bool stallTimeout)
  {
    const int socketBufferBytes = 64 * 1024;
    var connected = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = new SocketListener(new SocketFabricOptions
    {
      SocketBufferBytes = socketBufferBytes,
      WriteStallTimeout = stallTimeout ? TimeSpan.FromMilliseconds(300) : TimeSpan.Zero
    });
    await listener.StartAsync(new IPEndPoint(IPAddress.Loopback, 0), new DelegateSocketPeerHandler
    {
      OnConnect = (peer, _) =>
      {
        connected.TrySetResult(peer);
        return ValueTask.CompletedTask;
      },
      OnRequest = (_, _, _) => ValueTask.FromResult(new SocketResponse { Succeeded = true, Payload = new byte[8 * 1024 * 1024] })
    });
    var filter = new StopReadingStreamFilter();
    await using var client = await new SocketConnector(new SocketFabricOptions
    {
      SocketBufferBytes = socketBufferBytes,
      StreamFilter = filter
    })
        .ConnectAsync(listener.EndPoint, null);
    var server = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));

    // The client keeps its connection, and its heartbeats, but reads nothing more.
    filter.StopReading();
    _ = client.RequestAsync("test", "large", [], TimeSpan.FromSeconds(30)).AsTask();

    var closed = await Task.WhenAny(server.Completion, Task.Delay(TimeSpan.FromSeconds(stallTimeout ? 10 : 2)));
    Assert.That(closed == server.Completion, Is.EqualTo(stallTimeout));
  }

  [Test]
  public async Task ConnectedSocket_ConcurrentAcceptsNeverPassTheLimits()
  {
    RequireLinux();
    // A check-then-take race is narrow, so it gets many tries: each round races 64 admissions for one slot.
    const int attempts = 64;
    for (var round = 0; round < 25; round++)
    {
      var pairs = Enumerable.Range(0, attempts).Select(_ => NewSocketPair()).ToArray();
      var listener = new SocketListener(new SocketFabricOptions
      {
        MaxConnections = 1,
        MaxPendingHandshakes = 1,
        HandshakeTimeout = TimeSpan.FromSeconds(30)
      });
      try
      {
        // The other ends stay silent, so an admitted handshake waits; everything else must be refused. A
        // thread each, released together, so the admissions really race.
        using var start = new Barrier(attempts);
        var accepts = pairs.Select(pair => Task.Factory.StartNew(async () =>
        {
          start.SignalAndWait();
          try
          {
            await listener.AcceptAsync(pair.Item1, null);
            return "accepted";
          }
          catch (SocketProtocolException ex) when (ex.ErrorCode == SocketProtocolError.Overloaded)
          {
            return "refused";
          }
          catch (ObjectDisposedException)
          {
            return "admitted";
          }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap()).ToArray();

        await WaitUntilAsync(() => accepts.Count(task => task.IsCompleted) >= attempts - 1, TimeSpan.FromSeconds(3));
        await listener.DisposeAsync();
        var outcomes = await Task.WhenAll(accepts);
        Assert.That(outcomes.Count(outcome => outcome == "admitted"), Is.EqualTo(1), $"round {round}");
        Assert.That(outcomes.Count(outcome => outcome == "refused"), Is.EqualTo(attempts - 1), $"round {round}");
      }
      finally
      {
        await listener.DisposeAsync();
        foreach (var (_, other) in pairs)
          other.Dispose();
      }
    }
  }

  [Test]
  public async Task ConnectedSocket_DisposeWaitsForAcceptsInProgress()
  {
    var (mine, silent) = await NewTcpPairAsync();
    using (silent)
    {
      var listener = new SocketListener(new SocketFabricOptions { HandshakeTimeout = TimeSpan.FromSeconds(30) });
      var accepting = listener.AcceptAsync(mine, null).AsTask();
      await Task.Delay(100);
      Assert.That(accepting.IsCompleted, Is.False);

      await listener.DisposeAsync();
      // Closed before DisposeAsync returned, not some time after.
      Assert.That(mine.SafeHandle.IsClosed, Is.True);
      await Assert.ThrowsAsync<ObjectDisposedException>(async () => await accepting);
    }
  }

  sealed class SendDuringFlush : Observability.ISocketObserver
  {
    int events;

    public void FrameSent(SocketPeer peer, SocketMessageKind kind, int payloadBytes)
    {
      // The first event is encoded but has not reached the socket yet.
      if (kind == SocketMessageKind.Event && Interlocked.Increment(ref events) == 1)
        peer.TrySendEvent("test", "event", new byte[] { 2 });
    }
  }

  [Test]
  public async Task InlineFlushHandsOffAnEventQueuedByTheObserver()
  {
    var received = new List<byte>();
    var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", EventOrdering = SocketEventOrdering.Sequential },
        new DelegateSocketPeerHandler
        {
          OnEvent = (_, message, _) =>
          {
            received.Add(message.Payload.Span[0]);
            if (received.Count == 2)
              done.TrySetResult();
            return ValueTask.CompletedTask;
          }
        });
    await using var peer = await ConnectAsync(listener,
        new SocketFabricOptions { NodeId = "client", Observer = new SendDuringFlush() });
    await peer.SendEventAsync("test", "event", new byte[] { 1 });
    await done.Task.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(received, Is.EqualTo(new byte[] { 1, 2 }));
    await WaitUntilAsync(() => peer.Diagnostics.IsIdle, TimeSpan.FromSeconds(5));
    Assert.That(peer.Diagnostics.IsIdle, Is.True);
  }

  [Test]
  public async Task TrySendEvent_RefusesWhenTheWriteBufferFilledWhileItSerialized()
  {
    await using var listener = new SocketListener();
    await listener.StartAsync(new IPEndPoint(IPAddress.Loopback, 0), new DelegateSocketPeerHandler());
    var codec = new PausingCodec();
    var filter = new StopWritingStreamFilter();
    await using var peer = await new SocketConnector(new SocketFabricOptions { Codec = codec, StreamFilter = filter })
        .ConnectAsync(listener.EndPoint, null);

    // Nothing reaches the socket from now on, so what is encoded stays in the write buffer.
    filter.StopWriting();
    var paused = Task.Run(() => peer.TrySendEvent("test", "paused", PausingCodec.Pause));
    await codec.Paused.WaitAsync(TimeSpan.FromSeconds(5));

    // Filled meanwhile: a fresh send finds no room.
    var chunk = new byte[256 * 1024];
    var filled = 0;
    while (peer.TrySendEvent("test", "fill", chunk) && filled < 100)
      filled++;
    Assert.That(filled, Is.InRange(1, 99));
    Assert.That(peer.TrySendEvent("test", "fresh", chunk), Is.False);

    // The paused send looked before the buffer filled; it must look again before it queues.
    codec.Resume();
    Assert.That(await paused.WaitAsync(TimeSpan.FromSeconds(5)), Is.False);
  }

  static async Task<(NetSocket Server, NetSocket Client)> NewTcpPairAsync()
  {
    using var listener = new NetSocket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
    listener.Listen(1);

    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
    var client = new NetSocket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    try
    {
      await client.ConnectAsync(listener.LocalEndPoint, timeout.Token);
      return (await listener.AcceptAsync(timeout.Token), client);
    }
    catch
    {
      client.Dispose();
      throw;
    }
  }

  // A socket pair (socketpair(2)): connected Unix stream sockets, with nothing listening anywhere.
  static (NetSocket, NetSocket) NewSocketPair()
  {
    var descriptors = new int[2];
    if (SocketPair(1, 1 | 0x80000, 0, descriptors) != 0) // AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC
      throw new IOException($"socketpair failed: {Marshal.GetLastPInvokeError()}");
    return (new NetSocket(new SafeSocketHandle((IntPtr)descriptors[0], ownsHandle: true)),
        new NetSocket(new SafeSocketHandle((IntPtr)descriptors[1], ownsHandle: true)));
  }

  [DllImport("libc", EntryPoint = "socketpair", SetLastError = true)]
  static extern int SocketPair(int domain, int type, int protocol, [Out] int[] descriptors);

  // JSON, except that serializing Pause waits until Resume.
  sealed class PausingCodec : ISocketMessageCodec
  {
    public const string Pause = "pause";
    readonly TaskCompletionSource paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
    readonly ManualResetEventSlim resumed = new();

    public Task Paused => paused.Task;

    public void Resume() => resumed.Set();

    public void Serialize<T>(T value, IBufferWriter<byte> output)
    {
      if (value is string text && text == Pause)
      {
        paused.TrySetResult();
        resumed.Wait(TimeSpan.FromSeconds(10));
      }
      JsonSocketMessageCodec.Shared.Serialize(value, output);
    }

    public T Deserialize<T>(ReadOnlySequence<byte> payload) => JsonSocketMessageCodec.Shared.Deserialize<T>(payload);
  }

  // A client filter whose stream stops writing on request: its writes then never complete.
  sealed class StopWritingStreamFilter : ISocketStreamFilter
  {
    volatile bool Stopped;

    public void StopWriting() => Stopped = true;

    public ValueTask<Stream> WrapClientAsync(Stream stream, string localNodeId, CancellationToken cancellationToken) =>
        ValueTask.FromResult<Stream>(new StoppableWriteStream(stream, this));

    public ValueTask<Stream> WrapServerAsync(Stream stream, string localNodeId, CancellationToken cancellationToken) =>
        ValueTask.FromResult<Stream>(new StoppableWriteStream(stream, this));

    sealed class StoppableWriteStream(Stream inner, StopWritingStreamFilter filter) : Stream
    {
      public override bool CanRead => true;
      public override bool CanSeek => false;
      public override bool CanWrite => true;
      public override long Length => throw new NotSupportedException();

      public override long Position
      {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
      }

      public override void Flush() => inner.Flush();
      public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);
      public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);

      public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
          inner.ReadAsync(buffer, cancellationToken);

      public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);

      public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
      {
        if (filter.Stopped)
          await Task.Delay(Timeout.Infinite, cancellationToken);
        await inner.WriteAsync(buffer, cancellationToken);
      }

      public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
      public override void SetLength(long value) => throw new NotSupportedException();

      protected override void Dispose(bool disposing)
      {
        if (disposing)
          inner.Dispose();
        base.Dispose(disposing);
      }
    }
  }

  // A client filter whose stream stops reading on request, while writing on as before.
  sealed class StopReadingStreamFilter : ISocketStreamFilter
  {
    volatile bool Stopped;

    public void StopReading() => Stopped = true;

    public ValueTask<Stream> WrapClientAsync(Stream stream, string localNodeId, CancellationToken cancellationToken) =>
        ValueTask.FromResult<Stream>(new StoppableReadStream(stream, this));

    public ValueTask<Stream> WrapServerAsync(Stream stream, string localNodeId, CancellationToken cancellationToken) =>
        ValueTask.FromResult<Stream>(new StoppableReadStream(stream, this));

    sealed class StoppableReadStream(Stream inner, StopReadingStreamFilter filter) : Stream
    {
      public override bool CanRead => true;
      public override bool CanSeek => false;
      public override bool CanWrite => true;
      public override long Length => throw new NotSupportedException();

      public override long Position
      {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
      }

      public override void Flush() => inner.Flush();
      public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);
      public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);

      public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
      {
        if (filter.Stopped)
          await Task.Delay(Timeout.Infinite, cancellationToken);
        return await inner.ReadAsync(buffer, cancellationToken);
      }

      public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);

      public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) =>
          inner.WriteAsync(buffer, cancellationToken);

      public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
      public override void SetLength(long value) => throw new NotSupportedException();

      protected override void Dispose(bool disposing)
      {
        if (disposing)
          inner.Dispose();
        base.Dispose(disposing);
      }
    }
  }
}
