using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using PureGate.Socket.Protocol;
using PureGate.Socket.Transport;
using NetSocket = System.Net.Sockets.Socket;

namespace PureGate.Socket.Test;

// SocketListener.StopAcceptingAsync: a listener that takes no new connections and keeps the ones it has, as a
// server does while it drains.
public sealed partial class SocketFabricTests
{
  [Test]
  public async Task StopAccepting_KeepsEstablishedPeersWorkingAndRefusesNewConnections()
  {
    var payload = Enumerable.Range(0, 100_000).Select(index => (byte)(index % 251)).ToArray();
    var accepted = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    var listener = await StartListenerAsync(new SocketFabricOptions { NodeId = "server" }, new DelegateSocketPeerHandler
    {
      OnConnect = (peer, _) =>
      {
        accepted.TrySetResult(peer);
        return ValueTask.CompletedTask;
      },
      OnRequest = (peer, request, _) => ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<int>(peer.Codec) + 1)),
      OnStream = (_, _, _) => ValueTask.FromResult(SocketStreamResponse.Success(new MemoryStream(payload)))
    });
    try
    {
      var endpoint = listener.EndPoint;
      await using var client = await new SocketConnector().ConnectAsync(endpoint, new DelegateSocketPeerHandler
      {
        OnRequest = (peer, request, _) => ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<int>(peer.Codec) * 2))
      });
      var server = await accepted.Task.WaitAsync(TimeSpan.FromSeconds(5));
      // A stream opened before the listener stops is read after it.
      await using var openedBefore = await client.OpenStreamAsync("test", "download", 0);

      // Concurrent and repeated calls all return once the accept loop has ended.
      await Task.WhenAll(listener.StopAcceptingAsync().AsTask(), listener.StopAcceptingAsync().AsTask())
          .WaitAsync(TimeSpan.FromSeconds(5));
      await listener.StopAcceptingAsync();

      var refused = await Assert.ThrowsAsync<SocketException>(async () => await new SocketConnector().ConnectAsync(endpoint, null));
      Assert.That(refused.SocketErrorCode, Is.EqualTo(SocketError.ConnectionRefused));
      Assert.That(listener.EndPoint, Is.EqualTo(endpoint));
      Assert.That(() => listener.Bind(new IPEndPoint(IPAddress.Loopback, 0)), Throws.TypeOf<InvalidOperationException>());
      await Assert.ThrowsAsync<InvalidOperationException>(async () => await listener.StartAsync(new DelegateSocketPeerHandler()));
      await Assert.ThrowsAsync<InvalidOperationException>(async () =>
          await listener.StartAsync(new IPEndPoint(IPAddress.Loopback, 0), new DelegateSocketPeerHandler()));

      // The established connection carries on: requests both ways, and streams.
      Assert.That(await client.RequestAsync<int, int>("test", "next", 41), Is.EqualTo(42));
      Assert.That(await server.RequestAsync<int, int>("test", "double", 21), Is.EqualTo(42));
      Assert.That(await ReadAllAsync(openedBefore), Is.EqualTo(payload));
      await using (var openedAfter = await client.OpenStreamAsync("test", "download", 0))
        Assert.That(await ReadAllAsync(openedAfter), Is.EqualTo(payload));
      Assert.That(client.State, Is.EqualTo(SocketPeerState.Connected));

      // Disposing still closes what it accepted.
      await listener.DisposeAsync();
      await client.Completion.WaitAsync(TimeSpan.FromSeconds(5));
      await server.Completion.WaitAsync(TimeSpan.FromSeconds(5));
      await listener.StopAcceptingAsync();
    }
    finally
    {
      await listener.DisposeAsync();
    }
  }

  [Test]
  public async Task StopAccepting_LetsHandshakesInProgressFinish()
  {
    // The server side of the second handshake waits for Release.
    var filter = new BlockingSecondHandshakeFilter();
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { StreamFilter = filter },
        new DelegateSocketPeerHandler
        {
          OnRequest = (peer, request, _) => ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<int>(peer.Codec)))
        });
    var endpoint = listener.EndPoint;
    await using var first = await new SocketConnector().ConnectAsync(endpoint, null);
    var connecting = new SocketConnector().ConnectAsync(endpoint, null).AsTask();
    await filter.Waiting.Task.WaitAsync(TimeSpan.FromSeconds(5));

    // Returns without waiting for the handshake.
    await listener.StopAcceptingAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
    await Assert.ThrowsAsync<SocketException>(async () => await new SocketConnector().ConnectAsync(endpoint, null));
    Assert.That(connecting.IsCompleted, Is.False);

    filter.Release.TrySetResult();
    await using var second = await connecting.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(await second.RequestAsync<int, int>("test", "echo", 2), Is.EqualTo(2));
    Assert.That(await first.RequestAsync<int, int>("test", "echo", 1), Is.EqualTo(1));

    await listener.DisposeAsync();
    await first.Completion.WaitAsync(TimeSpan.FromSeconds(5));
    await second.Completion.WaitAsync(TimeSpan.FromSeconds(5));
  }

  [Test]
  public async Task StopAccepting_RacesWithConnectsWithoutLosingAConnection()
  {
    for (var round = 0; round < 8; round++)
    {
      var acceptFailures = 0;
      var listener = await StartListenerAsync(
          new SocketFabricOptions
          {
            Observer = new DelegateSocketObserver
            {
              OnPeerAcceptFailed = (_, _) => Interlocked.Increment(ref acceptFailures),
              OnListenerAcceptFailed = (_, _) => Interlocked.Increment(ref acceptFailures)
            }
          },
          new DelegateSocketPeerHandler
          {
            OnRequest = (_, request, _) => ValueTask.FromResult(new SocketResponse { Succeeded = true, Payload = request.Payload })
          });
      var kept = new List<SocketPeer>();
      try
      {
        var endpoint = listener.EndPoint;
        const int connectors = 16;
        using var start = new Barrier(connectors + 1);
        // Each connects, one connection after another, until a connect fails: the listener stops meanwhile.
        // Every connection made must work; each keeps its last one open.
        var connecting = Enumerable.Range(0, connectors).Select(_ => Task.Factory.StartNew(async () =>
        {
          start.SignalAndWait();
          var outcomes = new List<bool>();
          SocketPeer last = null;
          while (true)
          {
            SocketPeer peer;
            try
            {
              peer = await new SocketConnector().ConnectAsync(endpoint, null);
            }
            catch (Exception ex) when (ex is SocketException or IOException or SocketProtocolException)
            {
              return (Outcomes: outcomes, Last: last);
            }

            outcomes.Add((await peer.RequestAsync("test", "echo", [1], TimeSpan.FromSeconds(10))).Succeeded);
            if (last is not null)
              await last.DisposeAsync();
            last = peer;
          }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap()).ToArray();
        start.SignalAndWait();
        await Task.Delay(5 + round * 5);
        await listener.StopAcceptingAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        var results = await Task.WhenAll(connecting).WaitAsync(TimeSpan.FromSeconds(30));
        kept.AddRange(results.Select(result => result.Last).Where(peer => peer is not null));

        var outcomes = results.SelectMany(result => result.Outcomes).ToArray();
        Assert.That(outcomes, Is.Not.Empty, $"round {round}");
        Assert.That(outcomes, Has.All.True, $"round {round}");
        Assert.That(Volatile.Read(ref acceptFailures), Is.Zero, $"round {round}");
        await Assert.ThrowsAsync<SocketException>(async () => await new SocketConnector().ConnectAsync(endpoint, null));
        foreach (var peer in kept)
          Assert.That((await peer.RequestAsync("test", "echo", [2], TimeSpan.FromSeconds(10))).Succeeded, Is.True, $"round {round}");

        await listener.DisposeAsync();
        await Task.WhenAll(kept.Select(peer => peer.Completion)).WaitAsync(TimeSpan.FromSeconds(10));
      }
      finally
      {
        await listener.DisposeAsync();
        foreach (var peer in kept)
          await peer.DisposeAsync();
      }
    }
  }

  [Test]
  public async Task StopAccepting_RunsConcurrentlyWithDispose()
  {
    var listener = await StartListenerAsync(new SocketFabricOptions(), new DelegateSocketPeerHandler());
    await using var peer = await new SocketConnector().ConnectAsync(listener.EndPoint, null);

    await Task.WhenAll(listener.StopAcceptingAsync().AsTask(), listener.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(10));
    await peer.Completion.WaitAsync(TimeSpan.FromSeconds(5));

    // Before binding, it just keeps the listener from being bound.
    await using var unbound = new SocketListener();
    await unbound.StopAcceptingAsync();
    Assert.That(() => unbound.Bind(new IPEndPoint(IPAddress.Loopback, 0)), Throws.TypeOf<InvalidOperationException>());
  }

  [Test]
  public async Task StopAccepting_StillServesConnectedSocketsHandedToAccept()
  {
    await using var listener = new SocketListener();
    await listener.StopAcceptingAsync();
    var (serverEnd, clientEnd) = await NewTcpPairAsync();
    var serving = listener.AcceptAsync(serverEnd, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) => ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<int>(peer.Codec)))
    }).AsTask();
    await using var client = await new SocketConnector().ConnectAsync(clientEnd, null);
    await serving.WaitAsync(TimeSpan.FromSeconds(10));

    Assert.That(await client.RequestAsync<int, int>("test", "echo", 7), Is.EqualTo(7));
    await listener.DisposeAsync();
    await client.Completion.WaitAsync(TimeSpan.FromSeconds(5));
  }

  [Test]
  public async Task StopAccepting_ClosesAnAdoptedTcpListener()
  {
    using var original = new NetSocket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    original.Bind(new IPEndPoint(IPAddress.Loopback, 0));
    original.Listen(8);
    var handle = original.SafeHandle;
    await using var listener = new SocketListener();
    await listener.StartFromListenerAsync(original, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) => ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<int>(peer.Codec)))
    });
    var endpoint = listener.EndPoint;
    await using var peer = await new SocketConnector().ConnectAsync(endpoint, null);

    await listener.StopAcceptingAsync();

    Assert.That(handle.IsClosed, Is.True);
    var refused = await Assert.ThrowsAsync<SocketException>(async () => await new SocketConnector().ConnectAsync(endpoint, null));
    Assert.That(refused.SocketErrorCode, Is.EqualTo(SocketError.ConnectionRefused));
    Assert.That(await peer.RequestAsync<int, int>("test", "echo", 3), Is.EqualTo(3));
  }

  [Test]
  public async Task StopAccepting_RemovesTheUnixSocketPathTheListenerBound()
  {
    using var path = new UnixSocketPath();
    await using var listener = new SocketListener();
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) => ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<int>(peer.Codec)))
    });
    await using var peer = await new SocketConnector().ConnectAsync(path.EndPoint, null);

    await listener.StopAcceptingAsync();

    Assert.That(File.Exists(path.EndPoint.ToString()), Is.False);
    await Assert.ThrowsAsync<SocketException>(async () => await new SocketConnector().ConnectAsync(path.EndPoint, null));
    Assert.That(await peer.RequestAsync<int, int>("test", "echo", 5), Is.EqualTo(5));
    Assert.That(listener.LocalEndPoint.ToString(), Is.EqualTo(path.EndPoint.ToString()));
  }

  [Test]
  public async Task StopAccepting_LeavesAnAdoptedUnixListenerToItsOwner()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    using var owner = NewUnixSocket();
    owner.Bind(path.EndPoint);
    owner.Listen(8);
    var descriptor = DuplicateUnixDescriptor(owner.SafeHandle);
    if (descriptor < 0)
      throw new IOException($"dup failed: {Marshal.GetLastPInvokeError()}");
    using var adopted = new NetSocket(new SafeSocketHandle((IntPtr)descriptor, ownsHandle: true));
    await using var listener = new SocketListener();
    await listener.StartFromListenerAsync(adopted, null);
    await using var peer = await new SocketConnector().ConnectAsync(path.EndPoint, null);

    await listener.StopAcceptingAsync();

    // The listener's descriptor is closed; the owner's keeps the path and the socket listening.
    Assert.That(adopted.SafeHandle.IsClosed, Is.True);
    Assert.That(File.Exists(path.EndPoint.ToString()), Is.True);
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
    using var client = NewUnixSocket();
    await client.ConnectAsync(path.EndPoint, timeout.Token);
    using var accepted = await owner.AcceptAsync(timeout.Token);
    Assert.That(peer.State, Is.EqualTo(SocketPeerState.Connected));
  }

  static async Task<byte[]> ReadAllAsync(Stream stream)
  {
    using var output = new MemoryStream();
    await stream.CopyToAsync(output);
    return output.ToArray();
  }
}
