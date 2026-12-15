using System.Buffers;
using System.Net;
using System.Net.Sockets;
using PureGate.Socket.Framing;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;
using PureGate.Socket.Transport;

namespace PureGate.Socket.Test;

public sealed partial class SocketFabricTests
{
  static SocketFabricOptions LocalOptions(string node) =>
      new() { NodeId = node, OptimizeLocalRequests = true };

  static bool WarmLocalPeer(SocketPeer peer)
  {
    for (var i = 0; i < 500; i++)
    {
      var reply = peer.Request("test", "echo", [(byte)i], TimeSpan.FromSeconds(2));
      if (!reply.Succeeded || reply.Payload.Span[0] != (byte)i)
        return false;
      if (peer.InLocalBurst && i >= 16)
        return true;
    }
    return false;
  }

  [Test]
  public async Task LocalRequests_RefusedConnectAndCancelledHandshake()
  {
    var connector = new SocketConnector(LocalOptions("client"));
    using var listener = new System.Net.Sockets.Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
    var endpoint = listener.LocalEndPoint;
    var refused = await Assert.ThrowsAsync<SocketException>(async () => await connector.ConnectAsync(endpoint, null));
    Assert.That(refused.SocketErrorCode, Is.EqualTo(SocketError.ConnectionRefused));

    listener.Listen(1);
    using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(5));
    var connect = connector.ConnectAsync(endpoint, null, cancel.Token).AsTask();
    using var accepted = await listener.AcceptAsync(cancel.Token);
    var firstByte = new byte[1];
    Assert.That(await accepted.ReceiveAsync(firstByte, SocketFlags.None, cancel.Token), Is.EqualTo(1));
    cancel.Cancel();
    await Assert.CatchAsync<OperationCanceledException>(async () => await connect.WaitAsync(TimeSpan.FromSeconds(3)));
  }

  [Test]
  public async Task LocalRequests_FragmentedPrefixAndBufferedNextFrame()
  {
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler());
    using var tcp = new TcpClient(AddressFamily.InterNetwork);
    await tcp.ConnectAsync(listener.EndPoint);
    var stream = tcp.GetStream();
    await RunRawNoAuthHandshakeAsync(stream);

    using var bytes = new MemoryStream();
    var writer = new SocketFrameWriter(bytes, 1024);
    for (var id = 1; id <= 2; ++id)
      await writer.WriteAsync(new SocketFrame { Kind = SocketMessageKind.Ping, MessageId = id }, default);
    var frames = bytes.ToArray();
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
    await stream.WriteAsync(frames.AsMemory(0, 2), timeout.Token);
    await Task.Delay(20, timeout.Token);
    await stream.WriteAsync(frames.AsMemory(2), timeout.Token);
    var reader = SocketPeer.CreateReader(stream, LocalOptions("client").Normalize());
    for (var id = 1; id <= 2; ++id)
    {
      var pong = await reader.ReadAsync(timeout.Token);
      Assert.That(pong.Kind, Is.EqualTo(SocketMessageKind.Pong));
      Assert.That(pong.MessageId, Is.EqualTo(id));
    }
  }

  [Test]
  public async Task LocalRequests_MoreIdlePeersThanReadinessSlots()
  {
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      OnRequest = (_, request, _) => ValueTask.FromResult(new SocketResponse { Succeeded = true, Payload = request.Payload })
    });
    var peers = new List<SocketPeer>();
    try
    {
      // Both ends wait in this process. Leave the first connections idle while opening the rest.
      for (var i = 0; i < LinuxUnixSocket.LocalReadLimit / 2 + 5; ++i)
        peers.Add(await ConnectAsync(listener, LocalOptions($"client-{i}")));
      for (var i = peers.Count - 1; i >= 0; --i)
      {
        var reply = await peers[i].RequestAsync("test", "echo", [(byte)i], TimeSpan.FromSeconds(3));
        Assert.That(reply.Payload.ToArray(), Is.EqualTo(new byte[] { (byte)i }));
      }
    }
    finally
    {
      await Task.WhenAll(peers.Select(p => p.DisposeAsync().AsTask())).WaitAsync(TimeSpan.FromSeconds(10));
    }
  }

  sealed class TestReply(byte[] bytes) : IMemoryOwner<byte>
  {
    public Memory<byte> Memory => bytes;
    public int Releases;
    public void Dispose()
    {
      Array.Fill(bytes, (byte)0xff);
      Interlocked.Increment(ref Releases);
    }
  }

  [Test]
  public async Task LocalRequests_ReleaseOwnedReplyWhenPeerClosesBeforeWrite()
  {
    var owner = new TestReply([42]);
    var serving = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      OnRequest = async (server, _, _) =>
      {
        serving.SetResult(server);
        await server.DisposeAsync();
        return SocketResponse.SuccessOwned(owner, 1);
      }
    });
    await using var peer = await ConnectAsync(listener, LocalOptions("client"));
    var reply = await peer.RequestAsync("test", "close", [], TimeSpan.FromSeconds(3));
    Assert.That(reply.Succeeded, Is.False);
    var server = await serving.Task.WaitAsync(TimeSpan.FromSeconds(3));
    await server.WaitForHandlersAsync().WaitAsync(TimeSpan.FromSeconds(3));
    Assert.That(owner.Releases, Is.EqualTo(1));
  }

  [Test]
  public async Task LocalRequests_SlicesAndOwnedRepliesSurviveBatchingAndReplay()
  {
    var replies = new System.Collections.Concurrent.ConcurrentQueue<TestReply>();
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      OnRequest = (_, request, _) =>
      {
        var owner = new TestReply([.. request.Payload.Span, 99]);
        replies.Enqueue(owner);
        return ValueTask.FromResult(SocketResponse.SuccessOwned(owner, request.Payload.Length));
      }
    });
    await using var peer = await ConnectAsync(listener, LocalOptions("client"));
    var slice = new ArraySegment<byte>([0, 1, 2, 3], 1, 2);
    var reply = await Dedicated(() => peer.RequestBuffer("test", "echo", slice));
    var timeout = TimeSpan.FromSeconds(3);
    var first = await peer.RequestAsync("test", "echo", [4], timeout, "same");
    var second = await peer.RequestAsync("test", "echo", [5], timeout, "same");
    var batch = await peer.RequestBatchAsync([new SocketBatchItem(1, "test", "echo", [6])], timeout);
    Assert.That(reply.Payload.ToArray(), Is.EqualTo(new byte[] { 1, 2 }));
    Assert.That(first.Payload.ToArray(), Is.EqualTo(new byte[] { 4 }));
    Assert.That(second.Payload.ToArray(), Is.EqualTo(new byte[] { 4 }));
    Assert.That(batch[0].Payload, Is.EqualTo(new byte[] { 6 }));
    Assert.That(replies, Has.Count.EqualTo(3));
    Assert.That(replies.Select(r => r.Releases), Is.All.EqualTo(1));
  }

  [Test]
  public async Task LocalRequests_ReturnToAsyncReadsForLargeRepliesStreamsAndIdlePeers()
  {
    var bytes = new byte[256 * 1024];
    Random.Shared.NextBytes(bytes);
    SocketPeer server = null;
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      OnRequest = (p, request, _) =>
      {
        if (!Thread.CurrentThread.IsThreadPoolThread)
          Volatile.Write(ref server, p);
        return ValueTask.FromResult(new SocketResponse
        {
          Succeeded = true,
          Payload = request.Operation == "large" ? bytes : request.Payload
        });
      },
      OnStream = (_, _, _) => ValueTask.FromResult(SocketStreamResponse.Success(new MemoryStream(bytes)))
    });
    await using var peer = await ConnectAsync(listener, LocalOptions("client"));
    var received = await Dedicated(() =>
    {
      if (!WarmLocalPeer(peer))
        return null;
      return peer.Request("test", "large", [], TimeSpan.FromSeconds(3)).Payload.ToArray();
    });
    Assert.That(received, Is.EqualTo(bytes));
    Assert.That(await Dedicated(() => WarmLocalPeer(peer)), Is.True);
    await using (var stream = await peer.OpenStreamAsync("test", "get", [], TimeSpan.FromSeconds(3)))
    {
      using var output = new MemoryStream();
      await stream.CopyToAsync(output);
      Assert.That(output.ToArray(), Is.EqualTo(bytes));
    }
    Assert.That(await Dedicated(() => WarmLocalPeer(peer)), Is.True);
    Assert.That(Volatile.Read(ref server), Is.Not.Null);
    await WaitUntilAsync(() => !peer.InLocalBurst && !server.InLocalBurst, TimeSpan.FromSeconds(3));
    var last = await peer.RequestAsync("test", "echo", [7], TimeSpan.FromSeconds(2));
    Assert.That(last.Payload.ToArray(), Is.EqualTo(new byte[] { 7 }));
    Assert.That(peer.Diagnostics.PendingRequests, Is.Zero);
  }

  [Test]
  public async Task LocalRequests_BlockedHandlerAllowsSharedRequestsAndCancellation()
  {
    var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      OnRequest = (_, request, token) =>
      {
        if (!Thread.CurrentThread.IsThreadPoolThread && request.Operation == "hold")
        {
          entered.TrySetResult();
          if (token.WaitHandle.WaitOne(TimeSpan.FromSeconds(5)))
            cancelled.TrySetResult();
        }
        return ValueTask.FromResult(new SocketResponse { Succeeded = true, Payload = request.Payload });
      }
    });
    await using var peer = await ConnectAsync(listener, LocalOptions("client"));
    using var cancel = new CancellationTokenSource();
    var held = Dedicated(() =>
    {
      for (var i = 0; i < 500; i++)
      {
        var reply = peer.Request("test", "hold", [1], Timeout.InfiniteTimeSpan, cancellationToken: cancel.Token);
        if (!reply.Succeeded)
          return reply.ErrorCode;
      }
      return null;
    });
    await entered.Task.WaitAsync(TimeSpan.FromSeconds(3));
    try
    {
      var other = await peer.RequestAsync("test", "echo", [2], TimeSpan.FromSeconds(2));
      Assert.That(other.Payload.ToArray(), Is.EqualTo(new byte[] { 2 }));
    }
    finally
    {
      cancel.Cancel();
    }
    Assert.That(await held, Is.EqualTo(SocketProtocolError.Cancelled));
    await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(3));
    Assert.That(await Dedicated(() => WarmLocalPeer(peer)), Is.True);
  }

  [Test]
  public async Task LocalRequests_CanCloseWhileServingARequest()
  {
    var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      OnRequest = (p, request, _) =>
      {
        if (!Thread.CurrentThread.IsThreadPoolThread)
        {
          p.DisposeAsync().AsTask().GetAwaiter().GetResult();
          closed.TrySetResult();
        }
        return ValueTask.FromResult(new SocketResponse { Succeeded = true, Payload = request.Payload });
      }
    });
    await using var peer = await ConnectAsync(listener, LocalOptions("client"));
    var result = await Dedicated(() =>
    {
      for (var i = 0; i < 500; i++)
      {
        var reply = peer.Request("test", "echo", [1], TimeSpan.FromSeconds(2));
        if (!reply.Succeeded)
          return reply.ErrorCode;
      }
      return null;
    });
    Assert.That(result, Is.EqualTo(SocketProtocolError.ConnectionClosed));
    await closed.Task.WaitAsync(TimeSpan.FromSeconds(3));
  }

  [Test]
  public async Task LocalRequests_SynchronousCallbackCanUseTheSameConnection()
  {
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      OnRequest = (p, request, _) =>
      {
        if (Thread.CurrentThread.IsThreadPoolThread)
          return ValueTask.FromResult(new SocketResponse { Succeeded = true, Payload = request.Payload });

        // Both dedicated threads now need the ordinary readers to process the callback and its reply.
        var callback = p.Request("test", "callback", [2], TimeSpan.FromSeconds(2));
        return ValueTask.FromResult(new SocketResponse { Succeeded = callback.Succeeded, Payload = callback.Payload });
      }
    });
    var connector = new SocketConnector(LocalOptions("client"));
    await using var peer = await connector.ConnectAsync(listener.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = (_, request, _) => ValueTask.FromResult(new SocketResponse { Succeeded = true, Payload = request.Payload })
    });
    var result = await Dedicated(() =>
    {
      for (var i = 0; i < 500; i++)
      {
        var reply = peer.Request("test", "echo", [1], TimeSpan.FromSeconds(3));
        if (!reply.Succeeded || reply.Payload.Span[0] == 2)
          return reply.Succeeded;
      }
      return false;
    });
    Assert.That(result, Is.True);
  }
}
