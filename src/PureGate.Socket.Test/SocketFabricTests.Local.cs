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
