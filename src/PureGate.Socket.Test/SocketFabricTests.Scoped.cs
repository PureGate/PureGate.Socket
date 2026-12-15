using PureGate.Socket.Protocol;
using PureGate.Socket.Security;
using PureGate.Socket.Transport;

namespace PureGate.Socket.Test;

public sealed partial class SocketFabricTests
{
  [Test]
  public async Task ScopedRequests_ReuseOnlyEligibleCallsAndReleaseOwnedReplies()
  {
    var timeout = TimeSpan.FromSeconds(5);
    SocketPeer server = null;
    var owners = new List<TestReply>();
    var scopes = new List<bool>();
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      ScopedRequests = [("test", "echo")],
      OnRequest = (connection, request, _) =>
      {
        server = connection;
        scopes.Add(request is SocketRequest.Scoped);
        var owner = new TestReply([.. request.Payload.Span, 77]);
        owners.Add(owner);
        return ValueTask.FromResult(request.SuccessOwned(owner, request.Payload.Length));
      }
    });
    await using var peer = await ConnectAsync(listener, LocalOptions("client"));
    async Task<byte[]> Send(string method, byte[] payload, string key = null)
    {
      var result = await peer.RequestAsync("test", method, payload, timeout, key);
      Assert.That(result.Succeeded, Is.True);
      await WaitUntilAsync(() => server.Diagnostics.ActiveRequests == 0, timeout);
      return result.Payload.ToArray();
    }
    Assert.That(await Send("echo", [1, 2, 3]), Is.EqualTo(new byte[] { 1, 2, 3 }));
    Assert.That(await Send("echo", []), Is.Empty);
    Assert.That(await Send("other", [4]), Is.EqualTo(new byte[] { 4 }));
    Assert.That(await Send("echo", [5], "key"), Is.EqualTo(new byte[] { 5 }));
    Assert.That(await Send("echo", [6], "key"), Is.EqualTo(new byte[] { 5 }));
    Assert.That(await Send("echo", new byte[5000]), Has.Length.EqualTo(5000));
    Assert.That(await Send("echo", [7]), Is.EqualTo(new byte[] { 7 }));
    Assert.That(scopes, Is.EqualTo(new[] { true, true, false, false, false, true }));
    Assert.That(owners.Select(o => o.Releases), Is.All.EqualTo(1));
  }

  [Test]
  public async Task ScopedRequests_ConcurrentCallsAndRemoteCancellationStayIndependent()
  {
    var timeout = TimeSpan.FromSeconds(5);
    var first = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", MaxConcurrentHandlers = 2 },
        new DelegateSocketPeerHandler
        {
          ScopedRequests = [("test", "echo")],
          OnRequest = async (server, request, token) =>
          {
            if (request.Payload.Span[0] == 1)
            {
              first.SetResult(server);
              await Task.Delay(Timeout.Infinite, token);
            }
            if (request.Payload.Span[0] == 2)
            {
              second.SetResult();
              await release.Task.WaitAsync(token);
            }
            token.ThrowIfCancellationRequested();
            return new SocketResponse { Succeeded = true, Payload = request.Payload };
          }
        });
    await using var peer = await ConnectAsync(listener);
    using var cancel = new CancellationTokenSource();
    var one = peer.RequestAsync("test", "echo", [1], Timeout.InfiniteTimeSpan, cancellationToken: cancel.Token).AsTask();
    var server = await first.Task.WaitAsync(timeout);
    var two = peer.RequestAsync("test", "echo", [2], timeout).AsTask();
    await second.Task.WaitAsync(timeout);
    Assert.That(server.Diagnostics.ActiveRequests, Is.EqualTo(2));
    cancel.Cancel();
    try { await one.WaitAsync(timeout); }
    catch (OperationCanceledException) { }
    await WaitUntilAsync(() => server.Diagnostics.ActiveRequests == 1, timeout);
    Assert.That(server.Diagnostics.ActiveRequests, Is.EqualTo(1));
    var three = await peer.RequestAsync("test", "echo", [3], timeout);
    release.SetResult();
    Assert.That(three.Payload.ToArray(), Is.EqualTo(new byte[] { 3 }));
    Assert.That((await two).Payload.ToArray(), Is.EqualTo(new byte[] { 2 }));
    await WaitUntilAsync(() => server.Diagnostics.ActiveRequests == 0, timeout);
    Assert.That(server.Diagnostics.ActiveRequests, Is.Zero);
  }

  [Test]
  public async Task ScopedRequests_LocalWorkerCountsAgainstTheLimitAndKeepsTheControlLaneFree()
  {
    var timeout = TimeSpan.FromSeconds(5);
    var started = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(new SocketFabricOptions
    {
      NodeId = "server",
      OptimizeLocalRequests = true,
      MaxConcurrentHandlers = 1,
      HandlerLanes = [new SocketHandlerLane("control", null, 1)]
    }, new DelegateSocketPeerHandler
    {
      ScopedRequests = [("test", "hold")],
      OnRequest = async (server, request, token) =>
      {
        if (request is SocketRequest.Scoped && !Thread.CurrentThread.IsThreadPoolThread)
        {
          started.TrySetResult(server);
          await release.Task.WaitAsync(token);
        }
        return new SocketResponse { Succeeded = true, Payload = request.Payload };
      }
    });
    await using var peer = await ConnectAsync(listener, LocalOptions("client"));
    var held = Dedicated(() =>
    {
      for (var i = 0; i < 500; ++i)
      {
        var reply = peer.Request("test", "hold", [1], timeout);
        if (started.Task.IsCompleted)
          return reply.Succeeded && reply.Payload.Span[0] == 1;
      }
      return false;
    });
    var server = await started.Task.WaitAsync(timeout);
    var queued = peer.RequestAsync("test", "echo", [2], timeout).AsTask();
    try
    {
      await WaitUntilAsync(() => server.Diagnostics.QueuedHandlers == 1, timeout);
      Assert.That(server.Diagnostics.ActiveHandlerWorkers, Is.EqualTo(1));
      var control = await peer.RequestAsync("control", "ping", [3], timeout);
      Assert.That(control.Payload.ToArray(), Is.EqualTo(new byte[] { 3 }));
      Assert.That(queued.IsCompleted, Is.False);
    }
    finally
    {
      release.TrySetResult();
    }
    Assert.That(await held, Is.True);
    Assert.That((await queued).Payload.ToArray(), Is.EqualTo(new byte[] { 2 }));
    await WaitUntilAsync(() => server.Diagnostics.IsIdle, timeout);
    Assert.That(server.Diagnostics.IsIdle, Is.True);
  }

  [Test]
  public async Task ScopedRequests_DeadlineDoesNotFollowTheNextCall()
  {
    var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    SocketPeer serving = null;
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      ScopedRequests = [("test", "delay")],
      OnRequest = async (server, request, token) =>
      {
        serving = server;
        if (request is not SocketRequest.Scoped)
          throw new InvalidOperationException("Expected a scoped request.");
        if (request.Payload.Span[0] == 1)
        {
          try { await Task.Delay(Timeout.Infinite, token); }
          finally { finished.SetResult(); }
        }
        if (request.Payload.Span[0] == 3)
          await Task.Delay(300, token);
        return SocketResponse.Success();
      }
    });
    await using var peer = await ConnectAsync(listener);
    var timeout = TimeSpan.FromMilliseconds(150);
    var result = await peer.RequestAsync("test", "delay", [1], timeout);
    Assert.That(result.ErrorCode, Is.EqualTo(SocketProtocolError.Timeout));
    await finished.Task.WaitAsync(TimeSpan.FromSeconds(5));
    await WaitUntilAsync(() => serving.Diagnostics.ActiveRequests == 0, TimeSpan.FromSeconds(5));
    Assert.That((await peer.RequestAsync("test", "delay", [2], timeout)).Succeeded, Is.True);
    await WaitUntilAsync(() => serving.Diagnostics.ActiveRequests == 0, TimeSpan.FromSeconds(5));
    Assert.That((await peer.RequestAsync("test", "delay", [3], Timeout.InfiniteTimeSpan)).Succeeded, Is.True);
  }

  [TestCase(true)]
  [TestCase(false)]
  public async Task ScopedRequests_FailedHandlerOrWriteReleasesOwnerOnce(bool close)
  {
    var owner = new TestReply([42]);
    var serving = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      ScopedRequests = [("test", "fail")],
      OnRequest = async (server, request, _) =>
      {
        serving.SetResult(server);
        var reply = request.SuccessOwned(owner, 1);
        if (!close)
          throw new InvalidOperationException();
        await server.DisposeAsync();
        return reply;
      }
    });
    await using var peer = await ConnectAsync(listener);
    var result = await peer.RequestAsync("test", "fail", [1], TimeSpan.FromSeconds(5));
    Assert.That(result.Succeeded, Is.False);
    var server = await serving.Task.WaitAsync(TimeSpan.FromSeconds(5));
    await WaitUntilAsync(() => server.Diagnostics.ActiveRequests == 0, TimeSpan.FromSeconds(5));
    Assert.That(owner.Releases, Is.EqualTo(1));
  }

  sealed class PauseBeforeDispatch : Observability.ISocketObserver
  {
    public readonly TaskCompletionSource<SocketPeer> Reading = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public readonly TaskCompletionSource Resume = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public void FrameReceived(SocketPeer peer, SocketMessageKind kind, int payloadBytes)
    {
      if (kind == SocketMessageKind.Request)
      {
        Reading.TrySetResult(peer);
        Resume.Task.Wait(TimeSpan.FromSeconds(5));
      }
    }
  }

  [TestCase(true)]
  [TestCase(false)]
  public async Task ScopedRequests_CloseBetweenDecodeAndDispatchReleasesTheLastFrame(bool scoped)
  {
    var pause = new PauseBeforeDispatch();
    var timeout = TimeSpan.FromSeconds(5);
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", Observer = pause },
        new DelegateSocketPeerHandler { ScopedRequests = scoped ? [("test", "echo")] : [] });
    await using var peer = await ConnectAsync(listener);
    var call = peer.RequestAsync("test", "echo", [1], timeout).AsTask();
    var server = await pause.Reading.Task.WaitAsync(timeout);
    try
    {
      await server.CloseGracefullyAsync().AsTask().WaitAsync(timeout);
    }
    finally
    {
      pause.Resume.TrySetResult();
    }

    await server.DisposeAsync().AsTask().WaitAsync(timeout);
    Assert.That((await call.WaitAsync(timeout)).Succeeded, Is.False);
    Assert.That(server.Diagnostics.IsIdle, Is.True, server.Diagnostics.ToString());
  }

  [Test]
  public async Task ScopedRequests_DisconnectCancelsTheOutstandingHandler()
  {
    var timeout = TimeSpan.FromSeconds(5);
    var entered = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      ScopedRequests = [("test", "hold")],
      OnRequest = async (server, _, token) =>
      {
        entered.SetResult(server);
        try { await Task.Delay(Timeout.Infinite, token); }
        finally { cancelled.SetResult(); }
        return SocketResponse.Success();
      }
    });
    await using var peer = await ConnectAsync(listener);
    var call = peer.RequestAsync("test", "hold", [4], Timeout.InfiniteTimeSpan).AsTask();
    var serving = await entered.Task.WaitAsync(timeout);
    await peer.DisposeAsync();
    await cancelled.Task.WaitAsync(timeout);
    await serving.WaitForHandlersAsync().WaitAsync(timeout);
    Assert.That(serving.Diagnostics.ActiveRequests, Is.Zero);
    Assert.That((await call.WaitAsync(timeout)).Succeeded, Is.False);
  }

  sealed class RetainingAuthorizer : ISocketAuthorizer
  {
    public readonly List<SocketRequest> Requests = new();

    public ValueTask<SocketAuthorizationResult> AuthorizeRequestAsync(SocketPeer peer, SocketRequest request, CancellationToken token)
    {
      Requests.Add(request);
      return ValueTask.FromResult(SocketAuthorizationResult.Denied("denied"));
    }

    public ValueTask<SocketAuthorizationResult> AuthorizeStreamAsync(SocketPeer peer, SocketStreamRequest request, CancellationToken token)
        => throw new NotSupportedException();

    public ValueTask<SocketAuthorizationResult> AuthorizeEventAsync(SocketPeer peer, SocketEvent message, CancellationToken token)
        => throw new NotSupportedException();
  }

  [Test]
  public async Task ScopedRequests_CustomAuthorizationKeepsOriginalRequestLifetime()
  {
    var auth = new RetainingAuthorizer();
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", Authorizer = auth },
        new DelegateSocketPeerHandler { ScopedRequests = [("test", "echo")] });
    await using var peer = await ConnectAsync(listener);
    for (byte i = 1; i <= 2; ++i)
    {
      var result = await peer.RequestAsync("test", "echo", [i], TimeSpan.FromSeconds(5));
      Assert.That(result.ErrorCode, Is.EqualTo(SocketProtocolError.Unauthorized));
    }
    Assert.That(auth.Requests[0].Payload.ToArray(), Is.EqualTo(new byte[] { 1 }));
    Assert.That(auth.Requests[1].Payload.ToArray(), Is.EqualTo(new byte[] { 2 }));
  }
}
