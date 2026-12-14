using System.Diagnostics.Metrics;
using PureGate.Socket.Fabric;
using PureGate.Socket.Protocol;
using PureGate.Socket.Transport;

namespace PureGate.Socket.Test;

public sealed partial class SocketFabricTests
{
  // NUnit normally runs continuations on the pool. Use a dedicated caller to cover direct signaling.
  static Task<T> Dedicated<T>(Func<T> work) =>
      Task.Factory.StartNew(work, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)
          .WaitAsync(TimeSpan.FromSeconds(10));

  [Test]
  public async Task Request_TypedAndRawRepliesShareThePeerWithAsyncRequests()
  {
    await using var listener = await StartListenerAsync(new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnRequest = (_, request, _) => ValueTask.FromResult(request.Operation == "fail"
              ? SocketResponse.Failed("denied", "refused")
              : new SocketResponse { Succeeded = true, Payload = request.Payload })
        });
    await using var peer = await ConnectAsync(listener);

    var calls = Enumerable.Range(0, 4).Select(index => Dedicated(() =>
    {
      for (var i = 0; i < 50; i++)
      {
        var input = new EchoRequest($"{index}/{i}");
        var reply = peer.Request<EchoRequest, EchoRequest>("test", "echo", input);
        if (reply != input)
          return false;
      }
      return true;
    })).ToArray();

    for (var i = 0; i < 50; i++)
    {
      var input = new EchoRequest($"async/{i}");
      Assert.That(await peer.RequestAsync<EchoRequest, EchoRequest>("test", "echo", input), Is.EqualTo(input));
    }
    Assert.That(await Task.WhenAll(calls), Has.All.True);

    var raw = await Dedicated(() => peer.Request("test", "echo", [1, 2, 3], TimeSpan.FromSeconds(2)));
    Assert.That(raw.Payload.ToArray(), Is.EqualTo(new byte[] { 1, 2, 3 }));
    var typed = await Dedicated(() => peer.Request("test", "echo", new EchoRequest("kept")));
    Assert.That(typed.ReadPayload<EchoRequest>(peer.Codec).Value, Is.EqualTo("kept"));
    var failure = await Task.Run(() => peer.Request("test", "fail", new EchoRequest("pool")));
    Assert.That(failure.ErrorCode, Is.EqualTo("denied"));
    await Assert.ThrowsAsync<SocketProtocolException>(async () =>
        await Dedicated(() => peer.Request<EchoRequest, EchoRequest>("test", "fail", new EchoRequest("failed"))));
  }

  [Test]
  public async Task Request_CancelAndLateReplyCannotCompleteTheNextCall()
  {
    var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnRequest = async (_, request, token) =>
          {
            if (request.Operation == "first")
            {
              using var registration = token.Register(() => cancelled.TrySetResult());
              started.SetResult();
              await release.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            return new SocketResponse { Succeeded = true, Payload = request.Payload };
          }
        });
    await using var peer = await ConnectAsync(listener);
    using var cancel = new CancellationTokenSource();
    var first = Dedicated(() => peer.Request("test", "first", [1], Timeout.InfiniteTimeSpan, cancellationToken: cancel.Token));
    await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
    var other = await peer.RequestAsync("test", "other", [2], TimeSpan.FromSeconds(2));
    Assert.That(other.Succeeded, Is.True);
    cancel.Cancel();
    Assert.That((await first).ErrorCode, Is.EqualTo(SocketProtocolError.Cancelled));
    await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
    release.SetResult();
    for (byte i = 3; i < 20; i++)
    {
      var reply = await Dedicated(() => peer.Request("test", "next", [i], TimeSpan.FromSeconds(2)));
      Assert.That(reply.Payload.ToArray(), Is.EqualTo(new byte[] { i }));
    }
    Assert.That(peer.Diagnostics.PendingRequests, Is.Zero);
  }

  [Test]
  public async Task Request_TimeoutAndDisconnectWakeTheCaller()
  {
    var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnRequest = async (_, request, token) =>
          {
            if (request.Operation == "disconnect")
              started.TrySetResult();
            await Task.Delay(Timeout.Infinite, token);
            return SocketResponse.Success();
          }
        });
    await using var peer = await ConnectAsync(listener);
    var timedOut = await Dedicated(() => peer.Request("test", "timeout", [], TimeSpan.FromMilliseconds(150)));
    Assert.That(timedOut.ErrorCode, Is.EqualTo(SocketProtocolError.Timeout));
    var waiting = Dedicated(() => peer.Request("test", "disconnect", [], Timeout.InfiniteTimeSpan));
    await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
    await peer.DisposeAsync();
    Assert.That((await waiting).ErrorCode, Is.EqualTo(SocketProtocolError.ConnectionClosed));
  }

  [Test]
  public async Task Request_WaitingForCreditResumesWithoutBlockingTheReadLoop()
  {
    var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", MaxConcurrentHandlers = 1, MaxQueuedHandlers = 1 },
        new DelegateSocketPeerHandler
        {
          OnRequest = async (_, request, token) =>
          {
            if (request.Operation == "hold")
            {
              started.SetResult();
              await hold.Task.WaitAsync(token);
            }
            return SocketResponse.Success();
          }
        });
    await using var peer = await ConnectAsync(listener);
    var running = peer.RequestAsync("test", "hold", [], TimeSpan.FromSeconds(5)).AsTask();
    await started.Task.WaitAsync(TimeSpan.FromSeconds(3));
    var queued = peer.RequestAsync("test", "queued", [], TimeSpan.FromSeconds(5)).AsTask();
    var waiting = Dedicated(() => peer.Request("test", "waiting", [], TimeSpan.FromSeconds(5)));
    await WaitUntilAsync(() => peer.Diagnostics.PendingRequests == 3, TimeSpan.FromSeconds(3));
    hold.SetResult();
    var replies = await Task.WhenAll(running, queued, waiting);
    Assert.That(replies.Select(r => r.Succeeded), Has.All.True);
  }

  [Test]
  public async Task Request_DoesNotPostToTheBlockedCallersContext()
  {
    await using var listener = await StartListenerAsync(new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnRequest = (_, _, _) => ValueTask.FromResult(SocketResponse.Success())
        });
    await using var peer = await ConnectAsync(listener);
    var reply = await Dedicated(() =>
    {
      var previous = SynchronizationContext.Current;
      SynchronizationContext.SetSynchronizationContext(new BlockedContext());
      try
      {
        return peer.Request("test", "context", new EchoRequest("hello"));
      }
      finally
      {
        SynchronizationContext.SetSynchronizationContext(previous);
      }
    });
    Assert.That(reply.Succeeded, Is.True);
  }

  sealed class BlockedContext : SynchronizationContext
  {
    public override void Post(SendOrPostCallback d, object state) { }
  }

  [Test]
  public async Task Request_WithMetricsEnabledRecordsOneCompletion()
  {
    int recorded = 0;
    using var meter = new MeterListener();
    meter.InstrumentPublished = (instrument, listener) =>
    {
      if (instrument.Name == "puregate.socket.client.request.duration")
        listener.EnableMeasurementEvents(instrument);
    };
    meter.SetMeasurementEventCallback<double>((_, _, tags, _) =>
    {
      foreach (var tag in tags)
        if (tag.Key == "rpc.method" && Equals(tag.Value, "direct-metrics"))
          Interlocked.Increment(ref recorded);
    });
    meter.Start();
    await using var listener = await StartListenerAsync(new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnRequest = (_, _, _) => ValueTask.FromResult(SocketResponse.Success())
        });
    await using var peer = await ConnectAsync(listener);
    var result = await Dedicated(() => peer.Request("test", "direct-metrics", [], TimeSpan.FromSeconds(5)));
    Assert.That(result.Succeeded, Is.True);
    Assert.That(recorded, Is.EqualTo(1));
  }
}
