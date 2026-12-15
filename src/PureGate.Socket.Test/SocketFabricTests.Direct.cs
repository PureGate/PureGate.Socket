using System.Net;
using System.Net.Sockets;
using PureGate.Socket.Framing;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;
using PureGate.Socket.Transport;

namespace PureGate.Socket.Test;

public sealed partial class SocketFabricTests
{
  [Test]
  public async Task LocalRequests_ReusedHeadersKeepRepliesIndependent()
  {
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      OnRequest = (_, request, _) => ValueTask.FromResult(request.Operation == "fail"
          ? SocketResponse.Failed("denied", "refused")
          : new SocketResponse { Succeeded = true, Payload = request.Payload })
    });
    await using var peer = await ConnectAsync(listener, LocalOptions("client"));
    var results = await Dedicated(() =>
    {
      var replies = new SocketRequestResult[128];
      for (var i = 0; i < replies.Length; i += 2)
      {
        replies[i] = peer.Request("test", "fail", [], TimeSpan.FromSeconds(2), $"key-{i}");
        replies[i + 1] = peer.Request("test", "echo", [(byte)i], Timeout.InfiniteTimeSpan);
      }
      return replies;
    });
    for (var i = 0; i < results.Length; i += 2)
    {
      Assert.That(results[i].ErrorCode, Is.EqualTo("denied"));
      Assert.That(results[i + 1].ErrorCode, Is.Null);
      Assert.That(results[i + 1].Payload.ToArray(), Is.EqualTo(new byte[] { (byte)i }));
    }
    Assert.That(peer.Diagnostics.PendingRequests, Is.Zero);
  }

  [Test]
  public async Task LocalRequests_DisconnectWakesOverlappingDirectAndAsyncCalls()
  {
    var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(LocalOptions("server"), new DelegateSocketPeerHandler
    {
      OnRequest = async (_, request, token) =>
      {
        if (request.Operation == "hold")
        {
          entered.TrySetResult();
          await Task.Delay(Timeout.Infinite, token);
        }
        return new SocketResponse { Succeeded = true, Payload = request.Payload };
      }
    });
    await using var peer = await ConnectAsync(listener, LocalOptions("client"));
    var first = Dedicated(() => peer.Request("test", "hold", [], Timeout.InfiniteTimeSpan));
    await entered.Task.WaitAsync(TimeSpan.FromSeconds(3));
    var second = Dedicated(() => peer.Request("test", "hold", [], Timeout.InfiniteTimeSpan));
    var third = peer.RequestAsync("test", "hold", [], Timeout.InfiniteTimeSpan).AsTask();
    await WaitUntilAsync(() => peer.Diagnostics.PendingRequests == 3, TimeSpan.FromSeconds(3));
    await peer.DisposeAsync();
    var replies = await Task.WhenAll(first, second, third).WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(replies.Select(r => r.ErrorCode), Is.All.EqualTo(SocketProtocolError.ConnectionClosed));
    Assert.That(peer.Diagnostics.PendingRequests, Is.Zero);
  }

  [Test]
  public async Task LocalRequests_LinuxBurstHandsOffPartialAndDelayedReads()
  {
    if (!OperatingSystem.IsLinux())
      return;

    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    using var listener = new System.Net.Sockets.Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
    listener.Listen(1);
    using var client = new TcpClient(AddressFamily.InterNetwork);
    await client.ConnectAsync((IPEndPoint)listener.LocalEndPoint, timeout.Token);
    using var accepted = await listener.AcceptAsync(timeout.Token);
    using var server = new NetworkStream(accepted);
    var reader = SocketPeer.CreateReader(client.GetStream(), LocalOptions("client").Normalize());
    using var stream = (LinuxLoopbackStream)reader.Input;
    using var bytes = new MemoryStream();
    var writer = new SocketFrameWriter(bytes, 1024);
    await writer.WriteAsync(new SocketFrame { Kind = SocketMessageKind.Ping, MessageId = 42 }, timeout.Token);
    var frame = bytes.ToArray();

    // Receive only the first two bytes of the length. The rest must use the
    // normal asynchronous read and must not consume another polling budget.
    await server.WriteAsync(frame.AsMemory(0, 2), timeout.Token);
    await WaitUntilAsync(() => client.Available == 2, TimeSpan.FromSeconds(3));
    stream.PollNextRead(0, 1);
    var partial = reader.ReadAsync(timeout.Token, socketReady: true);
    Assert.That(partial.IsCompleted, Is.False);
    Assert.That(stream.SpinExpired, Is.False);
    await server.WriteAsync(frame.AsMemory(2), timeout.Token);
    Assert.That((await partial).MessageId, Is.EqualTo(42));

    // Force both waits to expire with an empty socket. The pending read
    // still owns the next frame and must deliver it exactly once.
    stream.PollNextRead(0, 1);
    var delayed = reader.ReadAsync(timeout.Token, socketReady: true);
    Assert.That(delayed.IsCompleted, Is.False);
    Assert.That(stream.SpinExpired, Is.True);
    var sender = new SocketFrameWriter(server, 1024);
    await sender.WriteAsync(new SocketFrame { Kind = SocketMessageKind.Ping, MessageId = 43 }, timeout.Token);
    Assert.That((await delayed).MessageId, Is.EqualTo(43));

    using var cancel = new CancellationTokenSource();
    stream.PollNextRead(0, 1);
    var idle = reader.ReadAsync(cancel.Token, socketReady: true).AsTask();
    cancel.Cancel();
    await Assert.CatchAsync<OperationCanceledException>(async () => await idle.WaitAsync(timeout.Token));
  }

  [Test]
  public async Task LocalRequests_PartialWriteAndCancelledReadOnLinux()
  {
    if (!OperatingSystem.IsLinux())
      return;

    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    using var listener = new System.Net.Sockets.Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
    listener.Listen(1);
    using var client = new TcpClient(AddressFamily.InterNetwork) { SendBufferSize = 4096 };
    await client.ConnectAsync((IPEndPoint)listener.LocalEndPoint, timeout.Token);
    using var accepted = await listener.AcceptAsync(timeout.Token);
    using var server = new NetworkStream(accepted);
    using var stream = new LinuxLoopbackStream(client.GetStream());
    var payload = new byte[2 * 1024 * 1024];
    Random.Shared.NextBytes(payload);
    var received = new byte[payload.Length];

    // Start the reader only after the send buffer fills. The stream must
    // continue at the first unsent byte on the asynchronous path.
    var writing = stream.WriteAsync(payload, timeout.Token);
    Assert.That(writing.IsCompleted, Is.False);
    await server.ReadAtLeastAsync(received, received.Length, cancellationToken: timeout.Token);
    await writing;
    Assert.That(received.AsSpan().SequenceEqual(payload), Is.True);

    using var cancel = new CancellationTokenSource();
    var read = stream.ReadAsync(received, cancel.Token).AsTask();
    cancel.Cancel();
    await Assert.CatchAsync<OperationCanceledException>(async () => await read.WaitAsync(timeout.Token));
    await server.WriteAsync(payload.AsMemory(0, 1), timeout.Token);
    Assert.That(await stream.ReadAsync(received, timeout.Token), Is.EqualTo(1));
    Assert.That(received[0], Is.EqualTo(payload[0]));
  }
}
