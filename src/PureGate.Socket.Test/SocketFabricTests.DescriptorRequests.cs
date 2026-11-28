using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;
using PureGate.Socket.Fabric;
using PureGate.Socket.Framing;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;
using PureGate.Socket.Serialization;
using PureGate.Socket.Transport;
using NetSocket = System.Net.Sockets.Socket;

namespace PureGate.Socket.Test;

public sealed partial class SocketFabricTests
{
  static readonly SocketFabricOptions DescriptorOptions = new() { EnableUnixFileDescriptors = true };

  [Test]
  public async Task DescriptorRequest_HandsOverALiveConnectionAndRepliesWithAFile()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var file = Path.Combine(path.DirectoryPath, "reply");
    await File.WriteAllBytesAsync(file, [41]);
    var handedOver = new TaskCompletionSource<NetSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    var upstream = new TcpListener(IPAddress.Loopback, 0);
    upstream.Start();
    try
    {
      using var outside = new TcpClient();
      await outside.ConnectAsync((IPEndPoint)upstream.LocalEndpoint, timeout.Token);
      using var original = await upstream.AcceptSocketAsync(timeout.Token);

      await using var listener = new SocketListener(DescriptorOptions);
      await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
      {
        OnRequest = (peer, request, _) =>
        {
          Assert.That(request.AcceptsFileDescriptors, Is.True);
          Assert.That(request.ReadPayload<string>(peer.Codec), Is.EqualTo("hand over"));
          Assert.That(request.FileDescriptorCount, Is.EqualTo(1));
          var descriptor = request.TakeFileDescriptors().Single();
          Assert.That(request.FileDescriptorCount, Is.Zero);
          handedOver.TrySetResult(LinuxUnixSocket.AdoptSocket(descriptor));
          Assert.That(descriptor.IsClosed, Is.True);
          using var replyFile = File.OpenHandle(file);
          return ValueTask.FromResult(SocketResponse.SuccessWithFileDescriptors(peer.Codec, "taken", [replyFile]));
        }
      });
      await using var client = new SocketClient(path.EndPoint, null, DescriptorOptions);
      using var reply = await client.RequestWithFileDescriptorsAsync("test", "take", "hand over",
          [original.SafeHandle], timeout.Token);
      Assert.That(reply.Result.Succeeded, Is.True, reply.Result.ErrorMessage);
      Assert.That(reply.Result.ReadPayload<string>(JsonSocketMessageCodec.Shared), Is.EqualTo("taken"));
      Assert.That(reply.FileDescriptorCount, Is.EqualTo(1));
      using (var returned = reply.TakeFileDescriptors().Single())
        Assert.That(ReadByte(returned), Is.EqualTo(41));
      Assert.That(reply.FileDescriptorCount, Is.Zero);

      // The connection now belongs to the server: it still works after the client closes its copy.
      using var transferred = await handedOver.Task.WaitAsync(timeout.Token);
      original.Dispose();
      Assert.That(await transferred.SendAsync(new byte[] { 42 }, SocketFlags.None, timeout.Token), Is.EqualTo(1));
      var received = new byte[1];
      Assert.That(await outside.GetStream().ReadAsync(received, timeout.Token), Is.EqualTo(1));
      Assert.That(received[0], Is.EqualTo(42));
    }
    finally
    {
      upstream.Stop();
    }
  }

  [TestCase(true, false)]
  [TestCase(false, true)]
  public async Task DescriptorRequest_OneSidedOfferFallsBackToOrdinaryRpc(bool offerClient, bool offerServer)
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    await using var listener = new SocketListener(new SocketFabricOptions { EnableUnixFileDescriptors = offerServer });
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) =>
      {
        Assert.That(peer.SupportsUnixFileDescriptors, Is.False);
        Assert.That(request.AcceptsFileDescriptors, Is.False);
        return ValueTask.FromResult(SocketResponse.Success(peer.Codec, "ok"));
      }
    });
    await using var peer = await new SocketConnector(new SocketFabricOptions { EnableUnixFileDescriptors = offerClient })
        .ConnectAsync(path.EndPoint, null);
    Assert.That(peer.SupportsUnixFileDescriptors, Is.False);
    await Assert.ThrowsAsync<NotSupportedException>(async () =>
        await peer.RequestWithFileDescriptorsAsync("test", "echo", "unsupported", []));
    Assert.That(await peer.RequestAsync<string, string>("test", "echo", "ordinary"), Is.EqualTo("ok"));
  }

  [Test]
  public async Task DescriptorRequest_ManyAtOnceInterleavedWithOrdinaryTrafficKeepTheirOwnDescriptors()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
    var options = new SocketFabricOptions
    {
      EnableUnixFileDescriptors = true,
      PayloadCompression = SocketPayloadCompression.Brotli,
      MaxHeldUnixFileDescriptors = 4096
    };
    var files = CreateIndexedFiles(path, 8);
    await using var listener = new SocketListener(options);
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) =>
      {
        if (!request.AcceptsFileDescriptors)
          return ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<int>(peer.Codec)));

        // Checks what came, then sends the same descriptors back in reverse order. Entries of -1 are padding
        // that makes some requests and replies large enough to be compressed.
        var payload = request.ReadPayload<int[]>(peer.Codec);
        var expected = payload.Where(file => file >= 0).ToArray();
        var handles = request.TakeFileDescriptors();
        try
        {
          Assert.That(handles.Select(ReadByte), Is.EqualTo(expected));
          return ValueTask.FromResult(SocketResponse.SuccessWithFileDescriptors(
              peer.Codec,
              Enumerable.Reverse(expected).Concat(payload.Where(file => file < 0)).ToArray(),
              Enumerable.Reverse(handles).ToArray<SafeHandle>()));
        }
        finally
        {
          foreach (var handle in handles)
            handle.Dispose();
        }
      }
    });
    await using var peer = await new SocketConnector(options).ConnectAsync(path.EndPoint, null, timeout.Token);
    Assert.That(peer.SupportsUnixFileDescriptors, Is.True);

    var ordinaryPadding = new string('x', 40_000);
    await Task.WhenAll(Enumerable.Range(0, 256).Select(async index =>
    {
      var ordinary = peer.RequestAsync<int, int>("test", "echo", index, timeout.Token);
      var event_ = peer.SendEventAsync("test", "noise", ordinaryPadding, timeout.Token);
      var chosen = Enumerable.Range(0, index % 4 + 1).Select(i => (index + i) % files.Length).ToArray();
      var padding = Enumerable.Repeat(-1, index % 8 == 0 ? 8_000 : 0);
      var sources = chosen.Select(i => File.OpenHandle(files[i])).ToArray();
      ValueTask<SocketDescriptorReply> call;
      try
      {
        call = peer.RequestWithFileDescriptorsAsync("test", "echo", chosen.Concat(padding).ToArray(), sources, timeout.Token);
      }
      finally
      {
        // Borrowed, not copied: the call holds the descriptors open until they are sent.
        foreach (var source in sources)
          source.Dispose();
      }

      using var reply = await call;
      Assert.That(reply.Result.Succeeded, Is.True, reply.Result.ErrorMessage);
      var returned = reply.TakeFileDescriptors();
      try
      {
        Assert.That(reply.Result.ReadPayload<int[]>(peer.Codec).Where(file => file >= 0), Is.EqualTo(Enumerable.Reverse(chosen)));
        Assert.That(returned.Select(ReadByte), Is.EqualTo(Enumerable.Reverse(chosen)));
      }
      finally
      {
        foreach (var handle in returned)
          handle.Dispose();
      }
      Assert.That(await ordinary, Is.EqualTo(index));
      await event_;
    }));

    foreach (var file in files)
      await WaitUntilAsync(() => OpenFileCount(file) == 0, TimeSpan.FromSeconds(5));
    Assert.That(files.Select(OpenFileCount), Is.All.Zero);
  }

  [Test]
  public async Task DescriptorRequest_ServerSendsDescriptorRequestsToItsClient()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var files = CreateIndexedFiles(path, 2);
    var connected = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = new SocketListener(DescriptorOptions);
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnConnect = (peer, _) =>
      {
        connected.TrySetResult(peer);
        return ValueTask.CompletedTask;
      }
    });
    await using var client = await new SocketConnector(DescriptorOptions).ConnectAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) =>
      {
        using var received = request.TakeFileDescriptors().Single();
        using var answer = File.OpenHandle(files[1]);
        return ValueTask.FromResult(SocketResponse.SuccessWithFileDescriptors(
            peer.Codec.Serialize(ReadByte(received)), [answer]));
      }
    });

    var server = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
    using var source = File.OpenHandle(files[0]);
    using var reply = await server.RequestWithFileDescriptorsAsync("client", "swap", "", [source]);
    Assert.That(reply.Result.ReadPayload<int>(server.Codec), Is.Zero);
    using var returned = reply.TakeFileDescriptors().Single();
    Assert.That(ReadByte(returned), Is.EqualTo(1));
  }

  [Test]
  public async Task DescriptorRequest_ClosesRefusedAndUnclaimedDescriptors()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var file = Path.Combine(path.DirectoryPath, "descriptors");
    await File.WriteAllBytesAsync(file, [42]);
    using var source = File.OpenHandle(file);
    await using var listener = new SocketListener(new SocketFabricOptions
    {
      EnableUnixFileDescriptors = true,
      Authorizer = new DelegateSocketAuthorizer
      {
        OnRequest = (_, request, _) => ValueTask.FromResult(request.Operation == "deny"
            ? Security.SocketAuthorizationResult.Denied("restricted")
            : Security.SocketAuthorizationResult.Allowed)
      }
    });
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = (_, _, _) =>
      {
        using var handle = File.OpenHandle(file);
        return ValueTask.FromResult(SocketResponse.SuccessWithFileDescriptors(default, [handle]));
      }
    });
    await using var peer = await new SocketConnector(DescriptorOptions).ConnectAsync(path.EndPoint, null);

    // Refused before the handler: the request's descriptors are closed.
    using (var denied = await peer.RequestWithFileDescriptorsAsync("test", "deny", "denied", [source]))
      Assert.That(denied.Result.ErrorCode, Is.EqualTo(SocketProtocolError.Unauthorized));
    await WaitUntilAsync(() => OpenFileCount(file) == 1, TimeSpan.FromSeconds(5));
    Assert.That(OpenFileCount(file), Is.EqualTo(1));

    // A request that does not accept descriptors gets an error, and the reply's descriptors are given back.
    var ordinary = await peer.RequestAsync("test", "plain", "ordinary");
    Assert.That(ordinary.ErrorCode, Is.EqualTo(SocketProtocolError.UnsupportedOperation));
    await WaitUntilAsync(() => OpenFileCount(file) == 1, TimeSpan.FromSeconds(5));
    Assert.That(OpenFileCount(file), Is.EqualTo(1));

    // Taken by nobody: disposing the reply closes them.
    using (var accepted = await peer.RequestWithFileDescriptorsAsync("test", "reply", "allowed", []))
      Assert.That(accepted.FileDescriptorCount, Is.EqualTo(1));
    await WaitUntilAsync(() => OpenFileCount(file) == 1, TimeSpan.FromSeconds(5));
    Assert.That(OpenFileCount(file), Is.EqualTo(1));
  }

  [Test]
  public async Task DescriptorRequest_TooLargeForOneFrameFailsWithoutBreakingTheConnection()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var file = Path.Combine(path.DirectoryPath, "large");
    await File.WriteAllBytesAsync(file, [42]);
    var options = new SocketFabricOptions { EnableUnixFileDescriptors = true, MaxFrameSizeBytes = 1024 };
    await using var listener = new SocketListener(options);
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) =>
      {
        using var handle = File.OpenHandle(file);
        var size = request.ReadPayload<int>(peer.Codec);
        return ValueTask.FromResult(SocketResponse.SuccessWithFileDescriptors(peer.Codec, new string('b', size), [handle]));
      }
    });
    await using var peer = await new SocketConnector(options).ConnectAsync(path.EndPoint, null);
    using var source = File.OpenHandle(file);

    using (var request = await peer.RequestWithFileDescriptorsAsync("test", "echo", new string('a', 2048), [source]))
      Assert.That(request.Result.ErrorCode, Is.EqualTo(SocketProtocolError.PayloadTooLarge));
    using (var reply = await peer.RequestWithFileDescriptorsAsync("test", "large", 2048, []))
      Assert.That(reply.Result.ErrorCode, Is.EqualTo(SocketProtocolError.PayloadTooLarge));
    using (var fits = await peer.RequestWithFileDescriptorsAsync("test", "small", 16, [source]))
    {
      Assert.That(fits.Result.ReadPayload<string>(peer.Codec), Is.EqualTo(new string('b', 16)));
      Assert.That(fits.FileDescriptorCount, Is.EqualTo(1));
    }
    await WaitUntilAsync(() => OpenFileCount(file) == 1, TimeSpan.FromSeconds(5));
    Assert.That(OpenFileCount(file), Is.EqualTo(1));
  }

  [Test]
  public async Task DescriptorRequest_CancellationClosesTheUnclaimedRequestDescriptors()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var file = Path.Combine(path.DirectoryPath, "cancelled");
    await File.WriteAllBytesAsync(file, [42]);
    var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = new SocketListener(DescriptorOptions);
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = async (_, request, cancellationToken) =>
      {
        Assert.That(request.FileDescriptorCount, Is.EqualTo(1));
        entered.TrySetResult();
        await Task.Delay(TimeSpan.FromSeconds(30), cancellationToken);
        return SocketResponse.Success();
      }
    });
    await using var peer = await new SocketConnector(DescriptorOptions).ConnectAsync(path.EndPoint, null);
    using var cancelled = new CancellationTokenSource();
    ValueTask<SocketDescriptorReply> call;
    using (var source = File.OpenHandle(file))
      call = peer.RequestWithFileDescriptorsAsync("test", "cancel", "cancel", [source], cancelled.Token);
    await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
    cancelled.Cancel();
    using var reply = await call;
    Assert.That(reply.Result.ErrorCode, Is.EqualTo(SocketProtocolError.Cancelled));
    await WaitUntilAsync(() => OpenFileCount(file) == 0, TimeSpan.FromSeconds(5));
    Assert.That(OpenFileCount(file), Is.Zero);
  }

  [Test]
  public async Task DescriptorRequest_ReceiveBudgetRecoversWhenRepliesAreDisposed()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var file = Path.Combine(path.DirectoryPath, "budget");
    await File.WriteAllBytesAsync(file, [42]);
    using var source = File.OpenHandle(file);
    var handles = Enumerable.Repeat<SafeHandle>(source, 15).ToArray();
    await using var listener = new SocketListener(DescriptorOptions);
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = (_, _, _) => ValueTask.FromResult(SocketResponse.SuccessWithFileDescriptors(default, handles))
    });
    // The default budget, 128, holds eight full replies.
    await using var peer = await new SocketConnector(DescriptorOptions).ConnectAsync(path.EndPoint, null);
    var replies = new List<SocketDescriptorReply>();
    try
    {
      for (var index = 0; index < 8; index++)
      {
        var reply = await peer.RequestWithFileDescriptorsAsync("test", "many", "", []);
        replies.Add(reply);
        Assert.That(reply.FileDescriptorCount, Is.EqualTo(15));
      }

      using (var refused = await peer.RequestWithFileDescriptorsAsync("test", "many", "", []))
      {
        Assert.That(refused.Result.ErrorCode, Is.EqualTo(SocketProtocolError.Overloaded));
        Assert.That(refused.FileDescriptorCount, Is.Zero);
      }

      replies[0].Dispose();
      using var recovered = await peer.RequestWithFileDescriptorsAsync("test", "many", [], [], TimeSpan.FromSeconds(5));
      Assert.That(recovered.FileDescriptorCount, Is.EqualTo(15));
    }
    finally
    {
      foreach (var reply in replies)
        reply.Dispose();
    }
    await WaitUntilAsync(() => OpenFileCount(file) == 1, TimeSpan.FromSeconds(5));
    Assert.That(OpenFileCount(file), Is.EqualTo(1));
  }

  [Test]
  public async Task DescriptorReply_DescriptorsGoWithOneReplyOnly()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var file = Path.Combine(path.DirectoryPath, "once");
    await File.WriteAllBytesAsync(file, [42]);
    SocketResponse cached;
    using (var handle = File.OpenHandle(file))
      cached = SocketResponse.SuccessWithFileDescriptors(default, [handle]);
    await using var listener = new SocketListener(DescriptorOptions);
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnRequest = (_, _, _) => ValueTask.FromResult(cached)
    });
    await using var peer = await new SocketConnector(DescriptorOptions).ConnectAsync(path.EndPoint, null);

    using (var first = await peer.RequestWithFileDescriptorsAsync("test", "cached", "", []))
      Assert.That(first.FileDescriptorCount, Is.EqualTo(1));
    using (var second = await peer.RequestWithFileDescriptorsAsync("test", "cached", "", []))
      Assert.That(second.Result.ErrorCode, Is.EqualTo(SocketProtocolError.HandlerFailed));
    await WaitUntilAsync(() => OpenFileCount(file) == 0, TimeSpan.FromSeconds(5));
    Assert.That(OpenFileCount(file), Is.Zero);
  }

  [Test]
  public async Task DescriptorOptions_RejectTcp()
  {
    await using var listener = new SocketListener(DescriptorOptions);
    await Assert.ThrowsAsync<PlatformNotSupportedException>(async () =>
        await listener.StartAsync(new IPEndPoint(IPAddress.Loopback, 0), new DelegateSocketPeerHandler()));
    await Assert.ThrowsAsync<PlatformNotSupportedException>(async () =>
        await new SocketConnector(DescriptorOptions).ConnectAsync(new IPEndPoint(IPAddress.Loopback, 1), null));
  }

  [Test]
  public async Task DescriptorOptions_RequireAPlainUnixSocket()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var filtered = new SocketFabricOptions
    {
      EnableUnixFileDescriptors = true,
      StreamFilter = new SlowReadStreamFilter(TimeSpan.Zero)
    };
    await using var listener = new SocketListener(filtered);
    await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler()));

    var notASocket = Path.Combine(path.DirectoryPath, "file");
    await File.WriteAllBytesAsync(notASocket, [42]);
    using var handle = File.OpenHandle(notASocket);
    Assert.That(() => LinuxUnixSocket.AdoptSocket(handle), Throws.ArgumentException);
    Assert.That(ReadByte(handle), Is.EqualTo(42));
  }

  [Test]
  public async Task DescriptorStream_KeepsDescriptorsWithTheirFramesThroughAFullSendBuffer()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
    var files = CreateIndexedFiles(path, 5);
    var (senderSocket, receiverSocket) = await ConnectedUnixPairAsync(path);
    senderSocket.SendBufferSize = 4096;
    receiverSocket.ReceiveBufferSize = 4096;
    using var sender = new UnixDescriptorStream(senderSocket, 1024);
    using var receiver = new UnixDescriptorStream(receiverSocket, 1024);
    sender.FinishHandshake(negotiated: true);
    receiver.FinishHandshake(negotiated: true);

    // Encodes frames as the connection's writer does: each frame's descriptors queued at its offset.
    // Plain frames first fill the send buffer, so the descriptor frames meet a socket that cannot take them.
    var output = new ArrayBufferWriter<byte>();
    var writer = new SocketFrameWriter(Stream.Null, 1 << 20, output: output);
    var expected = new List<int[]>();
    for (var index = 0; index < 400; index++)
    {
      var carries = index >= 100 && index % 3 == 0;
      var chosen = carries
          ? Enumerable.Range(0, index % 5 + 1).Select(i => (index + i) % files.Length).ToArray()
          : Array.Empty<int>();
      var frame = carries
          ? new DescriptorFrame { Kind = SocketMessageKind.Request, Value = SocketWire.DescriptorRequest }
          : new SocketFrame { Kind = SocketMessageKind.Event };
      frame.MessageId = index + 1;
      frame.Payload = new byte[carries ? 7 : 8 * 1024];
      if (frame is DescriptorFrame descriptorFrame)
      {
        var sources = chosen.Select(i => File.OpenHandle(files[i])).ToArray();
        descriptorFrame.SendDescriptors = UnixDescriptorAttachment.Borrow(sources, "descriptors");
        foreach (var source in sources)
          source.Dispose();
      }
      expected.Add(chosen);
      var offset = writer.BytesWritten;
      Assert.That(writer.Encode(frame, default), Is.Null);
      if (frame is DescriptorFrame sent)
        sender.QueueSend(offset, sent.TakeSendDescriptors());
    }

    var writing = sender.WriteAsync(output.WrittenMemory, timeout.Token).AsTask();
    await Task.Delay(100);
    Assert.That(writing.IsCompleted, Is.False);

    var reader = new SocketFrameReader(receiver, 1 << 20);
    foreach (var chosen in expected)
    {
      var frame = await reader.ReadAsync(timeout.Token);
      var descriptors = (frame as DescriptorFrame)?.ReceivedDescriptors?.Take() ?? [];
      try
      {
        Assert.That(descriptors.Select(ReadByte), Is.EqualTo(chosen));
      }
      finally
      {
        foreach (var descriptor in descriptors)
          descriptor.Dispose();
      }
    }
    await writing;
    Assert.That(files.Select(OpenFileCount), Is.All.Zero);
  }

  [Test]
  public async Task WaitWritable_CompletesOnceTheSocketDrainsAndHonorsCancellation()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var (senderSocket, receiverSocket) = await ConnectedUnixPairAsync(path);
    using var sender = senderSocket;
    using var receiver = receiverSocket;
    sender.SendBufferSize = 4096;
    var chunk = new byte[4096];
    while (LinuxUnixSocket.TrySend(sender, chunk, [], out _))
    {
    }

    using (var cancelled = new CancellationTokenSource())
    {
      var waiting = LinuxUnixSocket.WaitWritableAsync(sender.SafeHandle, cancelled.Token).AsTask();
      cancelled.Cancel();
      await Assert.ThrowsAsync<TaskCanceledException>(async () => await waiting);
    }

    var wait = LinuxUnixSocket.WaitWritableAsync(sender.SafeHandle, CancellationToken.None).AsTask();
    await Task.Delay(100);
    Assert.That(wait.IsCompleted, Is.False);
    var drain = new byte[1 << 20];
    while (receiver.Available > 0)
      receiver.Receive(drain);
    await wait.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(LinuxUnixSocket.TrySend(sender, chunk, [], out _), Is.True);
  }

  [TestCase("count")]
  [TestCase("unannounced")]
  [TestCase("kind")]
  [TestCase("missing")]
  public async Task DescriptorReader_RejectsDescriptorsThatBreakTheProtocolAndClosesThem(string violation)
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var file = Path.Combine(path.DirectoryPath, "malformed");
    await File.WriteAllBytesAsync(file, [42]);
    var (senderSocket, receiverSocket) = await ConnectedUnixPairAsync(path);
    using var sender = senderSocket;
    var request = new SocketFrame { MessageId = 1, Kind = SocketMessageKind.Request, Value = SocketWire.DescriptorRequest };
    var plain = new SocketFrame { MessageId = 2, Kind = SocketMessageKind.Event };
    using (var source = File.OpenHandle(file))
    {
      switch (violation)
      {
        case "count":
          Send(sender, EncodeAnnouncing(request, 2), source);
          break;
        case "unannounced":
          Send(sender, EncodeAnnouncing(plain, 0), source);
          Send(sender, EncodeAnnouncing(plain, 0), null);
          break;
        case "kind":
          Send(sender, EncodeAnnouncing(plain, 1), source);
          break;
        case "missing":
          Send(sender, EncodeAnnouncing(request, 1), null);
          break;
      }
    }

    using (var receiver = new UnixDescriptorStream(receiverSocket, 1024))
    {
      receiver.FinishHandshake(negotiated: true);
      var reader = new SocketFrameReader(receiver, 1024);
      using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
      var error = await Assert.ThrowsAsync<SocketProtocolException>(async () =>
      {
        while (true)
          await reader.ReadAsync(timeout.Token);
      });
      Assert.That(error.ErrorCode, Is.EqualTo(SocketProtocolError.ProtocolError));
    }
    Assert.That(OpenFileCount(file), Is.Zero);

    static void Send(NetSocket socket, byte[] bytes, SafeHandle descriptor)
    {
      Assert.That(LinuxUnixSocket.TrySend(socket, bytes, descriptor is null ? [] : [descriptor], out var sent), Is.True);
      Assert.That(sent, Is.EqualTo(bytes.Length));
    }
  }

  [Test]
  public async Task DescriptorAttachment_RefusesBadHandlesHoldingNothing()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var file = Path.Combine(path.DirectoryPath, "borrowed");
    await File.WriteAllBytesAsync(file, [42]);
    var open = File.OpenHandle(file);
    var closed = File.OpenHandle(file);
    closed.Dispose();

    Assert.That(() => UnixDescriptorAttachment.Borrow([open, closed], "descriptors"), Throws.InstanceOf<ObjectDisposedException>());
    Assert.That(() => UnixDescriptorAttachment.Borrow([open, null], "descriptors"), Throws.ArgumentNullException);
    Assert.That(() => SocketResponse.SuccessWithFileDescriptors(default, Enumerable.Repeat<SafeHandle>(open, 16).ToArray()),
        Throws.InstanceOf<ArgumentOutOfRangeException>());
    Assert.That(UnixDescriptorAttachment.Borrow([], "descriptors"), Is.Null);

    // Nothing kept a reference: disposing the handle closes its descriptor at once.
    open.Dispose();
    Assert.That(OpenFileCount(file), Is.Zero);
  }

  [Test]
  public void DescriptorWire_FrameLengthsLeaveRoomForTheDescriptorCount()
  {
    Assert.That(new SocketFabricOptions { MaxFrameSizeBytes = int.MaxValue }.Normalize().MaxFrameSizeBytes,
        Is.LessThanOrEqualTo(SocketWire.FrameLengthMask));
    Assert.That(SocketWire.MaxDescriptorsPerFrame, Is.EqualTo((1 << (32 - SocketWire.DescriptorCountShift)) - 1));
  }

  // A frame as the connection's writer encodes it, with `announced` descriptors in its length prefix.
  static byte[] EncodeAnnouncing(SocketFrame frame, int announced)
  {
    var output = new ArrayBufferWriter<byte>();
    Assert.That(new SocketFrameWriter(Stream.Null, 1024, output: output).Encode(frame, default), Is.Null);
    var bytes = output.WrittenSpan.ToArray();
    bytes[0] |= (byte)(announced << (SocketWire.DescriptorCountShift - 24));
    return bytes;
  }

  // Files whose single byte is their index.
  static string[] CreateIndexedFiles(UnixSocketPath path, int count)
  {
    var files = new string[count];
    for (var index = 0; index < count; index++)
    {
      files[index] = Path.Combine(path.DirectoryPath, "file-" + index);
      File.WriteAllBytes(files[index], [(byte)index]);
    }
    return files;
  }

  static async Task<(NetSocket Sender, NetSocket Receiver)> ConnectedUnixPairAsync(UnixSocketPath path)
  {
    using var owner = NewUnixSocket();
    owner.Bind(path.EndPoint);
    owner.Listen(1);
    var sender = NewUnixSocket();
    await sender.ConnectAsync(path.EndPoint);
    return (sender, await owner.AcceptAsync());
  }

  static int ReadByte(SafeFileHandle handle)
  {
    var bytes = new byte[1];
    Assert.That(RandomAccess.Read(handle, bytes, 0), Is.EqualTo(1));
    return bytes[0];
  }

  static int OpenFileCount(string file) => Directory.EnumerateFiles("/proc/self/fd")
      .Count(fd => new FileInfo(fd).LinkTarget == file);
}
