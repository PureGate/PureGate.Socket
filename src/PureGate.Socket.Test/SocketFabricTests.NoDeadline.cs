using System.Collections.Concurrent;
using PureGate.Socket.Fabric;
using PureGate.Socket.Framing;
using PureGate.Socket.Protocol;
using PureGate.Socket.Transport;

namespace PureGate.Socket.Test;

// Calls without a deadline (a timeout of Timeout.InfiniteTimeSpan, per call or as RequestTimeout), and streams
// without an idle timeout (StreamIdleTimeout = Timeout.InfiniteTimeSpan).
public sealed partial class SocketFabricTests
{
  [Test]
  public void RequestTimeout_KeepsInfiniteTimeSpanAndDefaultsOtherNonPositiveValues()
  {
    static TimeSpan Normalized(TimeSpan timeout) => new SocketFabricOptions { RequestTimeout = timeout }.Normalize().RequestTimeout;

    Assert.Multiple(() =>
    {
      Assert.That(Normalized(Timeout.InfiniteTimeSpan), Is.EqualTo(Timeout.InfiniteTimeSpan));
      Assert.That(Normalized(TimeSpan.Zero), Is.EqualTo(TimeSpan.FromSeconds(10)));
      Assert.That(Normalized(TimeSpan.FromSeconds(-5)), Is.EqualTo(TimeSpan.FromSeconds(10)));
      Assert.That(Normalized(TimeSpan.FromSeconds(3)), Is.EqualTo(TimeSpan.FromSeconds(3)));
    });
  }

  [Test]
  public async Task RequestAsync_WithInfiniteTimeout_OutlivesRequestTimeout()
  {
    var unboundedCancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnRequest = async (_, request, cancellationToken) =>
          {
            try
            {
              await Task.Delay(600, cancellationToken);
            }
            finally
            {
              if (request.Operation == "unbounded")
                unboundedCancelled.TrySetResult(cancellationToken.IsCancellationRequested);
            }

            return SocketResponse.Success();
          }
        });
    await using var client = await ConnectAsync(listener, new SocketFabricOptions
    {
      NodeId = "client",
      RequestTimeout = TimeSpan.FromMilliseconds(200)
    });

    // Zero and other negative timeouts still mean RequestTimeout.
    var zero = client.RequestAsync("test", "zero", [], TimeSpan.Zero).AsTask();
    var negative = client.RequestAsync("test", "negative", [], TimeSpan.FromSeconds(-1)).AsTask();
    var unbounded = client.RequestAsync("test", "unbounded", [], Timeout.InfiniteTimeSpan).AsTask();

    var results = await Task.WhenAll(zero, negative, unbounded).WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(results[0].ErrorCode, Is.EqualTo(SocketProtocolError.Timeout));
    Assert.That(results[1].ErrorCode, Is.EqualTo(SocketProtocolError.Timeout));
    Assert.That(results[2].Succeeded, Is.True, $"no-deadline request failed: {results[2].ErrorCode}");
    Assert.That(await unboundedCancelled.Task, Is.False, "the remote handler's token was cancelled");
  }

  [Test]
  public async Task OpenStreamAsync_WithInfiniteTimeout_OutlivesRequestTimeout()
  {
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnStream = async (_, _, cancellationToken) =>
          {
            await Task.Delay(600, cancellationToken);
            return SocketStreamResponse.Success(new MemoryStream(new byte[100_000]));
          }
        });
    await using var client = await ConnectAsync(listener, new SocketFabricOptions
    {
      NodeId = "client",
      RequestTimeout = TimeSpan.FromMilliseconds(200)
    });

    var bounded = client.OpenStreamAsync("test", "bounded", [], TimeSpan.Zero).AsTask();
    var unbounded = client.OpenStreamAsync("test", "unbounded", [], Timeout.InfiniteTimeSpan).AsTask();

    var timedOut = await Assert.ThrowsAsync<SocketProtocolException>(async () => await bounded);
    Assert.That(timedOut.ErrorCode, Is.EqualTo(SocketProtocolError.Timeout));
    await using var stream = await unbounded.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(await CountBytesAsync(stream), Is.EqualTo(100_000));
  }

  // A deadline travels in the frame's deadline field, present only when the deadline is positive.
  [Test]
  public async Task CallsWithoutADeadline_SendNoDeadline()
  {
    var recorder = new RecordingStreamFilter();
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", StreamFilter = recorder },
        new DelegateSocketPeerHandler
        {
          OnRequest = (_, request, _) => ValueTask.FromResult(new SocketResponse { Succeeded = true, Payload = request.Payload }),
          OnStream = (_, _, _) => ValueTask.FromResult(SocketStreamResponse.Success(new MemoryStream(new byte[] { 1, 2, 3 })))
        });

    // RequestTimeout is infinite: every call that uses it has no deadline, typed calls included.
    await using (var peer = await ConnectAsync(listener, new SocketFabricOptions { NodeId = "client", RequestTimeout = Timeout.InfiniteTimeSpan }))
    {
      Assert.That((await peer.RequestAsync("test", "typed", new EchoRequest("a"))).Succeeded, Is.True);
      Assert.That((await peer.RequestAsync<EchoRequest, EchoRequest>("test", "typed-response", new EchoRequest("b"))).Value, Is.EqualTo("b"));
      Assert.That((await peer.RequestAsync("test", "raw-default", [], TimeSpan.Zero)).Succeeded, Is.True);
      Assert.That((await peer.RequestAsync("test", "raw-bounded", [], TimeSpan.FromSeconds(5))).Succeeded, Is.True);
      await using var stream = await peer.OpenStreamAsync("test", "stream-typed", new EchoRequest("c"));
      Assert.That(await CountBytesAsync(stream), Is.EqualTo(3));
    }

    await using (var client = new SocketClient(
        listener.EndPoint,
        new DelegateSocketPeerHandler(),
        new SocketFabricOptions { NodeId = "client", RequestTimeout = Timeout.InfiniteTimeSpan }))
    {
      Assert.That((await client.RequestAsync<EchoRequest, EchoRequest>("test", "client-typed", new EchoRequest("d"))).Value, Is.EqualTo("d"));
    }

    // RequestTimeout is the default: an infinite timeout per call has no deadline.
    await using (var peer = await ConnectAsync(listener))
    {
      Assert.That((await peer.RequestAsync("test", "raw-infinite", [], Timeout.InfiniteTimeSpan)).Succeeded, Is.True);
      Assert.That((await peer.RequestAsync("test", "raw-fabric-default", [], TimeSpan.Zero)).Succeeded, Is.True);
      await using var stream = await peer.OpenStreamAsync("test", "stream-infinite", [], Timeout.InfiniteTimeSpan);
      Assert.That(await CountBytesAsync(stream), Is.EqualTo(3));
    }

    var deadlines = new Dictionary<string, int>();
    foreach (var recording in recorder.Recordings)
    {
      foreach (var frame in await ReadRecordedFramesAsync(recording.ToArray()))
      {
        if ((frame.Kind is SocketMessageKind.Request or SocketMessageKind.StreamRequest) && frame.Service == "test")
          deadlines[frame.Operation] = frame.DeadlineMs;
      }
    }

    Assert.That(deadlines, Is.EquivalentTo(new Dictionary<string, int>
    {
      ["typed"] = 0,
      ["typed-response"] = 0,
      ["raw-default"] = 0,
      ["raw-bounded"] = 5_000,
      ["stream-typed"] = 0,
      ["client-typed"] = 0,
      ["raw-infinite"] = 0,
      ["raw-fabric-default"] = 10_000,
      ["stream-infinite"] = 0
    }));
  }

  [Test]
  public async Task RequestAsync_WithoutADeadline_EndsWhenCancelled()
  {
    var remoteCancelled = 0;
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnRequest = async (_, _, cancellationToken) =>
          {
            try
            {
              await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            catch (OperationCanceledException)
            {
              Interlocked.Increment(ref remoteCancelled);
              throw;
            }

            return SocketResponse.Success();
          }
        });
    await using var client = await ConnectAsync(listener, new SocketFabricOptions
    {
      NodeId = "client",
      RequestTimeout = Timeout.InfiniteTimeSpan
    });
    using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));

    var typed = client.RequestAsync("test", "wait", new EchoRequest("typed"), cancellation.Token).AsTask();
    var raw = client.RequestAsync("test", "wait", [], Timeout.InfiniteTimeSpan, cancellationToken: cancellation.Token).AsTask();

    var results = await Task.WhenAll(typed, raw).WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(results.Select(result => result.ErrorCode), Is.All.EqualTo(SocketProtocolError.Cancelled));

    // The Cancel frame reached the remote handlers.
    await WaitUntilAsync(() => Volatile.Read(ref remoteCancelled) == 2, TimeSpan.FromSeconds(5));
    Assert.That(Volatile.Read(ref remoteCancelled), Is.EqualTo(2));
  }

  [Test]
  public async Task RequestAsync_WithoutADeadline_EndsWithConnectionClosedWhenTheConnectionCloses()
  {
    var started = 0;
    var serverPeer = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnRequest = async (peer, _, cancellationToken) =>
          {
            if (Interlocked.Increment(ref started) == 2)
              serverPeer.TrySetResult(peer);
            await Task.Delay(Timeout.Infinite, cancellationToken);
            return SocketResponse.Success();
          }
        });
    await using var client = await ConnectAsync(listener, new SocketFabricOptions
    {
      NodeId = "client",
      RequestTimeout = Timeout.InfiniteTimeSpan
    });

    // No cancellation token either: only the connection can end these.
    var typed = client.RequestAsync("test", "wait", new EchoRequest("typed")).AsTask();
    var raw = client.RequestAsync("test", "wait", [], Timeout.InfiniteTimeSpan).AsTask();
    var peer = await serverPeer.Task.WaitAsync(TimeSpan.FromSeconds(5));
    await peer.DisposeAsync();

    var results = await Task.WhenAll(typed, raw).WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(results.Select(result => result.ErrorCode), Is.All.EqualTo(SocketProtocolError.ConnectionClosed));
  }

  [Test]
  public async Task OpenStreamAsync_EndsWithConnectionClosedWhenTheConnectionCloses()
  {
    var started = 0;
    var serverPeer = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler
        {
          OnStream = async (peer, _, cancellationToken) =>
          {
            if (Interlocked.Increment(ref started) == 2)
              serverPeer.TrySetResult(peer);
            await Task.Delay(Timeout.Infinite, cancellationToken);
            return SocketStreamResponse.Success(Stream.Null);
          }
        });
    await using var client = await ConnectAsync(listener, new SocketFabricOptions
    {
      NodeId = "client",
      RequestTimeout = Timeout.InfiniteTimeSpan
    });

    // One open without a deadline, one with.
    var unbounded = client.OpenStreamAsync("test", "wait", new EchoRequest("unbounded")).AsTask();
    var bounded = client.OpenStreamAsync("test", "wait", [], TimeSpan.FromSeconds(30)).AsTask();
    var peer = await serverPeer.Task.WaitAsync(TimeSpan.FromSeconds(5));
    await peer.DisposeAsync();

    foreach (var open in new[] { unbounded, bounded })
    {
      var closed = await Assert.ThrowsAsync<SocketProtocolException>(async () => await open.WaitAsync(TimeSpan.FromSeconds(5)));
      Assert.That(closed.ErrorCode, Is.EqualTo(SocketProtocolError.ConnectionClosed));
    }
  }

  [Test]
  public void StreamIdleTimeout_KeepsInfiniteTimeSpanAndDefaultsOtherNonPositiveValues()
  {
    static TimeSpan Normalized(TimeSpan timeout) => new SocketFabricOptions { StreamIdleTimeout = timeout }.Normalize().StreamIdleTimeout;

    Assert.Multiple(() =>
    {
      Assert.That(Normalized(Timeout.InfiniteTimeSpan), Is.EqualTo(Timeout.InfiniteTimeSpan));
      Assert.That(Normalized(TimeSpan.Zero), Is.EqualTo(TimeSpan.FromSeconds(30)));
      Assert.That(Normalized(TimeSpan.FromSeconds(-5)), Is.EqualTo(TimeSpan.FromSeconds(30)));
      Assert.That(Normalized(TimeSpan.FromSeconds(3)), Is.EqualTo(TimeSpan.FromSeconds(3)));
    });
  }

  // Each chunk takes the producer longer than both the stream's open deadline and the finite idle timeout.
  [Test]
  public async Task StreamIdleTimeout_Infinite_LetsTheProducerTakeItsTimeBetweenChunks()
  {
    var handler = new DelegateSocketPeerHandler
    {
      OnStream = (_, _, _) => ValueTask.FromResult(SocketStreamResponse.Success(
          new SlowChunkStream(chunks: 2, chunkBytes: 1024, delay: TimeSpan.FromMilliseconds(500))))
    };
    await using var unlimited = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", StreamIdleTimeout = Timeout.InfiniteTimeSpan },
        handler);
    await using var limited = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", StreamIdleTimeout = TimeSpan.FromMilliseconds(200) },
        handler);
    var options = new SocketFabricOptions { NodeId = "client", RequestTimeout = TimeSpan.FromMilliseconds(200) };
    await using var unlimitedClient = await ConnectAsync(unlimited, options);
    await using var limitedClient = await ConnectAsync(limited, options);

    await using var unlimitedStream = await unlimitedClient.OpenStreamAsync("test", "slow", [], TimeSpan.Zero);
    await using var limitedStream = await limitedClient.OpenStreamAsync("test", "slow", [], TimeSpan.Zero);
    var unlimitedRead = CountBytesAsync(unlimitedStream).AsTask();
    var limitedRead = CountBytesAsync(limitedStream).AsTask();

    Assert.That(await unlimitedRead.WaitAsync(TimeSpan.FromSeconds(5)), Is.EqualTo(2 * 1024));
    var timedOut = await Assert.ThrowsAsync<SocketProtocolException>(async () => await limitedRead.WaitAsync(TimeSpan.FromSeconds(5)));
    Assert.That(timedOut.ErrorCode, Is.EqualTo(SocketProtocolError.Timeout));
  }

  // The consumer pauses while the producer has used up the stream's window and waits for room.
  [Test]
  public async Task StreamIdleTimeout_Infinite_LetsTheConsumerPauseReading()
  {
    const int length = 1024 * 1024;
    var handler = new DelegateSocketPeerHandler
    {
      OnStream = (_, _, _) => ValueTask.FromResult(SocketStreamResponse.Success(new MemoryStream(new byte[length])))
    };
    await using var unlimited = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", StreamIdleTimeout = Timeout.InfiniteTimeSpan },
        handler);
    await using var limited = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", StreamIdleTimeout = TimeSpan.FromMilliseconds(200) },
        handler);
    // A 64 KB window that cannot grow: the producer fills it at once.
    var options = new SocketFabricOptions { NodeId = "client", StreamWindowBytes = 64 * 1024, MaxStreamWindowBytes = 64 * 1024 };
    await using var unlimitedClient = await ConnectAsync(unlimited, options);
    await using var limitedClient = await ConnectAsync(limited, options);

    await using var unlimitedStream = await unlimitedClient.OpenStreamAsync("test", "big", [], TimeSpan.FromSeconds(5));
    await using var limitedStream = await limitedClient.OpenStreamAsync("test", "big", [], TimeSpan.FromSeconds(5));
    var buffer = new byte[1024];
    await unlimitedStream.ReadAtLeastAsync(buffer, buffer.Length);
    await limitedStream.ReadAtLeastAsync(buffer, buffer.Length);
    await Task.Delay(600);

    Assert.That(await CountBytesAsync(unlimitedStream), Is.EqualTo(length - buffer.Length));
    var timedOut = await Assert.ThrowsAsync<SocketProtocolException>(async () => await CountBytesAsync(limitedStream));
    Assert.That(timedOut.ErrorCode, Is.EqualTo(SocketProtocolError.Timeout));
  }

  // Every frame in a recording, up to one cut short at its end.
  static async ValueTask<List<SocketFrame>> ReadRecordedFramesAsync(byte[] recording)
  {
    var reader = new SocketFrameReader(new MemoryStream(recording), 1024 * 1024);
    var frames = new List<SocketFrame>();
    try
    {
      while (await reader.ReadAsync(CancellationToken.None) is { } frame)
        frames.Add(frame);
    }
    catch (SocketProtocolException)
    {
      // The last frame was still arriving when the connection closed.
    }

    return frames;
  }

  // Records what each server connection receives.
  sealed class RecordingStreamFilter : ISocketStreamFilter
  {
    public ConcurrentQueue<RecordingStream> Recordings { get; } = new();

    public ValueTask<Stream> WrapClientAsync(Stream stream, string localNodeId, CancellationToken cancellationToken)
    {
      return ValueTask.FromResult(stream);
    }

    public ValueTask<Stream> WrapServerAsync(Stream stream, string localNodeId, CancellationToken cancellationToken)
    {
      var recording = new RecordingStream(stream);
      Recordings.Enqueue(recording);
      return ValueTask.FromResult<Stream>(recording);
    }
  }

  sealed class RecordingStream(Stream inner) : Stream
  {
    readonly Lock Sync = new();
    readonly MemoryStream Received = new();

    public byte[] ToArray()
    {
      lock (Sync)
        return Received.ToArray();
    }

    public override bool CanRead => true;
    public override bool CanSeek => false;
    public override bool CanWrite => true;
    public override long Length => throw new NotSupportedException();

    public override long Position
    {
      get => throw new NotSupportedException();
      set => throw new NotSupportedException();
    }

    public override void Flush()
    {
      inner.Flush();
    }

    public override Task FlushAsync(CancellationToken cancellationToken)
    {
      return inner.FlushAsync(cancellationToken);
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
      var read = inner.Read(buffer, offset, count);
      Record(buffer.AsSpan(offset, read));
      return read;
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
      var read = await inner.ReadAsync(buffer, cancellationToken);
      Record(buffer.Span[..read]);
      return read;
    }

    void Record(ReadOnlySpan<byte> bytes)
    {
      lock (Sync)
        Received.Write(bytes);
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
      inner.Write(buffer, offset, count);
    }

    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
      return inner.WriteAsync(buffer, cancellationToken);
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
      throw new NotSupportedException();
    }

    public override void SetLength(long value)
    {
      throw new NotSupportedException();
    }

    protected override void Dispose(bool disposing)
    {
      if (disposing)
        inner.Dispose();
      base.Dispose(disposing);
    }
  }
}
