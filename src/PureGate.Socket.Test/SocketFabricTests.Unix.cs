using System.Net.Sockets;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;
using PureGate.Socket.Fabric;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;
using PureGate.Socket.Transport;
using NetSocket = System.Net.Sockets.Socket;

namespace PureGate.Socket.Test;

public sealed partial class SocketFabricTests
{
  [Test]
  public async Task UnixSocket_ReconnectsAfterListenerRebind()
  {
    using var path = new UnixSocketPath();
    await using var client = new SocketClient(path.EndPoint, null);
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    var handler = new DelegateSocketPeerHandler
    {
      OnRequest = (peer, request, _) =>
      {
        Assert.That(peer.UnixPeerCredentials, Is.Null);
        return ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<string>(peer.Codec)));
      }
    };

    SocketPeer first;
    await using (var listener = new SocketListener())
    {
      listener.Bind(path.EndPoint);
      Assert.That(listener.EndPoint, Is.Null);
      Assert.That(listener.LocalEndPoint.ToString(), Is.EqualTo(path.EndPoint.ToString()));
      await listener.StartAsync(handler, timeout.Token);
      first = await client.GetPeerAsync(timeout.Token);
      Assert.That(await client.RequestAsync<string, string>("test", "echo", "first", cancellationToken: timeout.Token),
          Is.EqualTo("first"));
    }

    await first.Completion.WaitAsync(timeout.Token);
    await using var restarted = new SocketListener();
    await restarted.StartAsync(path.EndPoint, handler, timeout.Token);
    Assert.That(await client.RequestAsync<string, string>("test", "echo", "second", cancellationToken: timeout.Token),
        Is.EqualTo("second"));
    Assert.That(await client.GetPeerAsync(timeout.Token), Is.Not.SameAs(first));
  }

  [Test]
  public async Task UnixSocket_DoesNotRemoveExistingPathOnBindFailure()
  {
    using var path = new UnixSocketPath();
    await File.WriteAllTextAsync(path.EndPoint.ToString(), "existing");
    await using var listener = new SocketListener();

    Assert.That(() => listener.Bind(path.EndPoint), Throws.TypeOf<SocketException>());
    Assert.That(await File.ReadAllTextAsync(path.EndPoint.ToString()), Is.EqualTo("existing"));
  }

  [Test]
  public async Task AdoptedUnixListener_PreservesSupervisorPathAndTransfersOnlyOnSuccess()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    using var owner = NewUnixSocket();
    owner.Bind(path.EndPoint);
    await using var listener = new SocketListener();
    Assert.That(() => listener.StartFromListenerAsync(owner, null).GetAwaiter().GetResult(),
        Throws.TypeOf<ArgumentException>());
    owner.Listen(8);
    var descriptor = DuplicateUnixDescriptor(owner.SafeHandle);
    if (descriptor < 0)
      throw new IOException($"dup failed: {Marshal.GetLastPInvokeError()}");
    using var adopted = new NetSocket(new SafeSocketHandle((IntPtr)descriptor, ownsHandle: true));
    var handle = adopted.SafeHandle;

    await listener.StartFromListenerAsync(adopted, null);
    var connector = new SocketConnector();
    await using (var peer = await connector.ConnectAsync(path.EndPoint, null))
      Assert.That(peer.State, Is.EqualTo(SocketPeerState.Connected));
    await listener.DisposeAsync();

    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
    using var client = NewUnixSocket();
    await client.ConnectAsync(path.EndPoint, timeout.Token);
    using var accepted = await owner.AcceptAsync(timeout.Token);
    Assert.That(handle.IsClosed, Is.True);
  }

  [Test]
  public async Task UnixPeerAuthentication_CapturesIdentityAndRejectsUnapprovedNode()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    UnixPeerCredentials accepted = null;
    var handler = new DelegateSocketPeerHandler
    {
      OnRequest = (peer, _, _) =>
      {
        Assert.That(peer.UnixPeerCredentials, Is.SameAs(accepted));
        return ValueTask.FromResult(SocketResponse.Success(peer.Codec, "ok"));
      }
    };
    await using var listener = new SocketListener(new SocketFabricOptions { NodeId = "server" },
      new UnixPeerAuthentication
      {
        IncludeSupplementaryGroups = true,
        AuthorizePeerAsync = (credentials, node, _) =>
        {
          if (node != "approved")
            return ValueTask.FromResult(false);
          accepted = credentials;
          return ValueTask.FromResult(true);
        }
      });
    await listener.StartAsync(path.EndPoint, handler);
    var rejected = new SocketConnector(new SocketFabricOptions { NodeId = "rejected" });
    var failure = await Assert.ThrowsAsync<SocketProtocolException>(async () => await rejected.ConnectAsync(path.EndPoint, null));
    Assert.That(failure.ErrorCode, Is.EqualTo(SocketProtocolError.Unauthorized));

    await using var client = new SocketClient(path.EndPoint, null,
      new SocketFabricOptions { NodeId = "approved" }, new SocketClientOptions
      {
        UnixPeerAuthentication = new UnixPeerAuthentication
        {
          AuthorizePeerAsync = (_, node, _) => ValueTask.FromResult(node == "server")
        }
      });
    var peer = await client.GetPeerAsync();
    Assert.That(await peer.RequestAsync<string, string>("test", "echo", "request"), Is.EqualTo("ok"));
    Assert.That(accepted.ProcessId, Is.EqualTo(Environment.ProcessId));
    Assert.That(accepted.SupplementaryGroups, Is.Not.Null);
    Assert.That(peer.UnixPeerCredentials.ProcessId, Is.EqualTo(Environment.ProcessId));
    Assert.That(peer.UnixPeerCredentials.SupplementaryGroups, Is.Null);
  }

  [Test]
  public async Task UnixDescriptors_TransferOnceOnPartialSend()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    using var owner = NewUnixSocket();
    owner.Bind(path.EndPoint);
    owner.Listen(1);
    using var sender = NewUnixSocket();
    sender.SendBufferSize = 4096;
    await sender.ConnectAsync(path.EndPoint);
    using var receiver = await owner.AcceptAsync();
    var filePath = Path.Combine(path.DirectoryPath, "data");
    await File.WriteAllBytesAsync(filePath, [42]);
    using var source = File.OpenHandle(filePath);
    var data = new byte[256 * 1024];
    var received = new SafeFileHandle[2];
    Assert.That(LinuxUnixSocket.TryReceive(receiver, data, received, out _, out _), Is.False);

    Assert.That(LinuxUnixSocket.TrySend(sender, data, [source], out var sent), Is.True);
    Assert.That(sent, Is.GreaterThan(0).And.LessThan(data.Length));
    Assert.That(LinuxUnixSocket.TryReceive(receiver, data, received, out var read, out var count), Is.True);
    using var transferred = received[0];
    Assert.That(read, Is.Positive);
    Assert.That(count, Is.EqualTo(1));
    Assert.That(source.IsClosed, Is.False);
    Assert.That(GetUnixDescriptorFlags(transferred) & 1, Is.EqualTo(1)); // FD_CLOEXEC
    var content = new byte[1];
    Assert.That(RandomAccess.Read(transferred, content, 0), Is.EqualTo(1));
    Assert.That(content[0], Is.EqualTo(42));

    // A positive send has transferred the descriptors. Continue with payload bytes only.
    Assert.That(LinuxUnixSocket.TrySend(sender, data.AsSpan(sent, 1), [], out _), Is.True);
    Assert.That(LinuxUnixSocket.TryReceive(receiver, data, received, out _, out count), Is.True);
    Assert.That(count, Is.Zero);
  }

  [Test]
  public async Task UnixDescriptors_TruncatedReceiveClosesDeliveredHandles()
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    using var owner = NewUnixSocket();
    owner.Bind(path.EndPoint);
    owner.Listen(1);
    using var sender = NewUnixSocket();
    await sender.ConnectAsync(path.EndPoint);
    using var receiver = await owner.AcceptAsync();
    var filePath = Path.Combine(path.DirectoryPath, "data");
    await File.WriteAllBytesAsync(filePath, [42]);
    using var source = File.OpenHandle(filePath);

    var received = new SafeFileHandle[1];
    var data = new byte[1];
    Assert.That(LinuxUnixSocket.TrySend(sender, data, [source, source, source], out _), Is.True);
    Assert.That(() => LinuxUnixSocket.TryReceive(receiver, data, received, out _, out _),
        Throws.TypeOf<IOException>());
    Assert.That(received[0], Is.Null);
    var remaining = Directory.EnumerateFiles("/proc/self/fd")
        .Count(fd => new FileInfo(fd).LinkTarget == filePath);
    Assert.That(remaining, Is.EqualTo(1));

    Assert.That(LinuxUnixSocket.TrySend(sender, data, [], out _), Is.True);
    Assert.That(LinuxUnixSocket.TryReceive(receiver, data, received, out _, out var count), Is.True);
    Assert.That(count, Is.Zero);
  }

  static NetSocket NewUnixSocket() => new(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);

  static void RequireLinux()
  {
    if (!OperatingSystem.IsLinux())
      Assert.Ignore("Requires Linux.");
  }

  [DllImport("libc", EntryPoint = "dup", SetLastError = true)]
  static extern int DuplicateUnixDescriptor(SafeSocketHandle descriptor);

  [DllImport("libc", EntryPoint = "fcntl", SetLastError = true)]
  static extern int Fcntl(SafeFileHandle descriptor, int command);

  static int GetUnixDescriptorFlags(SafeFileHandle descriptor)
  {
    var flags = Fcntl(descriptor, 1); // F_GETFD
    if (flags < 0)
      throw new IOException($"fcntl failed: {Marshal.GetLastPInvokeError()}");
    return flags;
  }

  sealed class UnixSocketPath : IDisposable
  {
    public UnixSocketPath()
    {
      if (!NetSocket.OSSupportsUnixDomainSockets)
        Assert.Ignore("Requires Unix domain sockets.");
      DirectoryPath = Path.Combine(Path.GetTempPath(), "pg-" + Guid.NewGuid().ToString("N")[..8]);
      Directory.CreateDirectory(DirectoryPath);
      EndPoint = new UnixDomainSocketEndPoint(Path.Combine(DirectoryPath, "s"));
    }

    public string DirectoryPath { get; }
    public UnixDomainSocketEndPoint EndPoint { get; }

    public void Dispose() => Directory.Delete(DirectoryPath, recursive: true);
  }
}
