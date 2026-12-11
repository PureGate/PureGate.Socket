using System.Net;
using System.Net.Sockets;
using PureGate.Socket.Fabric;
using PureGate.Socket.Linux;
using PureGate.Socket.Protocol;
using PureGate.Socket.Transport;

namespace PureGate.Socket.Test;

// SocketPeer.RemoteEndPoint and LocalEndPoint: the addresses of a connection, on both of its ends.
public sealed partial class SocketFabricTests
{
  [TestCase(false)]
  [TestCase(true)]
  public async Task PeerEndPoints_ReportTheTcpAddressesOnBothEnds(bool tls)
  {
    using var certificate = tls ? CreateTestCertificate() : null;
    var filter = tls
        ? TlsSocketStreamFilter.Create(certificate, "puregate.socket", serverCertificateValidation: (_, _, _, _) => true)
        : null;
    var accepted = new TaskCompletionSource<(SocketPeer Peer, EndPoint SeenOnConnect)>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var listener = await StartListenerAsync(new SocketFabricOptions { StreamFilter = filter }, new DelegateSocketPeerHandler
    {
      // Already known when the connection is announced.
      OnConnect = (peer, _) =>
      {
        accepted.TrySetResult((peer, peer.RemoteEndPoint));
        return ValueTask.CompletedTask;
      },
      OnRequest = (peer, request, _) => ValueTask.FromResult(SocketResponse.Success(peer.Codec, request.ReadPayload<int>(peer.Codec)))
    });

    await using var client = await new SocketConnector(new SocketFabricOptions { StreamFilter = filter }).ConnectAsync(listener.EndPoint, null);
    var (server, seenOnConnect) = await accepted.Task.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(await client.RequestAsync<int, int>("test", "echo", 1), Is.EqualTo(1));

    Assert.That(client.RemoteEndPoint, Is.EqualTo(listener.EndPoint));
    Assert.That(client.LocalEndPoint, Is.TypeOf<IPEndPoint>());
    Assert.That(((IPEndPoint)client.LocalEndPoint).Port, Is.Not.Zero);
    Assert.That(server.LocalEndPoint, Is.EqualTo(listener.EndPoint));
    Assert.That(server.RemoteEndPoint, Is.EqualTo(client.LocalEndPoint));
    Assert.That(seenOnConnect, Is.EqualTo(client.LocalEndPoint));

    // Still reported once the connection has closed.
    var clientAddress = client.LocalEndPoint;
    await client.DisposeAsync();
    await server.Completion.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(client.RemoteEndPoint, Is.EqualTo(listener.EndPoint));
    Assert.That(server.RemoteEndPoint, Is.EqualTo(clientAddress));
  }

  [Test]
  public async Task PeerEndPoints_ReportTheResolvedAddressOfASocketClient()
  {
    await using var listener = await StartListenerAsync(new SocketFabricOptions(), new DelegateSocketPeerHandler());
    await using var client = new SocketClient("localhost", listener.EndPoint.Port, null);

    var peer = await client.GetPeerAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

    Assert.That(peer.RemoteEndPoint, Is.EqualTo(listener.EndPoint));
    Assert.That(peer.LocalEndPoint, Is.TypeOf<IPEndPoint>());
  }

  [Test]
  public async Task PeerEndPoints_ReportTheAddressesOfConnectedTcpSockets()
  {
    var (serverEnd, clientEnd) = await NewTcpPairAsync();
    var serverAddress = serverEnd.LocalEndPoint;
    var clientAddress = clientEnd.LocalEndPoint;
    await using var listener = new SocketListener();
    var serving = listener.AcceptAsync(serverEnd, null).AsTask();
    await using var client = await new SocketConnector().ConnectAsync(clientEnd, null);
    var server = await serving.WaitAsync(TimeSpan.FromSeconds(10));

    Assert.That(client.LocalEndPoint, Is.EqualTo(clientAddress));
    Assert.That(client.RemoteEndPoint, Is.EqualTo(serverAddress));
    Assert.That(server.LocalEndPoint, Is.EqualTo(serverAddress));
    Assert.That(server.RemoteEndPoint, Is.EqualTo(clientAddress));
  }

  [TestCase(false)]
  [TestCase(true)]
  public async Task PeerEndPoints_ReportOnlyTheListenerPathOfAUnixConnection(bool unixPeerAuthentication)
  {
    RequireLinux();
    using var path = new UnixSocketPath();
    var accepted = new TaskCompletionSource<SocketPeer>(TaskCreationOptions.RunContinuationsAsynchronously);
    var authentication = unixPeerAuthentication ? new UnixPeerAuthentication() : null;
    await using var listener = new SocketListener(null, authentication);
    await listener.StartAsync(path.EndPoint, new DelegateSocketPeerHandler
    {
      OnConnect = (peer, _) =>
      {
        accepted.TrySetResult(peer);
        return ValueTask.CompletedTask;
      }
    });
    await using var client = new SocketClient(path.EndPoint, null, null, new SocketClientOptions { UnixPeerAuthentication = authentication });

    var peer = await client.GetPeerAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    var server = await accepted.Task.WaitAsync(TimeSpan.FromSeconds(5));

    // The connecting socket is unnamed: only the listener's path is an address.
    Assert.That(peer.RemoteEndPoint, Is.TypeOf<UnixDomainSocketEndPoint>());
    Assert.That(peer.RemoteEndPoint.ToString(), Is.EqualTo(path.EndPoint.ToString()));
    Assert.That(peer.LocalEndPoint, Is.Null);
    Assert.That(server.LocalEndPoint, Is.TypeOf<UnixDomainSocketEndPoint>());
    Assert.That(server.LocalEndPoint.ToString(), Is.EqualTo(path.EndPoint.ToString()));
    Assert.That(server.RemoteEndPoint, Is.Null);
    Assert.That(server.UnixPeerCredentials is null, Is.EqualTo(!unixPeerAuthentication));
  }

  [Test]
  public async Task PeerEndPoints_AreNullOnASocketPair()
  {
    RequireLinux();
    var (serverEnd, clientEnd) = NewSocketPair();
    await using var listener = new SocketListener();
    var serving = listener.AcceptAsync(serverEnd, null).AsTask();
    await using var client = await new SocketConnector().ConnectAsync(clientEnd, null);
    var server = await serving.WaitAsync(TimeSpan.FromSeconds(10));

    Assert.That(client.LocalEndPoint, Is.Null);
    Assert.That(client.RemoteEndPoint, Is.Null);
    Assert.That(server.LocalEndPoint, Is.Null);
    Assert.That(server.RemoteEndPoint, Is.Null);
  }
}
