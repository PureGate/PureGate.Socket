using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using PureGate.Socket.Fabric;
using PureGate.Socket.Framing;
using PureGate.Socket.Protocol;
using PureGate.Socket.Security;
using PureGate.Socket.Serialization;
using PureGate.Socket.Transport;

namespace PureGate.Socket.Test;

// Handshake completions: the server's last message, carried on ready once it has accepted the client's
// proof, with which the client authenticates the server (SCRAM's server signature).
public sealed partial class SocketFabricTests
{
  [Test]
  [Category("Hardening")]
  public async Task Completion_IsSentOnReadyAfterTheServerAcceptedTheProof()
  {
    static string ServerProof(SocketHandshakeHello hello, SocketHandshakeChallenge challenge) =>
        $"server-proof:{hello.Nonce}:{challenge.Nonce}";

    var serverAuthenticator = new CompletionAuthenticator(new HmacSocketAuthenticator("secret"))
    {
      OnCreateCompletion = (hello, challenge, _) => new SocketHandshakeCompletion(challenge.Version, "server", ServerProof(hello, challenge))
    };
    SocketHandshakeCompletion received = null;
    var clientAuthenticator = new CompletionAuthenticator(new HmacSocketAuthenticator("secret"))
    {
      OnAuthenticateCompletion = (hello, challenge, _, completion) =>
      {
        received = completion;
        return completion?.Signature == ServerProof(hello, challenge)
            ? SocketAuthenticationResult.Success(completion.NodeId)
            : SocketAuthenticationResult.Failed("Wrong server proof.");
      }
    };
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server", Authenticator = serverAuthenticator },
        new DelegateSocketPeerHandler
        {
          OnRequest = (peer, _, _) => ValueTask.FromResult(new SocketResponse
          {
            Succeeded = true,
            Payload = Encoding.UTF8.GetBytes(peer.RemoteNodeId)
          })
        });

    await using var client = await ConnectAsync(listener, new SocketFabricOptions { NodeId = "client", Authenticator = clientAuthenticator });

    Assert.That(client.RemoteNodeId, Is.EqualTo("server"));
    Assert.That(received, Is.Not.Null);
    Assert.That(received.Version, Is.EqualTo(SocketFabricOptions.CurrentProtocolVersion));
    Assert.That(received.NodeId, Is.EqualTo("server"));
    // The server makes it only once it has accepted the client's proof, and the client checks it last.
    Assert.That(serverAuthenticator.Steps, Is.EqualTo(new[] { "challenge", "authenticate-proof", "completion" }));
    Assert.That(clientAuthenticator.Steps, Is.EqualTo(new[] { "hello", "authenticate-challenge", "proof", "authenticate-completion" }));
    var who = await client.RequestAsync("who", "am-i", [], TimeSpan.FromSeconds(5));
    Assert.That(Encoding.UTF8.GetString(who.Payload.Span), Is.EqualTo("client"));
  }

  [Test]
  [Category("Hardening")]
  public async Task Completion_ThatTheClientRejectsFailsTheHandshake()
  {
    var disconnected = 0;
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions
        {
          NodeId = "server",
          Authenticator = new CompletionAuthenticator(NoSocketAuthenticator.Shared)
          {
            OnCreateCompletion = (_, challenge, _) => new SocketHandshakeCompletion(challenge.Version, "server", "forged")
          },
          Observer = new DelegateSocketObserver { OnPeerDisconnected = (_, _) => Interlocked.Increment(ref disconnected) }
        },
        new DelegateSocketPeerHandler());
    var verifying = new CompletionAuthenticator(NoSocketAuthenticator.Shared)
    {
      OnAuthenticateCompletion = (_, _, _, completion) => completion?.Signature == "genuine"
          ? SocketAuthenticationResult.Success(completion.NodeId)
          : SocketAuthenticationResult.Failed("Wrong server proof.")
    };

    var exception = await Assert.ThrowsAsync<SocketProtocolException>(async () =>
        await ConnectAsync(listener, new SocketFabricOptions { NodeId = "client", Authenticator = verifying }));
    Assert.That(exception.ErrorCode, Is.EqualTo(SocketProtocolError.Unauthorized));
    Assert.That(exception.Message, Is.EqualTo("Wrong server proof."));

    // Through SocketClient the failure reaches the observer, as any failed connect does.
    var failed = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var socketClient = new SocketClient(
        listener.EndPoint,
        new DelegateSocketPeerHandler(),
        new SocketFabricOptions
        {
          NodeId = "client",
          Authenticator = verifying,
          Observer = new DelegateSocketObserver { OnClientConnectFailed = (_, failure) => failed.TrySetResult(failure) }
        });
    await Assert.ThrowsAsync<SocketProtocolException>(async () => await socketClient.GetPeerAsync());
    var observed = await failed.Task.WaitAsync(TimeSpan.FromSeconds(5));
    Assert.That(observed, Is.InstanceOf<SocketProtocolException>());
    Assert.That(((SocketProtocolException)observed).ErrorCode, Is.EqualTo(SocketProtocolError.Unauthorized));

    // The server had accepted both clients, and sees each connection closed by its client.
    await WaitUntilAsync(() => Volatile.Read(ref disconnected) == 2, TimeSpan.FromSeconds(5));
  }

  [Test]
  [Category("Hardening")]
  public async Task Completion_NoneLeavesTheHandshakeAsItWas()
  {
    // Sends no completion, as every server did before completions existed.
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions { NodeId = "server" },
        new DelegateSocketPeerHandler());

    var ready = await RawClientHandshakeAsync(listener.EndPoint);
    Assert.That(ready.Ok, Is.True);
    Assert.That(ready.PayloadLength, Is.Zero);

    await using (var plain = await ConnectAsync(listener))
      Assert.That(plain.RemoteNodeId, Is.EqualTo("server"));

    // A client authenticator that needs a completion is told there is none, and can refuse the server.
    var calls = 0;
    var requiring = new CompletionAuthenticator(NoSocketAuthenticator.Shared)
    {
      OnAuthenticateCompletion = (_, _, _, completion) =>
      {
        Interlocked.Increment(ref calls);
        return completion is null
            ? SocketAuthenticationResult.Failed("The server did not prove itself.")
            : SocketAuthenticationResult.Success(completion.NodeId);
      }
    };
    var exception = await Assert.ThrowsAsync<SocketProtocolException>(async () =>
        await ConnectAsync(listener, new SocketFabricOptions { NodeId = "client", Authenticator = requiring }));
    Assert.That(exception.ErrorCode, Is.EqualTo(SocketProtocolError.Unauthorized));
    Assert.That(exception.Message, Is.EqualTo("The server did not prove itself."));
    Assert.That(Volatile.Read(ref calls), Is.EqualTo(1));
  }

  [Test]
  [Category("Hardening")]
  public async Task Completion_BuiltInAuthenticatorsSendNoneAndIgnoreOne()
  {
    var version = SocketFabricOptions.CurrentProtocolVersion;
    var hello = new SocketHandshakeHello(version, "client", "client-nonce");
    var challenge = new SocketHandshakeChallenge(version, "server", "server-nonce", "signature");
    var proof = new SocketHandshakeProof(version, "client", "signature");
    var completion = new SocketHandshakeCompletion(version, "server", "anything");
    foreach (var authenticator in new ISocketAuthenticator[] { NoSocketAuthenticator.Shared, new HmacSocketAuthenticator("secret") })
    {
      Assert.That(await authenticator.CreateCompletionAsync("server", hello, challenge, proof, CancellationToken.None), Is.Null);
      Assert.That((await authenticator.AuthenticateCompletionAsync(hello, challenge, proof, completion, CancellationToken.None)).Succeeded, Is.True);
      Assert.That((await authenticator.AuthenticateCompletionAsync(hello, challenge, proof, null, CancellationToken.None)).Succeeded, Is.True);
    }

    // A client with one of them connects to a server that sends a completion: it ignores it, as clients built
    // before completions existed do.
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions
        {
          NodeId = "server",
          Authenticator = new CompletionAuthenticator(new HmacSocketAuthenticator("secret"))
          {
            OnCreateCompletion = (_, serverChallenge, _) => new SocketHandshakeCompletion(serverChallenge.Version, "server", "server-proof")
          }
        },
        new DelegateSocketPeerHandler
        {
          OnRequest = (_, request, _) => ValueTask.FromResult(new SocketResponse { Succeeded = true, Payload = request.Payload })
        });
    await using var client = await ConnectAsync(listener, new SocketFabricOptions { NodeId = "client", Authenticator = new HmacSocketAuthenticator("secret") });
    Assert.That((await client.RequestAsync("test", "echo", [1, 2, 3], TimeSpan.FromSeconds(5))).Succeeded, Is.True);
  }

  [Test]
  [Category("Protocol")]
  public async Task Completion_IsTheJsonPayloadOfReady()
  {
    await using var listener = await StartListenerAsync(
        new SocketFabricOptions
        {
          NodeId = "server",
          MaxQueuedHandlers = 1234,
          Authenticator = new CompletionAuthenticator(NoSocketAuthenticator.Shared)
          {
            OnCreateCompletion = (_, challenge, _) => new SocketHandshakeCompletion(challenge.Version, "server", "server-proof")
          }
        },
        new DelegateSocketPeerHandler());

    var ready = await RawClientHandshakeAsync(listener.EndPoint);
    Assert.That(ready.Ok, Is.True);
    Assert.That(ready.Value, Is.EqualTo(1234));
    Assert.That(
        Encoding.UTF8.GetString(ready.PayloadMemory.Span),
        Is.EqualTo("{\"version\":1,\"nodeId\":\"server\",\"signature\":\"server-proof\"}"));
  }

  [Test]
  [Category("Protocol")]
  public async Task Completion_ThatIsNotACompletionIsAProtocolError()
  {
    foreach (var payload in new[] { "not json", "null" })
    {
      var listener = new TcpListener(IPAddress.Loopback, 0);
      listener.Start();
      try
      {
        var server = Task.Run(async () =>
        {
          using var socket = await listener.AcceptTcpClientAsync();
          var stream = socket.GetStream();
          await RunRawNoAuthServerHandshakeAsync(stream, Encoding.UTF8.GetBytes(payload));
          try
          {
            await CountBytesAsync(stream);
          }
          catch (IOException)
          {
          }
        });

        var exception = await Assert.ThrowsAsync<SocketProtocolException>(async () =>
            await new SocketConnector(new SocketFabricOptions { NodeId = "client" })
                .ConnectAsync(listener.LocalEndpoint, new DelegateSocketPeerHandler()));
        Assert.That(exception.ErrorCode, Is.EqualTo(SocketProtocolError.ProtocolError), payload);
        Assert.That(exception.Message, Is.EqualTo("Invalid handshake completion."), payload);
        await server.WaitAsync(TimeSpan.FromSeconds(5));
      }
      finally
      {
        listener.Stop();
      }
    }
  }

  [Test]
  [Category("Hardening")]
  public async Task Completion_CarriesTheScramServerSignature()
  {
    var alice = ScramTestCredentials.Create("correct horse");
    await using var server = await StartListenerAsync(
        new SocketFabricOptions
        {
          NodeId = "server",
          Authenticator = ScramTestAuthenticator.Server(user => user == "alice" ? alice : null)
        },
        new DelegateSocketPeerHandler
        {
          OnRequest = (peer, _, _) => ValueTask.FromResult(new SocketResponse
          {
            Succeeded = true,
            Payload = Encoding.UTF8.GetBytes(peer.RemoteNodeId)
          })
        });
    // Does not know alice's credentials, and accepts any proof to make her connect.
    await using var impostor = await StartListenerAsync(
        new SocketFabricOptions
        {
          NodeId = "server",
          Authenticator = ScramTestAuthenticator.Server(_ => ScramTestCredentials.Create("a guess"), acceptAnyProof: true)
        },
        new DelegateSocketPeerHandler());

    static SocketFabricOptions Alice(string password) =>
        new() { NodeId = "alice", Authenticator = ScramTestAuthenticator.Client(password) };

    await using (var client = await ConnectAsync(server, Alice("correct horse")))
    {
      var who = await client.RequestAsync("who", "am-i", [], TimeSpan.FromSeconds(5));
      Assert.That(Encoding.UTF8.GetString(who.Payload.Span), Is.EqualTo("alice"));
    }

    var wrongPassword = await Assert.ThrowsAsync<SocketProtocolException>(async () => await ConnectAsync(server, Alice("battery staple")));
    Assert.That(wrongPassword.ErrorCode, Is.EqualTo(SocketProtocolError.Unauthorized));
    Assert.That(wrongPassword.Message, Is.EqualTo("Invalid proof."));

    var impersonated = await Assert.ThrowsAsync<SocketProtocolException>(async () => await ConnectAsync(impostor, Alice("correct horse")));
    Assert.That(impersonated.ErrorCode, Is.EqualTo(SocketProtocolError.Unauthorized));
    Assert.That(impersonated.Message, Is.EqualTo("Invalid server signature."));
  }

  // The client half of a no-auth handshake over a plain TCP connection, returning the server's ready frame.
  static async ValueTask<SocketFrame> RawClientHandshakeAsync(IPEndPoint endpoint)
  {
    using var tcp = new TcpClient();
    await tcp.ConnectAsync(endpoint);
    var stream = tcp.GetStream();
    var reader = new SocketFrameReader(stream, 16 * 1024);
    var writer = new SocketFrameWriter(stream, 16 * 1024);
    await writer.WriteAsync(new SocketFrame
    {
      Kind = SocketMessageKind.Event,
      Service = "socket",
      Operation = "hello",
      Payload = JsonSocketMessageCodec.Shared.Serialize(new SocketHandshakeHello(
          SocketFabricOptions.CurrentProtocolVersion,
          "raw-client",
          Guid.NewGuid().ToString("N")))
    }, CancellationToken.None);

    var challenge = await reader.ReadAsync(CancellationToken.None);
    Assert.That(challenge.Operation, Is.EqualTo("challenge"));
    await writer.WriteAsync(new SocketFrame
    {
      Kind = SocketMessageKind.Event,
      Service = "socket",
      Operation = "proof",
      Value = 4096,
      Payload = JsonSocketMessageCodec.Shared.Serialize(new SocketHandshakeProof(
          SocketFabricOptions.CurrentProtocolVersion,
          "raw-client",
          string.Empty))
    }, CancellationToken.None);

    var ready = await reader.ReadAsync(CancellationToken.None);
    Assert.That(ready.Operation, Is.EqualTo("ready"));
    return ready;
  }

  // Runs the steps every authenticator has with inner, and the completion steps with the delegates when they
  // are set, else with inner's (the interface defaults, for the built-in authenticators). Records each step.
  sealed class CompletionAuthenticator(ISocketAuthenticator inner) : ISocketAuthenticator
  {
    public Func<SocketHandshakeHello, SocketHandshakeChallenge, SocketHandshakeProof, SocketHandshakeCompletion> OnCreateCompletion { get; init; }
    public Func<SocketHandshakeHello, SocketHandshakeChallenge, SocketHandshakeProof, SocketHandshakeCompletion, SocketAuthenticationResult> OnAuthenticateCompletion { get; init; }
    public ConcurrentQueue<string> Steps { get; } = new();

    public ValueTask<SocketHandshakeHello> CreateHelloAsync(
        string localNodeId,
        int protocolVersion,
        CancellationToken cancellationToken)
    {
      Steps.Enqueue("hello");
      return inner.CreateHelloAsync(localNodeId, protocolVersion, cancellationToken);
    }

    public ValueTask<SocketHandshakeChallenge> CreateChallengeAsync(
        string localNodeId,
        SocketHandshakeHello remoteHello,
        CancellationToken cancellationToken)
    {
      Steps.Enqueue("challenge");
      return inner.CreateChallengeAsync(localNodeId, remoteHello, cancellationToken);
    }

    public ValueTask<SocketAuthenticationResult> AuthenticateChallengeAsync(
        SocketHandshakeHello localHello,
        SocketHandshakeChallenge remoteChallenge,
        CancellationToken cancellationToken)
    {
      Steps.Enqueue("authenticate-challenge");
      return inner.AuthenticateChallengeAsync(localHello, remoteChallenge, cancellationToken);
    }

    public ValueTask<SocketHandshakeProof> CreateProofAsync(
        string localNodeId,
        SocketHandshakeHello localHello,
        SocketHandshakeChallenge remoteChallenge,
        CancellationToken cancellationToken)
    {
      Steps.Enqueue("proof");
      return inner.CreateProofAsync(localNodeId, localHello, remoteChallenge, cancellationToken);
    }

    public ValueTask<SocketAuthenticationResult> AuthenticateProofAsync(
        SocketHandshakeHello remoteHello,
        SocketHandshakeChallenge localChallenge,
        SocketHandshakeProof remoteProof,
        CancellationToken cancellationToken)
    {
      Steps.Enqueue("authenticate-proof");
      return inner.AuthenticateProofAsync(remoteHello, localChallenge, remoteProof, cancellationToken);
    }

    public ValueTask<SocketHandshakeCompletion> CreateCompletionAsync(
        string localNodeId,
        SocketHandshakeHello remoteHello,
        SocketHandshakeChallenge localChallenge,
        SocketHandshakeProof remoteProof,
        CancellationToken cancellationToken)
    {
      Steps.Enqueue("completion");
      return OnCreateCompletion is null
          ? inner.CreateCompletionAsync(localNodeId, remoteHello, localChallenge, remoteProof, cancellationToken)
          : ValueTask.FromResult(OnCreateCompletion(remoteHello, localChallenge, remoteProof));
    }

    public ValueTask<SocketAuthenticationResult> AuthenticateCompletionAsync(
        SocketHandshakeHello localHello,
        SocketHandshakeChallenge remoteChallenge,
        SocketHandshakeProof localProof,
        SocketHandshakeCompletion remoteCompletion,
        CancellationToken cancellationToken)
    {
      Steps.Enqueue("authenticate-completion");
      return OnAuthenticateCompletion is null
          ? inner.AuthenticateCompletionAsync(localHello, remoteChallenge, localProof, remoteCompletion, cancellationToken)
          : ValueTask.FromResult(OnAuthenticateCompletion(localHello, remoteChallenge, localProof, remoteCompletion));
    }
  }

  // What a SCRAM server keeps per user: never the password, nor anything that lets it log in as the user.
  sealed record ScramTestCredentials(byte[] Salt, int Iterations, byte[] StoredKey, byte[] ServerKey)
  {
    public static ScramTestCredentials Create(string password, int iterations = 4096)
    {
      var salt = RandomNumberGenerator.GetBytes(16);
      var salted = ScramTestAuthenticator.SaltedPassword(password, salt, iterations);
      return new ScramTestCredentials(
          salt,
          iterations,
          SHA256.HashData(ScramTestAuthenticator.Hmac(salted, "Client Key")),
          ScramTestAuthenticator.Hmac(salted, "Server Key"));
    }
  }

  // SCRAM-SHA-256 (RFC 5802, RFC 7677) on the handshake: hello = user name and client nonce; challenge = the
  // combined nonce, with the salt and iteration count where the signature goes; proof = the client proof;
  // completion = the server signature, which the server sends only once the client proof has checked out.
  // Without channel binding, SASLprep or name escaping: it checks the message flow, it is no implementation.
  sealed class ScramTestAuthenticator : ISocketAuthenticator
  {
    readonly string Password;
    readonly Func<string, ScramTestCredentials> CredentialsFor;
    readonly bool AcceptAnyProof;

    ScramTestAuthenticator(string password, Func<string, ScramTestCredentials> credentialsFor, bool acceptAnyProof)
    {
      Password = password;
      CredentialsFor = credentialsFor;
      AcceptAnyProof = acceptAnyProof;
    }

    public static ScramTestAuthenticator Client(string password) => new(password, null, false);

    // acceptAnyProof: an impostor that lets any client in, to get the client to connect.
    public static ScramTestAuthenticator Server(Func<string, ScramTestCredentials> credentialsFor, bool acceptAnyProof = false) =>
        new(null, credentialsFor, acceptAnyProof);

    public ValueTask<SocketHandshakeHello> CreateHelloAsync(
        string localNodeId,
        int protocolVersion,
        CancellationToken cancellationToken)
    {
      return ValueTask.FromResult(new SocketHandshakeHello(protocolVersion, localNodeId, NewNonce()));
    }

    public ValueTask<SocketHandshakeChallenge> CreateChallengeAsync(
        string localNodeId,
        SocketHandshakeHello remoteHello,
        CancellationToken cancellationToken)
    {
      // An unknown user gets a salt all the same, so the challenge does not reveal which users exist.
      var credentials = CredentialsFor(remoteHello.NodeId) ?? ScramTestCredentials.Create(NewNonce(), 4096);
      return ValueTask.FromResult(new SocketHandshakeChallenge(
          remoteHello.Version,
          localNodeId,
          remoteHello.Nonce + NewNonce(),
          $"s={Convert.ToBase64String(credentials.Salt)},i={credentials.Iterations.ToString(CultureInfo.InvariantCulture)}"));
    }

    public ValueTask<SocketAuthenticationResult> AuthenticateChallengeAsync(
        SocketHandshakeHello localHello,
        SocketHandshakeChallenge remoteChallenge,
        CancellationToken cancellationToken)
    {
      // The challenge proves nothing about the server yet: the completion does.
      return ValueTask.FromResult(
          remoteChallenge.Nonce.Length > localHello.Nonce.Length
          && remoteChallenge.Nonce.StartsWith(localHello.Nonce, StringComparison.Ordinal)
          && TryParseSalt(remoteChallenge, out _, out _)
              ? SocketAuthenticationResult.Success(remoteChallenge.NodeId)
              : SocketAuthenticationResult.Failed("Invalid challenge."));
    }

    public ValueTask<SocketHandshakeProof> CreateProofAsync(
        string localNodeId,
        SocketHandshakeHello localHello,
        SocketHandshakeChallenge remoteChallenge,
        CancellationToken cancellationToken)
    {
      TryParseSalt(remoteChallenge, out var salt, out var iterations);
      var clientKey = Hmac(SaltedPassword(Password, salt, iterations), "Client Key");
      var clientSignature = Hmac(SHA256.HashData(clientKey), AuthMessage(localHello, remoteChallenge));
      return ValueTask.FromResult(new SocketHandshakeProof(
          localHello.Version,
          localNodeId,
          Convert.ToBase64String(Xor(clientKey, clientSignature))));
    }

    public ValueTask<SocketAuthenticationResult> AuthenticateProofAsync(
        SocketHandshakeHello remoteHello,
        SocketHandshakeChallenge localChallenge,
        SocketHandshakeProof remoteProof,
        CancellationToken cancellationToken)
    {
      if (AcceptAnyProof)
        return ValueTask.FromResult(SocketAuthenticationResult.Success(remoteHello.NodeId));

      var credentials = CredentialsFor(remoteHello.NodeId);
      var proof = new byte[32];
      var ok = credentials is not null
          && remoteProof.NodeId == remoteHello.NodeId
          && Convert.TryFromBase64String(remoteProof.Signature ?? string.Empty, proof, out var length)
          && length == proof.Length
          && CryptographicOperations.FixedTimeEquals(
              SHA256.HashData(Xor(proof, Hmac(credentials.StoredKey, AuthMessage(remoteHello, localChallenge)))),
              credentials.StoredKey);
      return ValueTask.FromResult(ok
          ? SocketAuthenticationResult.Success(remoteHello.NodeId)
          : SocketAuthenticationResult.Failed("Invalid proof."));
    }

    public ValueTask<SocketHandshakeCompletion> CreateCompletionAsync(
        string localNodeId,
        SocketHandshakeHello remoteHello,
        SocketHandshakeChallenge localChallenge,
        SocketHandshakeProof remoteProof,
        CancellationToken cancellationToken)
    {
      var credentials = CredentialsFor(remoteHello.NodeId);
      return ValueTask.FromResult(new SocketHandshakeCompletion(
          localChallenge.Version,
          localNodeId,
          Convert.ToBase64String(Hmac(credentials.ServerKey, AuthMessage(remoteHello, localChallenge)))));
    }

    public ValueTask<SocketAuthenticationResult> AuthenticateCompletionAsync(
        SocketHandshakeHello localHello,
        SocketHandshakeChallenge remoteChallenge,
        SocketHandshakeProof localProof,
        SocketHandshakeCompletion remoteCompletion,
        CancellationToken cancellationToken)
    {
      if (remoteCompletion is null)
        return ValueTask.FromResult(SocketAuthenticationResult.Failed("The server did not prove it knows the password."));

      TryParseSalt(remoteChallenge, out var salt, out var iterations);
      var serverKey = Hmac(SaltedPassword(Password, salt, iterations), "Server Key");
      var expected = Convert.ToBase64String(Hmac(serverKey, AuthMessage(localHello, remoteChallenge)));
      var ok = CryptographicOperations.FixedTimeEquals(
          Encoding.UTF8.GetBytes(expected),
          Encoding.UTF8.GetBytes(remoteCompletion.Signature ?? string.Empty));
      return ValueTask.FromResult(ok
          ? SocketAuthenticationResult.Success(remoteChallenge.NodeId)
          : SocketAuthenticationResult.Failed("Invalid server signature."));
    }

    internal static byte[] SaltedPassword(string password, byte[] salt, int iterations) =>
        Rfc2898DeriveBytes.Pbkdf2(Encoding.UTF8.GetBytes(password), salt, iterations, HashAlgorithmName.SHA256, 32);

    internal static byte[] Hmac(byte[] key, string data) => HMACSHA256.HashData(key, Encoding.UTF8.GetBytes(data));

    // client-first-message-bare, server-first-message and client-final-message-without-proof; "biws" is the
    // GS2 header "n,," (no channel binding) in base64.
    static string AuthMessage(SocketHandshakeHello hello, SocketHandshakeChallenge challenge) =>
        $"n={hello.NodeId},r={hello.Nonce},r={challenge.Nonce},{challenge.Signature},c=biws,r={challenge.Nonce}";

    static bool TryParseSalt(SocketHandshakeChallenge challenge, out byte[] salt, out int iterations)
    {
      salt = null;
      iterations = 0;
      var parts = (challenge.Signature ?? string.Empty).Split(',');
      if (parts.Length != 2 || !parts[0].StartsWith("s=", StringComparison.Ordinal) || !parts[1].StartsWith("i=", StringComparison.Ordinal))
        return false;
      salt = Convert.FromBase64String(parts[0][2..]);
      return int.TryParse(parts[1][2..], NumberStyles.None, CultureInfo.InvariantCulture, out iterations) && iterations > 0;
    }

    static string NewNonce() => Convert.ToBase64String(RandomNumberGenerator.GetBytes(18));

    static byte[] Xor(byte[] left, byte[] right)
    {
      var result = new byte[left.Length];
      for (var i = 0; i < result.Length; i++)
        result[i] = (byte)(left[i] ^ right[i]);
      return result;
    }
  }
}
