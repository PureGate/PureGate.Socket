using PureGate.Socket.Protocol;

namespace PureGate.Socket.Security;

public interface ISocketAuthenticator
{
  ValueTask<SocketHandshakeHello> CreateHelloAsync(
      string localNodeId,
      int protocolVersion,
      CancellationToken cancellationToken);

  ValueTask<SocketHandshakeChallenge> CreateChallengeAsync(
      string localNodeId,
      SocketHandshakeHello remoteHello,
      CancellationToken cancellationToken);

  ValueTask<SocketAuthenticationResult> AuthenticateChallengeAsync(
      SocketHandshakeHello localHello,
      SocketHandshakeChallenge remoteChallenge,
      CancellationToken cancellationToken);

  ValueTask<SocketHandshakeProof> CreateProofAsync(
      string localNodeId,
      SocketHandshakeHello localHello,
      SocketHandshakeChallenge remoteChallenge,
      CancellationToken cancellationToken);

  ValueTask<SocketAuthenticationResult> AuthenticateProofAsync(
      SocketHandshakeHello remoteHello,
      SocketHandshakeChallenge localChallenge,
      SocketHandshakeProof remoteProof,
      CancellationToken cancellationToken);

  /// <summary>
  /// Server side: the last message of the handshake, sent to the client with <c>ready</c>. Called only once
  /// the server has accepted the connection (<see cref="AuthenticateProofAsync"/> succeeded and the stream
  /// filter and Unix peer checks passed), so it may carry what must not reach an unauthenticated client, such
  /// as SCRAM's server signature. Null, the default, sends none: <c>ready</c> is then as it was before
  /// completions existed.
  /// </summary>
  ValueTask<SocketHandshakeCompletion> CreateCompletionAsync(
      string localNodeId,
      SocketHandshakeHello remoteHello,
      SocketHandshakeChallenge localChallenge,
      SocketHandshakeProof remoteProof,
      CancellationToken cancellationToken) =>
      ValueTask.FromResult<SocketHandshakeCompletion>(null);

  /// <summary>
  /// Client side: checks the server's completion before the connection counts as established. A failure
  /// closes the connection with <c>unauthorized</c>, like the other handshake failures. remoteCompletion is
  /// null when <c>ready</c> carried none, which is also what a server built before completions existed
  /// sends: an authenticator that needs one must fail then. Only Succeeded and Error of the result are used;
  /// the remote node ID stays the one <see cref="AuthenticateChallengeAsync"/> returned. The default accepts,
  /// so authenticators that do not use completions ignore one.
  /// </summary>
  ValueTask<SocketAuthenticationResult> AuthenticateCompletionAsync(
      SocketHandshakeHello localHello,
      SocketHandshakeChallenge remoteChallenge,
      SocketHandshakeProof localProof,
      SocketHandshakeCompletion remoteCompletion,
      CancellationToken cancellationToken) =>
      ValueTask.FromResult(SocketAuthenticationResult.Success(remoteChallenge?.NodeId));
}
