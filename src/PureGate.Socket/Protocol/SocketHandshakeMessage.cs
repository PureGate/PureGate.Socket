namespace PureGate.Socket.Protocol;

public sealed record SocketHandshakeHello(
    int Version,
    string NodeId,
    string Nonce);

public sealed record SocketHandshakeChallenge(
    int Version,
    string NodeId,
    string Nonce,
    string Signature);

public sealed record SocketHandshakeProof(
    int Version,
    string NodeId,
    string Signature);

// The server's last message, carried on ready once it has accepted the client's proof: its own proof, for
// authenticators where the client authenticates the server last (SCRAM's server signature).
public sealed record SocketHandshakeCompletion(
    int Version,
    string NodeId,
    string Signature);
