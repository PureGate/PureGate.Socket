using Microsoft.Win32.SafeHandles;
using PureGate.Socket.Linux;
using PureGate.Socket.Serialization;

namespace PureGate.Socket.Protocol;

// Not sealed only for DescriptorRequest, so that requests that carry no descriptors pay nothing for them.
public class SocketRequest(
    long messageId,
    string service,
    string operation,
    ReadOnlyMemory<byte> payload,
    string idempotencyKey = null)
{
  public long MessageId { get; } = messageId;
  public string Service { get; } = service ?? string.Empty;
  public string Operation { get; } = operation ?? string.Empty;
  public ReadOnlyMemory<byte> Payload { get; } = payload;
  public string IdempotencyKey { get; } = idempotencyKey ?? string.Empty;

  /// <summary>
  /// Whether the requester accepts file descriptors in the reply: it sent the request with
  /// <c>RequestWithFileDescriptorsAsync</c>. Reply with <see cref="SocketResponse.SuccessWithFileDescriptors"/>.
  /// </summary>
  public bool AcceptsFileDescriptors => this is DescriptorRequest;

  /// <summary>The number of file descriptors that came with the request and have not been taken.</summary>
  public int FileDescriptorCount => (this as DescriptorRequest)?.Descriptors?.Count ?? 0;

  /// <summary>
  /// Takes the file descriptors that came with the request; the caller owns and disposes them. Any not
  /// taken by the time the handler returns are closed.
  /// </summary>
  public SafeFileHandle[] TakeFileDescriptors() => (this as DescriptorRequest)?.Descriptors?.Take() ?? [];

  public T ReadPayload<T>(ISocketMessageCodec codec)
  {
    return codec.Deserialize<T>(Payload);
  }

  // A request sent with RequestWithFileDescriptorsAsync, with the descriptors that came with it (null for
  // none). Its frame owns them, and closes what is not taken.
  internal static SocketRequest WithFileDescriptors(
      long messageId, string service, string operation, ReadOnlyMemory<byte> payload, UnixFileDescriptorSet descriptors) =>
      new DescriptorRequest(messageId, service, operation, payload, descriptors);

  sealed class DescriptorRequest(
      long messageId, string service, string operation, ReadOnlyMemory<byte> payload, UnixFileDescriptorSet descriptors)
      : SocketRequest(messageId, service, operation, payload)
  {
    public UnixFileDescriptorSet Descriptors { get; } = descriptors;
  }
}
