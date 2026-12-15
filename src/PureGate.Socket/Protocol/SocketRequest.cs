using Microsoft.Win32.SafeHandles;
using System.Buffers;
using PureGate.Socket.Linux;
using PureGate.Socket.Serialization;

namespace PureGate.Socket.Protocol;

// Descriptor and scoped requests carry their own extra state.
public class SocketRequest(
    long messageId,
    string service,
    string operation,
    ReadOnlyMemory<byte> payload,
    string idempotencyKey = null)
{
  public long MessageId { get; private set; } = messageId;
  public string Service { get; private set; } = service ?? string.Empty;
  public string Operation { get; private set; } = operation ?? string.Empty;
  public ReadOnlyMemory<byte> Payload { get; private set; } = payload;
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

  /// <summary>
  /// Transfers a buffer for this request's successful reply, with the same ownership rules as
  /// <see cref="SocketResponse.SuccessOwned"/>. Return it once from this handler. A scoped
  /// request can reuse the response object, so do not retain it after returning.
  /// </summary>
  public SocketResponse SuccessOwned(IMemoryOwner<byte> owner, int length) =>
      this is Scoped scoped ? scoped.Reply.Set(owner, length) : SocketResponse.SuccessOwned(owner, length);

  internal sealed class Scoped() : SocketRequest(0, null, null, default)
  {
    internal readonly SocketResponse.OwnedResponse Reply = new();

    internal void Set(long id, string service, string operation, ReadOnlyMemory<byte> payload)
    {
      MessageId = id;
      Service = service;
      Operation = operation;
      Payload = payload;
    }
  }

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
