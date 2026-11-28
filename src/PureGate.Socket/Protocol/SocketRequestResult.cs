using PureGate.Socket.Linux;
using PureGate.Socket.Serialization;

namespace PureGate.Socket.Protocol;

// Not sealed only for DescriptorResult, so that results that carry no descriptors pay nothing for them.
public class SocketRequestResult
{
  // The payload arrived compressed; the requester decompresses it on its own thread.
  internal bool PayloadCompressed { get; init; }

  // The descriptors a descriptor reply brought, owned by the SocketDescriptorReply made of this result; null
  // for any other result.
  internal UnixFileDescriptorSet Descriptors => (this as DescriptorResult)?.Received;

  // A descriptor reply's result: always a success, and its payload is never pooled.
  internal static SocketRequestResult WithFileDescriptors(
      ReadOnlyMemory<byte> payload, bool compressed, UnixFileDescriptorSet descriptors) =>
      new DescriptorResult(descriptors) { Succeeded = true, Payload = payload, PayloadCompressed = compressed };

  // A pooled buffer holding Payload, for typed requests only: released by the library once the payload
  // has been deserialized, and never handed to application code.
  object PooledOwner;

  internal object Owner
  {
    init => PooledOwner = value;
  }

  internal void ReleasePooled()
  {
    SocketPayload.ReleaseOwner(Interlocked.Exchange(ref PooledOwner, null));
  }

  public bool Succeeded { get; init; }
  public ReadOnlyMemory<byte> Payload { get; init; }
  public string ErrorCode { get; init; }
  public string ErrorMessage { get; init; }

  public T ReadPayload<T>(ISocketMessageCodec codec)
  {
    return codec.Deserialize<T>(Payload);
  }

  sealed class DescriptorResult(UnixFileDescriptorSet descriptors) : SocketRequestResult
  {
    public UnixFileDescriptorSet Received { get; } = descriptors;
  }
}
