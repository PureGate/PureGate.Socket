using System.Buffers;
using System.Runtime.InteropServices;
using PureGate.Socket.Linux;
using PureGate.Socket.Serialization;

namespace PureGate.Socket.Protocol;

// Only replies carrying descriptors or owning their buffer need additional state.
public class SocketResponse
{
  ReadOnlyMemory<byte> PayloadValue = ReadOnlyMemory<byte>.Empty;
  DeferredPayload Deferred;
  byte[] Materialized;

  public bool Succeeded { get; init; }
  public string ErrorCode { get; init; }
  public string ErrorMessage { get; init; }

  // Made with SuccessWithFileDescriptors and at least one descriptor; stays true once they are handed over.
  internal bool CarriesFileDescriptors => this is DescriptorResponse;

  // A response made with Success(codec, value) is serialized when it is sent, straight into a pooled
  // buffer. Reading Payload first serializes it into an array instead (once).
  public ReadOnlyMemory<byte> Payload
  {
    get => Deferred is null ? PayloadValue : Materialize();
    init
    {
      PayloadValue = value;
      Deferred = null;
    }
  }

  public static SocketResponse Success()
  {
    return new SocketResponse { Succeeded = true };
  }

  /// <summary>
  /// Transfers ownership of the first <paramref name="length"/> bytes of a buffer for one reply.
  /// Return the response from one handler only. The transport disposes the owner once it has
  /// sent or copied the bytes, including when a write fails. The caller must stop using the buffer.
  /// </summary>
  public static SocketResponse SuccessOwned(IMemoryOwner<byte> owner, int length)
  {
    return new OwnedResponse().Set(owner, length);
  }

  internal sealed class OwnedResponse : SocketResponse
  {
    IMemoryOwner<byte> Owner;

    public OwnedResponse() => Succeeded = true;

    public SocketResponse Set(IMemoryOwner<byte> owner, int length)
    {
      ArgumentNullException.ThrowIfNull(owner);
      var payload = owner.Memory[..length];
      if (Owner != null)
        throw new InvalidOperationException("The request already owns a response.");
      PayloadValue = payload;
      Owner = owner;
      return this;
    }

    public IMemoryOwner<byte> Take() => Interlocked.Exchange(ref Owner, null);

    public void Clear()
    {
      PayloadValue = default;
      // The handler may have thrown after transferring the buffer.
      if (Owner != null)
        Take()?.Dispose();
    }
  }

  internal IMemoryOwner<byte> TakeOwner() => (this as OwnedResponse)?.Take();

  // The value is serialized when the response is sent, so it must not change after the handler returns.
  public static SocketResponse Success<T>(ISocketMessageCodec codec, T payload)
  {
    ArgumentNullException.ThrowIfNull(codec);
    return new SocketResponse
    {
      Succeeded = true,
      Deferred = new DeferredPayload<T>(codec, payload)
    };
  }

  /// <summary>
  /// A successful reply that carries file descriptors, for a request whose
  /// <see cref="SocketRequest.AcceptsFileDescriptors"/> is true (any other request gets an
  /// unsupported_operation error instead). At most 15. The handles are borrowed, not duplicated: they may be
  /// disposed as soon as this returns, and their descriptors stay open until the reply has been sent.
  /// </summary>
  public static SocketResponse SuccessWithFileDescriptors(ReadOnlyMemory<byte> payload, ReadOnlySpan<SafeHandle> descriptors)
  {
    var borrowed = UnixDescriptorAttachment.Borrow(descriptors, nameof(descriptors));
    return borrowed is null
        ? new SocketResponse { Succeeded = true, Payload = payload }
        : new DescriptorResponse(borrowed) { Succeeded = true, Payload = payload };
  }

  /// <summary>
  /// <see cref="SuccessWithFileDescriptors(ReadOnlyMemory{byte}, ReadOnlySpan{SafeHandle})"/> with a value
  /// the codec serializes when the reply is sent, so it must not change after the handler returns.
  /// </summary>
  public static SocketResponse SuccessWithFileDescriptors<T>(ISocketMessageCodec codec, T payload, ReadOnlySpan<SafeHandle> descriptors)
  {
    ArgumentNullException.ThrowIfNull(codec);
    var borrowed = UnixDescriptorAttachment.Borrow(descriptors, nameof(descriptors));
    return borrowed is null
        ? new SocketResponse { Succeeded = true, Deferred = new DeferredPayload<T>(codec, payload) }
        : new DescriptorResponse(borrowed) { Succeeded = true, Deferred = new DeferredPayload<T>(codec, payload) };
  }

  // The borrowed descriptors, to the one caller that sends (or refuses) the reply; null after that.
  internal UnixDescriptorAttachment TakeFileDescriptors() => (this as DescriptorResponse)?.Take();

  // A reply made with SuccessWithFileDescriptors, holding the descriptors it borrowed until it is sent.
  sealed class DescriptorResponse(UnixDescriptorAttachment descriptors) : SocketResponse
  {
    UnixDescriptorAttachment Descriptors = descriptors;

    public UnixDescriptorAttachment Take() => Interlocked.Exchange(ref Descriptors, null);
  }

  public static SocketResponse Failed(string errorCode, string errorMessage)
  {
    return new SocketResponse
    {
      Succeeded = false,
      ErrorCode = errorCode ?? SocketProtocolError.HandlerFailed,
      ErrorMessage = errorMessage ?? string.Empty
    };
  }

  // The payload to send. A deferred payload not yet read is serialized into a pooled buffer, returned in
  // owned, which the caller disposes once the frame has been written. Throws what the codec throws.
  internal ReadOnlyMemory<byte> RentPayload(out SocketPayload owned)
  {
    owned = SocketPayload.Empty;
    var deferred = Deferred;
    if (deferred is null)
      return PayloadValue;

    var materialized = Volatile.Read(ref Materialized);
    if (materialized is not null)
      return materialized;

    owned = deferred.Serialize();
    return owned.Memory;
  }

  // The payload as an array: the serialized array itself for a typed response, otherwise a copy.
  internal byte[] PayloadArray()
  {
    var payload = Payload;
    return System.Runtime.InteropServices.MemoryMarshal.TryGetArray(payload, out var segment)
        && segment.Offset == 0
        && segment.Count == segment.Array.Length
        && Deferred is not null
            ? segment.Array
            : payload.ToArray();
  }

  ReadOnlyMemory<byte> Materialize()
  {
    var materialized = Volatile.Read(ref Materialized);
    if (materialized is not null)
      return materialized;

    var bytes = Deferred.SerializeToArray();
    return Interlocked.CompareExchange(ref Materialized, bytes, null) ?? bytes;
  }

  abstract class DeferredPayload
  {
    public abstract SocketPayload Serialize();
    public abstract byte[] SerializeToArray();
  }

  sealed class DeferredPayload<T>(ISocketMessageCodec codec, T value) : DeferredPayload
  {
    public override SocketPayload Serialize()
    {
      return SocketPayloadWriter.Serialize(codec, value);
    }

    public override byte[] SerializeToArray()
    {
      return SocketPayloadWriter.SerializeToArray(codec, value);
    }
  }
}
