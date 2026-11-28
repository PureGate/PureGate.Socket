using System.Runtime.InteropServices;
using PureGate.Socket.Framing;
using PureGate.Socket.Linux;
using PureGate.Socket.Observability;
using PureGate.Socket.Protocol;
using PureGate.Socket.Serialization;

namespace PureGate.Socket.Transport;

// Unix file descriptor passing (SocketFabricOptions.EnableUnixFileDescriptors; docs/PROTOCOL.md). A
// descriptor request may carry descriptors and accepts them in its reply. Descriptors ride on the frames
// themselves (DescriptorFrame.SendDescriptors and ReceivedDescriptors) and UnixDescriptorStream moves them beside
// the frames' bytes; otherwise a descriptor request is an ordinary request and response.
public sealed partial class SocketPeer
{
  /// <summary>Whether both ends agreed to pass Unix file descriptors on this connection.</summary>
  public bool SupportsUnixFileDescriptors => DescriptorStream is { Negotiated: true };

  /// <summary>
  /// Sends a request that carries <paramref name="descriptors"/> (at most 15, or none) and accepts file
  /// descriptors in its reply. The handles are borrowed, not duplicated: they may be disposed as soon as
  /// this method returns. The request and its reply must each fit in one frame (MaxFrameSizeBytes); one that
  /// does not fails with payload_too_large. Dispose the reply to close any descriptors it brought that were
  /// not taken. Throws <see cref="NotSupportedException"/> when the connection does not pass descriptors.
  /// </summary>
  public ValueTask<SocketDescriptorReply> RequestWithFileDescriptorsAsync<TRequest>(
      string service,
      string operation,
      TRequest payload,
      ReadOnlySpan<SafeHandle> descriptors,
      CancellationToken cancellationToken = default)
  {
    var borrowed = UnixDescriptorAttachment.Borrow(descriptors, nameof(descriptors));
    return SendTypedDescriptorRequestAsync(service, operation, payload, borrowed, cancellationToken);
  }

  /// <summary>
  /// <see cref="RequestWithFileDescriptorsAsync{TRequest}"/> with a raw payload and a timeout of its own.
  /// </summary>
  public ValueTask<SocketDescriptorReply> RequestWithFileDescriptorsAsync(
      string service,
      string operation,
      byte[] payload,
      ReadOnlySpan<SafeHandle> descriptors,
      TimeSpan timeout,
      CancellationToken cancellationToken = default)
  {
    var borrowed = UnixDescriptorAttachment.Borrow(descriptors, nameof(descriptors));
    return SendDescriptorRequestAsync(service, operation, SocketPayload.Wrap(payload ?? []), borrowed, timeout, cancellationToken);
  }

  // Takes the descriptors over, as SendDescriptorRequestAsync does.
  internal async ValueTask<SocketDescriptorReply> SendTypedDescriptorRequestAsync<TRequest>(
      string service,
      string operation,
      TRequest payload,
      UnixDescriptorAttachment descriptors,
      CancellationToken cancellationToken)
  {
    SocketPayload serialized;
    try
    {
      serialized = SocketPayloadWriter.Serialize(Options.Codec, payload);
    }
    catch
    {
      descriptors?.Release();
      throw;
    }

    try
    {
      return await SendDescriptorRequestAsync(service, operation, serialized, descriptors, Options.RequestTimeout, cancellationToken);
    }
    finally
    {
      serialized.Dispose();
    }
  }

  // Sends a descriptor request. Takes the descriptors over: they are given back once sent, or once the
  // request fails before that. The payload stays the caller's and is no longer read once this completes.
  internal async ValueTask<SocketDescriptorReply> SendDescriptorRequestAsync(
      string service,
      string operation,
      SocketPayload payload,
      UnixDescriptorAttachment descriptors,
      TimeSpan timeout,
      CancellationToken cancellationToken)
  {
    var frame = new DescriptorFrame
    {
      Kind = SocketMessageKind.Request,
      Service = service ?? string.Empty,
      Operation = operation ?? string.Empty,
      Value = SocketWire.DescriptorRequest,
      SendDescriptors = descriptors
    };
    try
    {
      if (!SupportsUnixFileDescriptors)
        throw new NotSupportedException("This connection does not pass Unix file descriptors: both ends must enable them, on a Linux Unix domain socket without a stream filter.");
      if (IsInternalBatch(frame.Service, frame.Operation))
        throw new ArgumentException("Batch operations cannot carry file descriptors.", nameof(operation));

      frame.SetPayload(payload);
      return new SocketDescriptorReply(await RequestFrameAsync(frame, timeout, cancellationToken, pooledResponse: false));
    }
    catch (SocketProtocolException ex) when (ex.ErrorCode == SocketProtocolError.PayloadTooLarge)
    {
      // Too large for one frame, so nothing was sent.
      return new SocketDescriptorReply(new SocketRequestResult { ErrorCode = ex.ErrorCode, ErrorMessage = ex.Message });
    }
    finally
    {
      // Still on the frame when it was never encoded; once it is, the stream gives them back after sending.
      frame.TakeSendDescriptors()?.Release();
    }
  }

  // A request whose sender accepts descriptors in the reply (it may have sent some, too).
  bool AcceptsDescriptorReply(SocketFrame request) =>
      request.Value == SocketWire.DescriptorRequest
      && request.IdempotencyKey.Length == 0
      && SupportsUnixFileDescriptors
      && !IsInternalBatch(request.Service, request.Operation);

  // Sends a reply that carries descriptors and records the request as completed. Returns null once it is
  // sent, or else the error to send instead: the request does not accept descriptors, the descriptors went
  // with an earlier reply already, the payload cannot be serialized, or the reply does not fit in one frame.
  // The descriptors are given back in every case.
  async ValueTask<SocketResponse> TryWriteDescriptorReplyAsync(SocketFrame request, SocketResponse response, long metricsStarted)
  {
    var reply = new DescriptorFrame
    {
      MessageId = request.MessageId,
      Kind = SocketMessageKind.Response,
      Ok = true,
      SendDescriptors = response.TakeFileDescriptors()
    };
    try
    {
      if (reply.SendDescriptors is null)
        return SocketResponse.Failed(SocketProtocolError.HandlerFailed, "A reply's file descriptors can be sent only once.");
      if (!AcceptsDescriptorReply(request))
        return DescriptorReplyNotAccepted();

      ReadOnlyMemory<byte> payload;
      SocketPayload owned;
      try
      {
        payload = response.RentPayload(out owned);
      }
      catch (Exception ex)
      {
        return HandlerFailure(request.Service, request.Operation, ex);
      }

      try
      {
        await WriteFrameAsync(reply, payload, Lifetime.Token);
      }
      catch (SocketProtocolException ex) when (ex.ErrorCode == SocketProtocolError.PayloadTooLarge)
      {
        return SocketResponse.Failed(ex.ErrorCode, ex.Message);
      }
      finally
      {
        owned.Dispose();
      }
    }
    finally
    {
      reply.TakeSendDescriptors()?.Release();
    }

    // Recorded once sent, unlike other replies: until then it could still have turned into an error.
    SocketMetrics.ServerRequestCompleted(request.Service, request.Operation, metricsStarted, null);
    ObserveRequestCompleted(request, response);
    return null;
  }

  // For the requests whose replies cannot carry descriptors (idempotent requests, whose replies are cached
  // and resent, and batch items): an error instead, and the descriptors given back.
  static SocketResponse RefuseDescriptorReply(SocketResponse response)
  {
    if (!response.CarriesFileDescriptors)
      return response;
    response.TakeFileDescriptors()?.Release();
    return DescriptorReplyNotAccepted();
  }

  static SocketResponse DescriptorReplyNotAccepted() =>
      SocketResponse.Failed(
          SocketProtocolError.UnsupportedOperation,
          "The request does not accept file descriptors in its reply; send it with RequestWithFileDescriptorsAsync.");
}
