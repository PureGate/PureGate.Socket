using PureGate.Socket.Observability;
using System.Runtime.CompilerServices;
using PureGate.Socket.Framing;
using PureGate.Socket.Protocol;

namespace PureGate.Socket.Transport;

public sealed partial class SocketPeer
{
  // Error handling contract for every dispatch path below:
  // - Cancellation caused by the request's own deadline or a Cancel frame becomes a timeout/cancelled response.
  // - Anything else a handler throws (including an OperationCanceledException it raised itself) becomes a
  //   handler_failed response and is reported to the observer. It never escapes into the worker loop.
  // - Once the connection is closing, nothing is sent and nothing is reported.

  [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
  async ValueTask DispatchRequestAsync(SocketFrame frame)
  {
    var metricsStarted = SocketMetrics.ServerRequestStarted();
    SocketResponse response;
    var slot = Scoped?.Frame == frame ? Scoped : null;
    var active = slot?.Active ?? TakeActiveRequest(frame);
    var requestTimeout = active.Source;
    try
    {
      try
      {
        ObserveRequestStarted(frame);
        var request = slot?.Request ?? (AcceptsDescriptorReply(frame)
            ? SocketRequest.WithFileDescriptors(
                frame.MessageId,
                frame.Service,
                frame.Operation,
                frame.PayloadMemory,
                (frame as DescriptorFrame)?.ReceivedDescriptors)
            : new SocketRequest(
                frame.MessageId,
                frame.Service,
                frame.Operation,
                frame.PayloadMemory,
                frame.IdempotencyKey));
        response = string.IsNullOrEmpty(request.IdempotencyKey)
            ? await HandleRequestAsync(request, requestTimeout.Token)
            : await HandleIdempotentRequestAsync(request, requestTimeout.Token);
      }
      catch (OperationCanceledException) when (requestTimeout.IsCancellationRequested && !Lifetime.IsCancellationRequested)
      {
        response = DeadlineOrCancelled(frame, active);
      }
      catch (Exception) when (Lifetime.IsCancellationRequested)
      {
        return;
      }
      catch (Exception ex)
      {
        response = HandlerFailure(frame.Service, frame.Operation, ex);
      }

      response ??= SocketResponse.Failed(SocketProtocolError.UnsupportedOperation, "Request was not handled.");
      if (response.CarriesFileDescriptors)
      {
        response = await TryWriteDescriptorReplyAsync(frame, response, metricsStarted);
        if (response is null)
          return;
      }

      using var owner = response.TakeOwner();
      // A typed response is serialized here, straight into a pooled buffer. A value the codec cannot
      // serialize fails the request like a handler exception would.
      ReadOnlyMemory<byte> payload;
      SocketPayload owned;
      try
      {
        payload = response.RentPayload(out owned);
      }
      catch (Exception ex)
      {
        response = HandlerFailure(frame.Service, frame.Operation, ex);
        payload = response.RentPayload(out owned);
      }

      SocketMetrics.ServerRequestCompleted(frame.Service, frame.Operation, metricsStarted, response.Succeeded ? null : response.ErrorCode);
      ObserveRequestCompleted(frame, response);
      var reply = SocketFrame.RentOutgoing();
      try
      {
        reply.MessageId = frame.MessageId;
        reply.Kind = SocketMessageKind.Response;
        reply.Ok = response.Succeeded;
        reply.ErrorCode = response.ErrorCode;
        reply.ErrorMessage = response.ErrorMessage;
        await WriteFrameAsync(reply, payload, Lifetime.Token);
      }
      finally
      {
        reply.ReturnOutgoing();
        owned.Dispose();
      }
    }
    finally
    {
      // The scoped slot owns the request until ReleaseFrame, including a failed send.
      if (slot != null)
        slot.Request.Reply.Clear();
      else
      {
        ActiveRequests.TryRemove(frame.MessageId, out _);
        EndActiveRequest(active);
      }
    }
  }

  static SocketResponse DeadlineOrCancelled(SocketFrame frame, ActiveRequest active)
  {
    return frame.DeadlineMs > 0 && !active.CancelledByRemote
        ? SocketResponse.Failed(SocketProtocolError.Timeout, "Request deadline elapsed.")
        : SocketResponse.Failed(SocketProtocolError.Cancelled, "Request was cancelled.");
  }

  // Turns a handler exception into the response the remote peer sees. A SocketProtocolException is a
  // deliberate, wire-safe error, so its code and message are kept. Any other exception is reported to the
  // observer in full and sent as a generic message unless IncludeExceptionDetails is set.
  SocketResponse HandlerFailure(string service, string operation, Exception exception)
  {
    ObserveHandlerFailed(service, operation, exception);
    if (exception is SocketProtocolException protocolException)
      return SocketResponse.Failed(protocolException.ErrorCode, protocolException.Message);

    return SocketResponse.Failed(
        SocketProtocolError.HandlerFailed,
        Options.IncludeExceptionDetails ? exception.Message : "The remote handler failed.");
  }

  [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
  async ValueTask DispatchEventAsync(SocketFrame frame)
  {
    try
    {
      var socketEvent = new SocketEvent(frame.Service, frame.Operation, frame.PayloadMemory);
      if (IsBatchEvent(socketEvent))
      {
        await HandleBatchEventAsync(socketEvent, Lifetime.Token);
        return;
      }

      var authorization = await Options.Authorizer.AuthorizeEventAsync(this, socketEvent, Lifetime.Token);
      if (!authorization.Succeeded)
      {
        if (Options.CloseOnUnauthorizedEvent)
          await CloseAsync(new SocketProtocolException(SocketProtocolError.Unauthorized, authorization.Error));
        return;
      }

      await Handler.HandleEventAsync(
          this,
          socketEvent,
          Lifetime.Token);
      SocketMetrics.EventReceived(frame.Service, frame.Operation);
    }
    catch (Exception) when (Lifetime.IsCancellationRequested)
    {
    }
    catch (Exception ex)
    {
      // Events have no response, so a failing handler is reported and the connection stays open.
      ObserveHandlerFailed(frame.Service, frame.Operation, ex);
    }
  }

  void DispatchResponse(SocketFrame frame)
  {
    // The single reader already looked up the request (see PoolResponsePayload).
    var pending = LookedUpId == frame.MessageId ? LookedUp : null;
    LookedUp = null;
    if (pending is null && !TryFindPending(frame.MessageId, out pending))
      return;

    if (frame is DescriptorFrame { ReceivedDescriptors: { } descriptors } descriptorFrame)
    {
      if (!pending.AcceptsFileDescriptors)
        throw new SocketProtocolException(SocketProtocolError.ProtocolError, "A reply carried file descriptors its request did not accept.");

      // The descriptors move to the result, and SocketDescriptorReply owns them. A descriptor request's
      // payload is never pooled.
      descriptorFrame.TakeReceivedDescriptors();
      var result = SocketRequestResult.WithFileDescriptors(frame.PayloadMemory, frame.IsCompressed, descriptors);
      if (!pending.TrySetResult(frame.MessageId, result))
        descriptors.Dispose();
      return;
    }

    // A pooled payload (typed requests only) moves to the result; the requester releases it.
    var payload = frame.PayloadMemory;
    var owned = frame.PayloadIsPooled ? frame.TakePayload() : SocketPayload.Empty;
    var delivered = pending.TrySetResult(frame.MessageId, new SocketRequestResult
    {
      Succeeded = frame.Ok,
      Payload = payload,
      Owner = owned.OwnerToken,
      PayloadCompressed = frame.IsCompressed,
      ErrorCode = frame.ErrorCode,
      ErrorMessage = frame.ErrorMessage
    });

    // Too late (the request already timed out or was cancelled): nobody will release it.
    if (!delivered)
      owned.Dispose();
  }

  // Reader callback for each response, before its payload is read. Runs on the read loop, which then
  // dispatches that same frame before reading another, so the lookup is kept for DispatchResponse.
  long LookedUpId;
  PendingRequest LookedUp;

  bool PoolResponsePayload(SocketFrame frame)
  {
    if (!TryFindPending(frame.MessageId, out var pending))
      return false;

    LookedUpId = frame.MessageId;
    LookedUp = pending;
    return pending.PooledResponse;
  }

  async ValueTask<SocketResponse> HandleBatchRequestAsync(
      SocketRequest batchRequest,
      CancellationToken cancellationToken)
  {
    var items = SocketBatchCodec.DeserializeItems(batchRequest.Payload.Span);
    var results = new SocketBatchResult[items.Count];
    for (var i = 0; i < items.Count; i++)
    {
      results[i] = string.Equals(batchRequest.Operation, BatchEventRequestOperation, StringComparison.Ordinal)
          ? await HandleBatchEventItemAsync(items[i], cancellationToken)
          : await HandleBatchRequestItemAsync(items[i], cancellationToken);
    }

    return new SocketResponse
    {
      Succeeded = true,
      Payload = SocketBatchCodec.SerializeResults(results)
    };
  }

  [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
  async ValueTask<SocketResponse> HandleRequestAsync(
      SocketRequest request,
      CancellationToken cancellationToken)
  {
    if (IsBatchRequest(request))
      return await HandleBatchRequestAsync(request, cancellationToken);

    var authorization = await Options.Authorizer.AuthorizeRequestAsync(this, request, cancellationToken);
    if (!authorization.Succeeded)
      return SocketResponse.Failed(SocketProtocolError.Unauthorized, authorization.Error);

    return await Handler.HandleRequestAsync(this, request, cancellationToken);
  }

  async ValueTask<SocketResponse> HandleIdempotentRequestAsync(
      SocketRequest request,
      CancellationToken cancellationToken)
  {
    PruneExpiredIdempotentRequests();
    var key = new SocketIdempotencyKey(
        RemoteNodeId,
        request.Service,
        request.Operation,
        request.IdempotencyKey);

    while (true)
    {
      var candidate = new SocketIdempotencyEntry();
      var entry = Options.IdempotencyCache.GetOrAdd(key, candidate);
      if (!ReferenceEquals(entry, candidate))
      {
        try
        {
          return await entry.Task.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
          // The attempt that owned this key was cancelled (typically because its connection dropped)
          // before it produced a response. Its entry is gone, so this attempt takes over.
          continue;
        }
      }

      try
      {
        var response = await HandleRequestAsync(request, cancellationToken)
            ?? SocketResponse.Failed(SocketProtocolError.UnsupportedOperation, "Request was not handled.");
        response = RefuseDescriptorReply(response);
        // Cached and possibly sent more than once, so its bytes are fixed now.
        if (response.TakeOwner() is { } owner)
        {
          using (owner)
            response = new SocketResponse { Succeeded = true, Payload = response.Payload.ToArray() };
        }
        else
          _ = response.Payload;
        candidate.TrySetResult(response);
        return response;
      }
      catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
      {
        Options.IdempotencyCache.Remove(key, candidate);
        candidate.TrySetCanceled();
        throw;
      }
      catch (Exception ex)
      {
        var response = HandlerFailure(request.Service, request.Operation, ex);
        candidate.TrySetResult(response);
        return response;
      }
    }
  }

  async ValueTask<SocketBatchResult> HandleBatchRequestItemAsync(
      SocketBatchItem item,
      CancellationToken cancellationToken)
  {
    try
    {
      if (IsInternalBatch(item.Service, item.Operation))
        return BatchFailed(item.Id, SocketProtocolError.ProtocolError, "Nested batch messages are not supported.");

      var request = new SocketRequest(item.Id, item.Service, item.Operation, item.Payload ?? []);
      var authorization = await Options.Authorizer.AuthorizeRequestAsync(this, request, cancellationToken);
      if (!authorization.Succeeded)
        return BatchFailed(item.Id, SocketProtocolError.Unauthorized, authorization.Error);

      var response = await Handler.HandleRequestAsync(this, request, cancellationToken)
          ?? SocketResponse.Failed(SocketProtocolError.UnsupportedOperation, "Request was not handled.");
      response = RefuseDescriptorReply(response);
      using var owner = response.TakeOwner();
      return new SocketBatchResult(
          item.Id,
          response.Succeeded,
          response.PayloadArray(),
          response.ErrorCode,
          response.ErrorMessage);
    }
    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
    {
      throw;
    }
    catch (Exception ex)
    {
      var failure = HandlerFailure(item.Service, item.Operation, ex);
      return BatchFailed(item.Id, failure.ErrorCode, failure.ErrorMessage);
    }
  }

  async ValueTask HandleBatchEventAsync(
      SocketEvent batchEvent,
      CancellationToken cancellationToken)
  {
    IReadOnlyList<SocketBatchItem> items;
    try
    {
      items = SocketBatchCodec.DeserializeItems(batchEvent.Payload.Span);
    }
    catch (SocketProtocolException ex)
    {
      // A malformed internal envelope is a protocol violation, not a handler failure.
      await CloseAsync(ex);
      return;
    }

    // Only the library's own checks decide whether the connection closes. A handler failure, whatever error
    // code it carries, is reported and the batch continues, exactly as for a single event.
    foreach (var item in items)
    {
      if (IsInternalBatch(item.Service, item.Operation))
      {
        await CloseAsync(new SocketProtocolException(SocketProtocolError.ProtocolError, "Nested batch messages are not supported."));
        return;
      }

      var socketEvent = new SocketEvent(item.Service, item.Operation, item.Payload ?? []);
      var authorization = await Options.Authorizer.AuthorizeEventAsync(this, socketEvent, cancellationToken);
      if (!authorization.Succeeded)
      {
        if (!Options.CloseOnUnauthorizedEvent)
          continue;

        await CloseAsync(new SocketProtocolException(SocketProtocolError.Unauthorized, authorization.Error));
        return;
      }

      try
      {
        await Handler.HandleEventAsync(this, socketEvent, cancellationToken);
      }
      catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
      {
        throw;
      }
      catch (Exception ex)
      {
        ObserveHandlerFailed(item.Service, item.Operation, ex);
      }
    }
  }

  async ValueTask<SocketBatchResult> HandleBatchEventItemAsync(
      SocketBatchItem item,
      CancellationToken cancellationToken)
  {
    try
    {
      if (IsInternalBatch(item.Service, item.Operation))
        return BatchFailed(item.Id, SocketProtocolError.ProtocolError, "Nested batch messages are not supported.");

      var socketEvent = new SocketEvent(item.Service, item.Operation, item.Payload ?? []);
      var authorization = await Options.Authorizer.AuthorizeEventAsync(this, socketEvent, cancellationToken);
      if (!authorization.Succeeded)
        return BatchFailed(item.Id, SocketProtocolError.Unauthorized, authorization.Error);

      await Handler.HandleEventAsync(this, socketEvent, cancellationToken);
      return new SocketBatchResult(item.Id, true, [], null, null);
    }
    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
    {
      throw;
    }
    catch (Exception ex)
    {
      var failure = HandlerFailure(item.Service, item.Operation, ex);
      return BatchFailed(item.Id, failure.ErrorCode, failure.ErrorMessage);
    }
  }

  static SocketBatchResult BatchFailed(int id, string errorCode, string errorMessage)
  {
    return new SocketBatchResult(id, false, [], errorCode, errorMessage);
  }

  static SocketBatchItem[] ValidateBatch(IEnumerable<SocketBatchItem> items)
  {
    var batch = items?.ToArray() ?? [];
    if (batch.Length == 0)
      throw new ArgumentException("Batch must contain at least one item.", nameof(items));

    return batch;
  }

  static bool IsBatchRequest(SocketRequest request)
  {
    return IsInternalBatch(request.Service, request.Operation)
        && (string.Equals(request.Operation, BatchRequestOperation, StringComparison.Ordinal)
            || string.Equals(request.Operation, BatchEventRequestOperation, StringComparison.Ordinal));
  }

  static bool IsBatchEvent(SocketEvent socketEvent)
  {
    return IsInternalBatch(socketEvent.Service, socketEvent.Operation)
        && string.Equals(socketEvent.Operation, BatchEventOperation, StringComparison.Ordinal);
  }

  static bool IsInternalBatch(string service, string operation)
  {
    return string.Equals(service, InternalService, StringComparison.Ordinal)
        && (string.Equals(operation, BatchRequestOperation, StringComparison.Ordinal)
            || string.Equals(operation, BatchEventOperation, StringComparison.Ordinal)
            || string.Equals(operation, BatchEventRequestOperation, StringComparison.Ordinal));
  }
}
