using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Security;

/// <summary>
/// Result returned by a CBS token validator. The default value is rejected so
/// validation fails closed.
/// </summary>
internal readonly record struct NativeCbsTokenValidation(bool IsValid)
{
    public static NativeCbsTokenValidation Accepted { get; } = new(true);
    public static NativeCbsTokenValidation Rejected { get; } = new(false);
}

/// <summary>
/// Validates a CBS put-token request for one connection. Implementations must
/// reject malformed or expired credentials and may record any grant for the
/// supplied connection identifier only when returning <see cref="NativeCbsTokenValidation.Accepted"/>.
/// </summary>
internal delegate NativeCbsTokenValidation NativeCbsTokenValidator(
    long connectionId,
    string? tokenType,
    string? audience,
    string? token,
    DateTimeOffset now);

/// <summary>
/// Optional audience lookup run after token validation. It lets the broker return
/// Azure's entity-not-found put-token response for a missing entity audience.
/// </summary>
internal delegate (int StatusCode, string StatusDescription) NativeCbsAudienceValidator(string? audience);

/// <summary>
/// CBS endpoint for <see cref="NativeListenerHooks.Cbs"/>. Request and response
/// links are paired per connection, never across connections. Pending responses
/// are bounded and replies preserve the typed request message-id as the
/// response correlation-id.
/// </summary>
internal sealed class NativeCbsEndpoint : NativeEndpointHook, IDisposable
{
    internal const int MaxPendingResponsesPerConnection = 100;

    private readonly Lock _gate = new();
    private readonly Dictionary<long, ConnectionState> _connections = [];
    private readonly NativeCbsTokenValidator? _validator;
    private readonly NativeCbsAudienceValidator? _audienceValidator;
    private readonly TimeProvider _timeProvider;
    private readonly bool _unsecuredLoopback;
    private int _disposed;

    /// <summary>
    /// Creates a secured CBS endpoint. <paramref name="validator"/> is required;
    /// token requests fail closed when it rejects, throws or returns default.
    /// </summary>
    internal NativeCbsEndpoint(
        NativeCbsTokenValidator validator,
        TimeProvider? timeProvider = null,
        NativeCbsAudienceValidator? audienceValidator = null)
    {
        ArgumentNullException.ThrowIfNull(validator);
        _validator = validator;
        _audienceValidator = audienceValidator;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    private NativeCbsEndpoint(TimeProvider? timeProvider, NativeCbsAudienceValidator? audienceValidator = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _audienceValidator = audienceValidator;
        _unsecuredLoopback = true;
    }

    /// <summary>
    /// Explicitly selects the documented unsecured loopback development mode,
    /// matching the managed host when no validator is configured: valid CBS
    /// put-token traffic is accepted without credential validation. Do not use
    /// this factory when TLS, SAS, identity or any secured configuration is
    /// selected.
    /// </summary>
    internal static NativeCbsEndpoint CreateUnsecuredLoopback(
        TimeProvider? timeProvider = null,
        NativeCbsAudienceValidator? audienceValidator = null) =>
        new(timeProvider, audienceValidator);

    public override void OnAttach(NativeEndpointAttachContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new AmqpException(AmqpErrorCode.ConnectionForced, "The CBS endpoint is disposed.");
        }

        if (context.Kind != NativeLinkKind.Cbs)
        {
            throw new AmqpException(AmqpErrorCode.NotAllowed, "The CBS endpoint only accepts $cbs links.");
        }
    }

    public override void OnLinkOpened(NativeLinkHandle link)
    {
        ArgumentNullException.ThrowIfNull(link);
        bool closeDisposed = false;
        bool closeUnsupported = false;
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                closeDisposed = true;
            }
            else if (link.Kind != NativeLinkKind.Cbs)
            {
                closeUnsupported = true;
            }
            else
            {
                if (!_connections.TryGetValue(link.ConnectionId, out ConnectionState? state))
                {
                    state = new ConnectionState();
                    _connections.Add(link.ConnectionId, state);
                }

                if (link.IsLocalReceiver)
                {
                    state.RequestLinks[link.Id] = link;
                }
                else if (!state.ResponseLinks.Any(existing => ReferenceEquals(existing, link)))
                {
                    state.ResponseLinks.Add(link);
                }

                Pump(state);
            }
        }

        if (closeDisposed)
        {
            link.Close(new AmqpException(AmqpErrorCode.ConnectionForced, "The CBS endpoint is disposed."));
        }
        else if (closeUnsupported)
        {
            link.Close(new AmqpException(AmqpErrorCode.NotAllowed, "The CBS endpoint only accepts $cbs links."));
        }
    }

    public override void OnMessage(NativeLinkHandle link, AmqpMessage message)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentNullException.ThrowIfNull(message);
        bool settled = false;
        try
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                settled = TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.ConnectionForced, "The CBS endpoint is disposed."));
                return;
            }

            if (link.Kind != NativeLinkKind.Cbs || !link.IsLocalReceiver)
            {
                settled = TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.NotAllowed, "CBS requests require a receiver link."));
                return;
            }

            byte[]? requestPayload = null;
            AmqpEnvelope? request = null;
            try
            {
                message.Deserialize(SectionFlag.All);
                requestPayload = AmqpMessageCodec.Encode(message);
                request = AmqpMessageCodec.DecodeEnvelope(requestPayload);
            }
            catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
            {
                // Malformed input receives a non-reflecting error response.
            }

            byte[] responsePayload;
            if (request is null || requestPayload is null)
            {
                responsePayload = AmqpMessageCodec.Encode(new AmqpMessageContent
                {
                    ApplicationProperties = StatusProperties(
                        _unsecuredLoopback ? 202 : 400,
                        _unsecuredLoopback ? "Accepted" : "Bad Request"),
                });
            }
            else
            {
                (int statusCode, string statusDescription) = Validate(request, link.ConnectionId);
                responsePayload = AmqpMessageCodec.EncodeManagementReply(
                    requestPayload,
                    StatusProperties(statusCode, statusDescription),
                    bodyValue: null,
                    includeBody: false);
            }

            QueueOutcome outcome = QueueResponse(link.ConnectionId, responsePayload);
            if (outcome == QueueOutcome.Queued)
            {
                settled = TryAcceptRequest(link, message);
            }
            else if (outcome == QueueOutcome.LimitExceeded)
            {
                settled = TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.ResourceLimitExceeded, "The CBS response queue is full."));
            }
            else
            {
                settled = TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.DetachForced, "The CBS connection is closed."));
            }
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
        {
            if (!settled)
            {
                TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.InternalError, "The CBS request failed."));
            }
        }
        finally
        {
            try
            {
                message.Dispose();
            }
            catch (Exception)
            {
                // The incoming delivery is already closed or disposed.
            }
        }
    }

    public override void OnCredit(NativeLinkHandle link, bool drain)
    {
        ArgumentNullException.ThrowIfNull(link);
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0 || link.IsLocalReceiver)
            {
                return;
            }

            if (_connections.TryGetValue(link.ConnectionId, out ConnectionState? state))
            {
                Pump(state);
            }
        }
    }

    public override void OnClosed(NativeLinkHandle link, Exception? error)
    {
        ArgumentNullException.ThrowIfNull(link);
        lock (_gate)
        {
            if (!_connections.TryGetValue(link.ConnectionId, out ConnectionState? state))
            {
                return;
            }

            if (link.IsLocalReceiver)
            {
                state.RequestLinks.Remove(link.Id);
            }
            else
            {
                state.ResponseLinks.RemoveAll(existing => ReferenceEquals(existing, link));
            }

            if (state.RequestLinks.Count == 0 && state.ResponseLinks.Count == 0)
            {
                _connections.Remove(link.ConnectionId);
                state.Pending.Clear();
            }
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        lock (_gate)
        {
            _connections.Clear();
        }
    }

    private (int StatusCode, string StatusDescription) Validate(AmqpEnvelope request, long connectionId)
    {
        if (_unsecuredLoopback)
        {
            string? audienceName = request.ApplicationProperties is { } props
                ? GetString(props, "name")
                : null;
            return _audienceValidator?.Invoke(audienceName) ?? (202, "Accepted");
        }

        if (request.ApplicationProperties is not { } properties ||
            !string.Equals(GetString(properties, "operation"), "put-token", StringComparison.Ordinal))
        {
            return (400, "Bad Request");
        }

        string? tokenType = GetString(properties, "type");
        string? audience = GetString(properties, "name");
        string? token = ReadToken(request.Body);

        NativeCbsTokenValidation validation;
        try
        {
            validation = _validator!(connectionId, tokenType, audience, token, _timeProvider.GetUtcNow());
        }
        catch (Exception)
        {
            // Never reflect malformed input or callback exceptions.
            return (401, "Unauthorized");
        }

        if (!validation.IsValid)
        {
            return (401, "Unauthorized");
        }

        return _audienceValidator?.Invoke(audience) ?? (202, "Accepted");
    }

    private QueueOutcome QueueResponse(long connectionId, byte[] responsePayload)
    {
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0 ||
                !_connections.TryGetValue(connectionId, out ConnectionState? state))
            {
                return QueueOutcome.Unavailable;
            }

            Pump(state);
            if (state.Pending.Count >= MaxPendingResponsesPerConnection)
            {
                return QueueOutcome.LimitExceeded;
            }

            state.Pending.Enqueue(responsePayload);
            Pump(state);
            return QueueOutcome.Queued;
        }
    }

    // Callers hold _gate so per-connection ordering and link membership are stable.
    private static void Pump(ConnectionState state)
    {
        // Settled sends can report completion inline, re-entering OnCredit
        // before TrySendResponse returns. Only the outer pump owns the head.
        if (state.Pumping)
        {
            return;
        }
        state.Pumping = true;
        try
        {
            while (state.Pending.TryPeek(out var payload) && TrySendResponse(state, payload))
            {
                state.Pending.TryDequeue(out _);
            }
        }
        finally
        {
            state.Pumping = false;
        }
    }

    private static bool TrySendResponse(ConnectionState state, byte[] payload)
    {
        foreach (NativeLinkHandle link in state.ResponseLinks)
        {
            if (!link.IsOpen)
            {
                continue;
            }

            AmqpMessage response = CreateResponseMessage(payload);
            try
            {
                if (link.TrySendDelivery(response))
                {
                    return true;
                }

                response.Dispose();
            }
            catch (Exception exception) when (
                exception is AmqpException or InvalidOperationException or ObjectDisposedException or ArgumentException)
            {
                response.Dispose();
            }
        }

        return false;
    }

    private static AmqpMessage CreateResponseMessage(byte[] payload)
    {
        byte[] owned = (byte[])payload.Clone();
        var stream = new BufferListStream([new ArraySegment<byte>(owned)]);
        return AmqpMessage.CreateAmqpStreamMessage(stream, payloadInitialized: true);
    }

    private static string? GetString(IReadOnlyDictionary<string, object?> properties, string key) =>
        properties.TryGetValue(key, out object? raw) ? raw as string : null;

    private static string? ReadToken(AmqpBody body)
    {
        if (body.Kind == AmqpBodyKind.Data)
        {
            return Encoding.UTF8.GetString(body.DataBytes.Span);
        }

        if (body.Kind != AmqpBodyKind.AmqpValue)
        {
            return null;
        }

        return body.Value switch
        {
            string text => text,
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            ArraySegment<byte> bytes => Encoding.UTF8.GetString(bytes.AsSpan()),
            _ => null,
        };
    }

    private static Dictionary<string, object?> StatusProperties(int statusCode, string statusDescription) =>
        new(StringComparer.Ordinal)
        {
            ["status-code"] = statusCode,
            ["status-description"] = statusDescription,
        };

    private static bool TryAcceptRequest(NativeLinkHandle link, AmqpMessage message)
    {
        try
        {
            link.AcceptMessage(message);
            return true;
        }
        catch (Exception exception) when (
            exception is AmqpException or InvalidOperationException or ObjectDisposedException or ArgumentException)
        {
            return false;
        }
    }

    private static bool TryRejectRequest(NativeLinkHandle link, AmqpMessage message, Exception error)
    {
        try
        {
            link.RejectMessage(message, error);
            return true;
        }
        catch (Exception exception) when (
            exception is AmqpException or InvalidOperationException or ObjectDisposedException or ArgumentException)
        {
            return false;
        }
    }

    private enum QueueOutcome
    {
        Queued,
        LimitExceeded,
        Unavailable,
    }

    private sealed class ConnectionState
    {
        public Dictionary<long, NativeLinkHandle> RequestLinks { get; } = [];
        public List<NativeLinkHandle> ResponseLinks { get; } = [];
        public Queue<byte[]> Pending { get; } = new();
        public bool Pumping { get; set; }
    }
}
