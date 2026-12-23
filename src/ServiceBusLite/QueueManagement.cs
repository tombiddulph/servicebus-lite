using System.Collections;
using System.Globalization;
using Amqp;
using Amqp.Framing;
using Amqp.Listener;
using Amqp.Types;
using ServiceBusLite.Broker;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite;

internal sealed class QueueManagement(MessageQueue queue, AmqpHost host, bool scheduleOnly = false) : IRequestProcessor
{
    public int Credit => 10;

    public void Process(RequestContext requestContext)
    {
        var request = requestContext.Message;
        var operation = request.ApplicationProperties?["operation"] as string;
        var properties = new ApplicationProperties();
        properties["statusCode"] = 200;
        Map responseBody;

        try
        {
            if (request.Body is not Map body)
            {
                throw new ArgumentException("Management request body must be an AMQP map.");
            }

            var associatedLink = request.ApplicationProperties?["associated-link-name"] as string;
            var sessionOwner = host.ResolveSessionOwner(requestContext.Link.Session.Connection, associatedLink);
            using var queueScope = host.LockForwardingClosure(queue);
            lock (queue.SyncRoot)
            {
                // Existing locks can still be renewed or settled. A status change only
                // prevents new work in the disabled direction.
                responseBody = operation switch
                {
                    "com.microsoft:peek-message" when !scheduleOnly => Peek(body, properties, sessionOwner),
                    "com.microsoft:receive-by-sequence-number" when !scheduleOnly =>
                        queue.CanReceive ? ReceiveBySequenceNumber(body, properties, sessionOwner) : Disabled(properties),
                    "com.microsoft:schedule-message" when !queue.IsDeadLetterQueue =>
                        queue.CanSend ? Schedule(body) : Disabled(properties),
                    "com.microsoft:cancel-scheduled-message" when !queue.IsDeadLetterQueue =>
                        queue.CanSend ? Cancel(body) : Disabled(properties),
                    "com.microsoft:renew-lock" when !scheduleOnly => RenewLock(body, properties),
                    "com.microsoft:update-disposition" when !scheduleOnly =>
                        UpdateDisposition(body, properties, sessionOwner),
                    "com.microsoft:renew-session-lock" when !scheduleOnly =>
                        RenewSessionLock(body, properties, sessionOwner),
                    "com.microsoft:get-session-state" when !scheduleOnly =>
                        GetSessionState(body, properties, sessionOwner),
                    "com.microsoft:set-session-state" when !scheduleOnly =>
                        SetSessionState(body, properties, sessionOwner),
                    "com.microsoft:get-message-sessions" when !scheduleOnly =>
                        GetMessageSessions(body),
                    _ => throw new ArgumentException("Unsupported management operation."),
                };
            }
        }
        catch (ObjectDisposedException)
        {
            properties["statusCode"] = 404;
            responseBody = [];
        }
        catch (Microsoft.Data.Sqlite.SqliteException exception)
        {
            var error = AmqpStorageError.Create(exception);
            properties["statusCode"] = AmqpStorageError.IsBusy(exception) ? 503 : 500;
            properties["errorCondition"] = error.Condition;
            properties["statusDescription"] = error.Description;
            responseBody = [];
        }
        catch (Exception ex) when (ex is AmqpException or ArgumentException or InvalidOperationException or FormatException or OverflowException or KeyNotFoundException or InvalidCastException or InvalidDataException or IndexOutOfRangeException)
        {
            properties["statusCode"] = 400;
            properties["statusDescription"] = "Invalid or unsupported management request.";
            responseBody = [];
        }

        ManagementResponse.Complete(requestContext, responseBody, properties);
    }

    private static Map Disabled(ApplicationProperties response)
    {
        var error = AmqpHost.DisabledError();
        response["statusCode"] = 400;
        response["errorCondition"] = error.Condition;
        response["statusDescription"] = error.Description;
        return [];
    }

    private Map Peek(Map body, ApplicationProperties response, string? owner)
    {
        var from = Convert.ToInt64(body["from-sequence-number"], CultureInfo.InvariantCulture);
        var count = Convert.ToInt32(body["message-count"], CultureInfo.InvariantCulture);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        var sessionId = ReadSessionId(body);
        if (queue.RequiresSession)
        {
            if (sessionId is null)
            {
                throw new ArgumentException("SessionId is required for session-enabled entities.");
            }

            if (owner is null || !queue.ValidateSessionLock(sessionId, owner))
            {
                return SessionLockLost(properties: response);
            }
        }
        else if (sessionId is not null)
        {
            throw new ArgumentException("SessionId is only valid for session-enabled entities.");
        }
        var messages = queue.PeekForDelivery(count, from, sessionId)
            .Select(message =>
            {
                using var wireMessage = AmqpHost.DecodeDelivery(message, peek: true);
                var encoded = wireMessage.Encode();
                return new Map { ["message"] = encoded.Buffer.AsSpan(encoded.Offset, encoded.Length).ToArray() };
            })
            .ToList();
        if (messages.Count == 0)
        {
            response["statusCode"] = 204;
        }

        return new Map { ["messages"] = messages };
    }

    private Map ReceiveBySequenceNumber(Map body, ApplicationProperties response, string? owner)
    {
        var sequenceNumbers = ReadCollection(body, "sequence-numbers").Cast<long>().ToArray();
        if (sequenceNumbers.Length == 0)
        {
            throw new ArgumentException("At least one deferred sequence number is required.");
        }

        if (body["receiver-settle-mode"] is not { } settleMode)
        {
            throw new ArgumentException("Missing receiver-settle-mode.");
        }

        var mode = Convert.ToUInt32(settleMode, CultureInfo.InvariantCulture) switch
        {
            0 => ReceiveMode.ReceiveAndDelete,
            1 => ReceiveMode.PeekLock,
            _ => throw new ArgumentException("Invalid receiver-settle-mode.")
        };
        var sessionId = ReadSessionId(body);
        IReadOnlyList<ReceivedMessage> receivedMessages;
        if (queue.RequiresSession)
        {
            if (sessionId is null)
            {
                throw new ArgumentException("SessionId is required for session-enabled entities.");
            }

            if (owner is null || !queue.ValidateSessionLock(sessionId, owner))
            {
                return SessionLockLost(properties: response);
            }

            var sessionMessages = queue.RetrieveDeferredSessionForDelivery(sessionId, owner, sequenceNumbers, mode);
            if (sessionMessages is null)
            {
                return SessionLockLost(properties: response);
            }

            receivedMessages = sessionMessages;
        }
        else if (sessionId is not null)
        {
            throw new ArgumentException("SessionId is only valid for session-enabled entities.");
        }
        else
        {
            receivedMessages = queue.RetrieveDeferredForDelivery(sequenceNumbers, mode);
        }
        if (receivedMessages.Count == 0)
        {
            response["statusCode"] = 404;
            response["statusDescription"] = "The deferred message was not found.";
            // The SDK distinguishes a missing message from a missing entity by this condition.
            response["errorCondition"] = new Symbol("com.microsoft:message-not-found");
            return new Map { ["messages"] = new List<Map>() };
        }

        var messages = receivedMessages.Select(received =>
        {
            using var wireMessage = AmqpHost.DecodeDelivery(received);
            var encoded = wireMessage.Encode();
            var message = new Map { ["message"] = encoded.Buffer.AsSpan(encoded.Offset, encoded.Length).ToArray() };
            if (received.LockToken is { } lockToken)
            {
                message["lock-token"] = new Guid(Convert.FromHexString(lockToken));
            }

            return message;
        }).ToList();
        return new Map { ["messages"] = messages };
    }

    private Map UpdateDisposition(Map body, ApplicationProperties response, string? owner)
    {
        if (body.ContainsKey("properties-to-modify"))
        {
            throw new ArgumentException("Modifying message properties during disposition is not supported.");
        }

        var lockTokens = ReadCollection(body, "lock-tokens").Cast<Guid>().ToArray();
        if (lockTokens.Length != 1)
        {
            throw new ArgumentException("Exactly one lock token is supported.");
        }

        var disposition = body["disposition-status"] as string
            ?? throw new ArgumentException("Missing management disposition-status.");
        var lockToken = ToHex(lockTokens[0]);
        var sessionId = ReadSessionId(body);
        if (queue.RequiresSession)
        {
            if (sessionId is null)
            {
                throw new ArgumentException("SessionId is required for session-enabled entities.");
            }

            if (owner is null || !queue.ValidateSessionMessageToken(sessionId, owner, lockToken))
            {
                return SessionLockLost(properties: response);
            }
        }
        else if (sessionId is not null)
        {
            throw new ArgumentException("SessionId is only valid for session-enabled entities.");
        }
        var result = disposition switch
        {
            "completed" => queue.Complete(lockToken),
            "abandoned" => queue.Abandon(lockToken),
            "suspended" => queue.DeadLetter(lockToken,
                OptionalString(body, "deadletter-reason") ?? "DeadLettered",
                OptionalString(body, "deadletter-description")),
            _ => throw new ArgumentException("Unsupported management disposition-status.")
        };

        if (result == SettlementResult.LockLost)
        {
            if (sessionId is not null)
            {
                return SessionLockLost(properties: response);
            }

            response["statusCode"] = 410;
            response["statusDescription"] = "Message lock was lost.";
        }
        else if (result == SettlementResult.InvalidState)
        {
            throw new ArgumentException("The message cannot be settled in its current state.");
        }

        return [];
    }

    private Map Schedule(Map body)
    {
        if (!string.IsNullOrEmpty(queue.Options.ForwardTo))
        {
            throw new ArgumentException("Scheduling messages on a forwarding queue is not supported.");
        }

        var pending = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>();
        foreach (var item in ReadCollection(body, "messages"))
        {
            if (item is not Map message)
            {
                throw new ArgumentException("Scheduled entries must be maps.");
            }

            var payload = Bytes(message["message"]);
            if (payload.Length is 0 or > (256 * 1024))
            {
                throw new ArgumentException("Invalid scheduled message payload.");
            }

            var buffer = new ByteBuffer(payload, 0, payload.Length, payload.Length);
            using var decoded = Amqp.Message.Decode(buffer);
            if (buffer.Length != 0 || decoded is null)
            {
                throw new ArgumentException("Invalid scheduled message payload.");
            }

            if (queue.RequiresSession && string.IsNullOrWhiteSpace(decoded.Properties?.GroupId))
            {
                throw new ArgumentException("SessionId is required when scheduling to a session-enabled entity.");
            }

            var scheduledFor = AmqpHost.ScheduledEnqueueTime(decoded)
                ?? throw new ArgumentException("Scheduled message is missing x-opt-scheduled-enqueue-time.");
            var ttl = !scheduleOnly && decoded.Header is { Ttl: > 0 and < uint.MaxValue } header
                ? TimeSpan.FromMilliseconds(header.Ttl)
                : (TimeSpan?)null;
            pending.Add((queue, AmqpHost.StoredEnvelope(decoded, payload, ttl,
                queue.History is { CaptureBodies: true }), scheduledFor));
        }

        return new Map { ["sequence-numbers"] = MessageQueue.EnqueueBatch(pending) };
    }

    private Map Cancel(Map body)
    {
        var sequenceNumbers = ReadCollection(body, "sequence-numbers").Cast<long>().ToArray();
        queue.CancelScheduledBatch(sequenceNumbers);
        return [];
    }

    private Map RenewSessionLock(Map body, ApplicationProperties response, string? owner)
    {
        var sessionId = RequiredString(body, "session-id");
        if (!queue.RequiresSession || owner is null || queue.RenewSessionLock(sessionId, owner) is not { } expiration)
        {
            return SessionLockLost(properties: response);
        }

        return new Map { ["expiration"] = expiration.UtcDateTime };
    }

    private Map GetSessionState(Map body, ApplicationProperties response, string? owner)
    {
        var sessionId = RequiredString(body, "session-id");
        if (!queue.RequiresSession || owner is null ||
            !queue.TryGetSessionState(sessionId, owner, out var state))
        {
            return SessionLockLost(properties: response);
        }

        var result = new Map
        {
            ["session-state"] = state is null ? null! : state
        };
        return result;
    }

    private Map SetSessionState(Map body, ApplicationProperties response, string? owner)
    {
        var sessionId = RequiredString(body, "session-id");
        var raw = body.ContainsKey("session-state") ? body["session-state"] : null;
        var state = raw switch
        {
            null => null,
            byte[] bytes => bytes,
            System.ArraySegment<byte> segment => [.. segment],
            _ => throw new ArgumentException("Session state must be binary.")
        };
        if (!queue.RequiresSession || owner is null || !queue.TrySetSessionState(sessionId, owner, state))
        {
            return SessionLockLost(properties: response);
        }

        return [];
    }

    private Map GetMessageSessions(Map body)
    {
        var lastUpdated = body["last-updated-time"] switch
        {
            DateTime time => new DateTimeOffset(DateTime.SpecifyKind(time, DateTimeKind.Utc)),
            DateTimeOffset time => time,
            _ => throw new ArgumentException("Missing last-updated-time.")
        };
        var skip = Convert.ToInt32(body["skip"], CultureInfo.InvariantCulture);
        var top = Convert.ToInt32(body["top"], CultureInfo.InvariantCulture);
        var ids = queue.GetMessageSessions(lastUpdated, skip, top);
        return new Map { ["sessions-ids"] = ids.ToArray() };
    }

    private static Map SessionLockLost(ApplicationProperties properties)
    {
        properties["statusCode"] = 410;
        properties["errorCondition"] = new Symbol("com.microsoft:session-lock-lost");
        properties["statusDescription"] = "Session lock was lost.";
        return [];
    }

    private static string RequiredString(Map body, string key) =>
        body[key] as string ?? throw new ArgumentException($"Management field '{key}' must be a string.");

    private static string? ReadSessionId(Map body) =>
        !body.ContainsKey("session-id")
            ? null
            : body["session-id"] as string ?? throw new ArgumentException("Management field 'session-id' must be a string.");

    private Map RenewLock(Map body, ApplicationProperties response)
    {
        if (queue.RequiresSession)
        {
            throw new ArgumentException("Renewing message locks is not supported for session-enabled entities; renew the session lock instead.");
        }

        var expirations = new List<DateTime>();
        foreach (var token in ReadCollection(body, "lock-tokens"))
        {
            if (token is not Guid guid || queue.RenewLock(ToHex(guid)) is not { } expiration)
            {
                response["statusCode"] = 410;
                response["statusDescription"] = "Message lock was lost.";
                return [];
            }
            expirations.Add(expiration.UtcDateTime);
        }
        return new Map { ["expirations"] = expirations.ToArray() };
    }

    private static IEnumerable ReadCollection(Map body, string key) =>
        body[key] is IEnumerable values && values is not string
            ? values
            : throw new ArgumentException($"Missing management collection '{key}'.");

    private static string ToHex(Guid value)
    {
        Span<byte> bytes = stackalloc byte[16];
        _ = value.TryWriteBytes(bytes);
        return Convert.ToHexString(bytes);
    }

    private static string? OptionalString(Map body, string key) =>
        !body.ContainsKey(key) ? null
            : body[key] as string ?? throw new ArgumentException($"Management field '{key}' must be a string.");

    private static byte[] Bytes(object? value) => value switch
    {
        byte[] bytes => bytes,
        ArraySegment<byte> bytes => [.. bytes],
        _ => throw new ArgumentException("Message payload must be binary."),
    };
}
