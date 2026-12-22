using System.Collections;
using Amqp;
using Amqp.Framing;
using Amqp.Listener;
using Amqp.Types;
using BrokerMessage = ServiceBusLite.Broker.Message;
using ServiceBusLite.Broker;

namespace ServiceBusLite;

internal sealed class QueueManagement(MessageQueue queue, bool scheduleOnly = false) : IRequestProcessor
{
    public int Credit => 10;

    public void Process(RequestContext requestContext)
    {
        var request = requestContext.Message;
        var operation = request.ApplicationProperties?["operation"] as string;
        var body = request.Body as Map;
        var properties = new ApplicationProperties();
        properties["statusCode"] = 200;
        Map responseBody;

        try
        {
            if (body is null)
                throw new ArgumentException("Management request body must be an AMQP map.");

            lock (queue.SyncRoot)
            {
                // Existing locks can still be renewed or settled. A status change only
                // prevents new work in the disabled direction.
                responseBody = operation switch
                {
                    "com.microsoft:peek-message" when !scheduleOnly => Peek(body, properties),
                    "com.microsoft:receive-by-sequence-number" when !scheduleOnly =>
                        queue.CanReceive ? ReceiveBySequenceNumber(body, properties) : Disabled(properties),
                    "com.microsoft:schedule-message" when !queue.IsDeadLetterQueue =>
                        queue.CanSend ? Schedule(body) : Disabled(properties),
                    "com.microsoft:cancel-scheduled-message" when !queue.IsDeadLetterQueue =>
                        queue.CanSend ? Cancel(body) : Disabled(properties),
                    "com.microsoft:renew-lock" when !scheduleOnly => RenewLock(body, properties),
                    "com.microsoft:update-disposition" when !scheduleOnly => UpdateDisposition(body, properties),
                    _ => throw new ArgumentException("Unsupported management operation."),
                };
            }
        }
        catch (ObjectDisposedException)
        {
            properties["statusCode"] = 404;
            responseBody = new Map();
        }
        catch (Microsoft.Data.Sqlite.SqliteException exception)
        {
            var error = AmqpStorageError.Create(exception);
            properties["statusCode"] = AmqpStorageError.IsBusy(exception) ? 503 : 500;
            properties["errorCondition"] = error.Condition;
            properties["statusDescription"] = error.Description;
            responseBody = new Map();
        }
        catch (Exception ex) when (ex is AmqpException or ArgumentException or InvalidOperationException or FormatException or OverflowException or KeyNotFoundException or InvalidCastException or InvalidDataException or IndexOutOfRangeException)
        {
            properties["statusCode"] = 400;
            properties["statusDescription"] = "Invalid or unsupported management request.";
            responseBody = new Map();
        }

        var response = new Amqp.Message(responseBody)
        {
            Properties = new Properties(),
            ApplicationProperties = properties,
        };
        // AMQPNetLite's RequestContext.Complete reads Properties.MessageId as a string and
        // corrupts unsigned IDs used by the Java management channel. Preserve the actual
        // AMQP message-id type and complete the request without that string cast.
        if (request.Properties?.GetMessageId() is { } messageId)
            response.Properties.SetCorrelationId(messageId);
        try
        {
            requestContext.ResponseLink.SendMessage(response);
        }
        finally
        {
            request.Dispose();
        }
    }

    private static Map Disabled(ApplicationProperties response)
    {
        var error = AmqpHost.DisabledError();
        response["statusCode"] = 400;
        response["errorCondition"] = error.Condition;
        response["statusDescription"] = error.Description;
        return new Map();
    }

    private Map Peek(Map body, ApplicationProperties response)
    {
        var from = Convert.ToInt64(body["from-sequence-number"]);
        var count = Convert.ToInt32(body["message-count"]);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        var messages = queue.Peek(count, from)
            .Select(message =>
            {
                using var wireMessage = AmqpHost.DecodeDelivery(message, peek: true);
                var encoded = wireMessage.Encode();
                return new Map { ["message"] = encoded.Buffer.AsSpan(encoded.Offset, encoded.Length).ToArray() };
            })
            .ToList();
        if (messages.Count == 0)
            response["statusCode"] = 204;
        return new Map { ["messages"] = messages };
    }

    private Map ReceiveBySequenceNumber(Map body, ApplicationProperties response)
    {
        var sequenceNumbers = ReadCollection(body, "sequence-numbers").Cast<long>().ToArray();
        if (sequenceNumbers.Length == 0)
            throw new ArgumentException("At least one deferred sequence number is required.");

        if (body["receiver-settle-mode"] is not { } settleMode)
            throw new ArgumentException("Missing receiver-settle-mode.");
        var mode = Convert.ToUInt32(settleMode) switch
        {
            0 => ReceiveMode.ReceiveAndDelete,
            1 => ReceiveMode.PeekLock,
            _ => throw new ArgumentException("Invalid receiver-settle-mode.")
        };
        var receivedMessages = queue.RetrieveDeferred(sequenceNumbers, mode);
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
                message["lock-token"] = new Guid(Convert.FromHexString(lockToken));
            return message;
        }).ToList();
        return new Map { ["messages"] = messages };
    }

    private Map UpdateDisposition(Map body, ApplicationProperties response)
    {
        if (body.ContainsKey("properties-to-modify"))
            throw new ArgumentException("Modifying message properties during disposition is not supported.");

        var lockTokens = ReadCollection(body, "lock-tokens").Cast<Guid>().ToArray();
        if (lockTokens.Length != 1)
            throw new ArgumentException("Exactly one lock token is supported.");

        var disposition = body["disposition-status"] as string
            ?? throw new ArgumentException("Missing management disposition-status.");
        var lockToken = Convert.ToHexString(lockTokens[0].ToByteArray());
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
            response["statusCode"] = 410;
            response["statusDescription"] = "Message lock was lost.";
        }
        else if (result == SettlementResult.InvalidState)
        {
            throw new ArgumentException("The message cannot be settled in its current state.");
        }

        return new Map();
    }

    private Map Schedule(Map body)
    {
        var pending = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>();
        foreach (var item in ReadCollection(body, "messages"))
        {
            if (item is not Map message)
                throw new ArgumentException("Scheduled entries must be maps.");
            var payload = Bytes(message["message"]);
            if (payload.Length == 0 || payload.Length > 256 * 1024)
                throw new ArgumentException("Invalid scheduled message payload.");
            var buffer = new ByteBuffer(payload, 0, payload.Length, payload.Length);
            using var decoded = Amqp.Message.Decode(buffer);
            if (buffer.Length != 0 || decoded is null)
                throw new ArgumentException("Invalid scheduled message payload.");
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
        return new Map();
    }

    private Map RenewLock(Map body, ApplicationProperties response)
    {
        var expirations = new List<DateTime>();
        foreach (var token in ReadCollection(body, "lock-tokens"))
        {
            if (token is not Guid guid || queue.RenewLock(Convert.ToHexString(guid.ToByteArray())) is not { } expiration)
            {
                response["statusCode"] = 410;
                response["statusDescription"] = "Message lock was lost.";
                return new Map();
            }
            expirations.Add(expiration.UtcDateTime);
        }
        return new Map { ["expirations"] = expirations.ToArray() };
    }

    private static IEnumerable ReadCollection(Map body, string key) =>
        body[key] is IEnumerable values && values is not string
            ? values
            : throw new ArgumentException($"Missing management collection '{key}'.");

    private static string? OptionalString(Map body, string key) =>
        !body.ContainsKey(key) ? null
            : body[key] as string ?? throw new ArgumentException($"Management field '{key}' must be a string.");

    private static byte[] Bytes(object? value) => value switch
    {
        byte[] bytes => bytes,
        ArraySegment<byte> bytes => bytes.ToArray(),
        _ => throw new ArgumentException("Message payload must be binary."),
    };
}
