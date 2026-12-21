using System.Collections;
using Amqp;
using Amqp.Framing;
using Amqp.Listener;
using Amqp.Types;
using BrokerMessage = ServiceBusLite.Broker.Message;
using ServiceBusLite.Broker;

namespace ServiceBusLite;

internal sealed class QueueManagement(MessageQueue queue) : IRequestProcessor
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

            responseBody = operation switch
            {
                "com.microsoft:peek-message" => Peek(body, properties),
                "com.microsoft:schedule-message" => Schedule(body),
                "com.microsoft:cancel-scheduled-message" => Cancel(body),
                "com.microsoft:renew-lock" => RenewLock(body, properties),
                _ => throw new ArgumentException("Unsupported management operation."),
            };
        }
        catch (Exception ex) when (ex is AmqpException or ArgumentException or InvalidOperationException or FormatException or OverflowException or KeyNotFoundException or InvalidCastException or InvalidDataException or IndexOutOfRangeException)
        {
            properties["statusCode"] = 400;
            properties["statusDescription"] = "Invalid or unsupported management request.";
            responseBody = new Map();
        }

        var response = new Amqp.Message(responseBody)
        {
            Properties = new Properties { CorrelationId = request.Properties?.MessageId },
            ApplicationProperties = properties,
        };
        requestContext.Complete(response);
    }

    private Map Peek(Map body, ApplicationProperties response)
    {
        var from = Convert.ToInt64(body["from-sequence-number"]);
        var count = Convert.ToInt32(body["message-count"]);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        var messages = queue.Peek(count, from)
            .Select(message =>
            {
                using var wireMessage = AmqpHost.DecodeDelivery(message);
                var encoded = wireMessage.Encode();
                return new Map { ["message"] = encoded.Buffer.AsSpan(encoded.Offset, encoded.Length).ToArray() };
            })
            .ToList();
        if (messages.Count == 0)
            response["statusCode"] = 204;
        return new Map { ["messages"] = messages };
    }

    private Map Schedule(Map body)
    {
        var pending = new List<(BrokerMessage Message, DateTimeOffset ScheduledFor)>();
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
            var ttl = decoded.Header is { Ttl: > 0 and < uint.MaxValue } header
                ? TimeSpan.FromMilliseconds(header.Ttl)
                : (TimeSpan?)null;
            pending.Add((new BrokerMessage { Payload = payload, TimeToLive = ttl }, scheduledFor));
        }

        return new Map { ["sequence-numbers"] = pending.Select(entry => queue.Schedule(entry.Message, entry.ScheduledFor)).ToArray() };
    }

    private Map Cancel(Map body)
    {
        var sequenceNumbers = ReadCollection(body, "sequence-numbers").Cast<long>().ToArray();
        foreach (var sequenceNumber in sequenceNumbers)
            queue.CancelScheduled(sequenceNumber);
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

    private static byte[] Bytes(object? value) => value switch
    {
        byte[] bytes => bytes,
        ArraySegment<byte> bytes => bytes.ToArray(),
        _ => throw new ArgumentException("Message payload must be binary."),
    };
}
