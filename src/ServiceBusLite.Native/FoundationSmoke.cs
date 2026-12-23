using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite.Native;

internal static class FoundationSmoke
{
    private const string QueueName = "foundation-smoke";

    public static void Verify(string databasePath)
    {
        VerifyBrokerAndSqlite(databasePath, VerifyAmqpCodecRoundTrip());
    }

    private static byte[] VerifyAmqpCodecRoundTrip()
    {
        byte[] payload = Encoding.UTF8.GetBytes("servicebus-lite-amqp-foundation-smoke");
        byte[] wire;
        using (var source = AmqpMessage.Create(new Data { Value = new ArraySegment<byte>(payload) }))
        {
            source.Properties.MessageId = "foundation-smoke";
            source.Properties.Subject = "foundation";
            source.Properties.ContentType = "application/octet-stream";
            source.ApplicationProperties = new ApplicationProperties();
            source.ApplicationProperties.Map["foundation"] = "smoke";

            using var wireStream = source.ToStream();
            using var copy = new MemoryStream();
            wireStream.CopyTo(copy);
            wire = copy.ToArray();
        }

        if (wire.Length == 0)
        {
            throw new InvalidOperationException("AMQP codec produced an empty encoded message.");
        }

        using var decoded = AmqpMessage.CreateAmqpStreamMessage(
            new BufferListStream([new ArraySegment<byte>(wire)]),
            payloadInitialized: false);
        decoded.Deserialize(SectionFlag.All);

        if (decoded.Properties?.MessageId?.ToString() != "foundation-smoke" ||
            decoded.Properties.Subject != "foundation" ||
            decoded.Properties.ContentType.Value != "application/octet-stream" ||
            decoded.ApplicationProperties?.Map["foundation"] as string != "smoke")
        {
            throw new InvalidOperationException("AMQP codec round trip did not preserve message properties.");
        }

        Data? body = decoded.DataBody?.FirstOrDefault();
        if (body?.Value is not ArraySegment<byte> decodedPayload || !decodedPayload.AsSpan().SequenceEqual(payload))
        {
            throw new InvalidOperationException("AMQP codec round trip did not preserve the data body.");
        }
        return wire;
    }

    private static void VerifyBrokerAndSqlite(string databasePath, byte[] payload)
    {
        long sequenceNumber;
        using (MessageQueue queue = new(QueueName, databasePath))
        {
            sequenceNumber = queue.Enqueue(AmqpMessageCodec.Decode(payload, AmqpMessageCodec.MessageFormat).Single());
            if (sequenceNumber <= 0)
            {
                throw new InvalidOperationException("Broker queue did not assign a sequence number.");
            }
        }

        using (MessageQueue reopened = new(QueueName, databasePath))
        {
            if (reopened.Count != 1)
            {
                throw new InvalidOperationException("SQLite broker smoke did not reload the persisted message.");
            }

            ReceivedMessage received = reopened.Receive(ReceiveMode.PeekLock)
                ?? throw new InvalidOperationException("SQLite broker smoke could not receive the persisted message.");
            if (received.SequenceNumber != sequenceNumber || !received.Payload.AsSpan().SequenceEqual(payload))
            {
                throw new InvalidOperationException("SQLite broker smoke returned different message content.");
            }

            using var delivery = AmqpMessageCodec.CreateDelivery(received);
            delivery.Deserialize(SectionFlag.All);
            if (delivery.Properties?.MessageId?.ToString() != "foundation-smoke" ||
                delivery.ApplicationProperties?.Map["foundation"] as string != "smoke")
            {
                throw new InvalidOperationException("AMQP delivery lost persisted message properties.");
            }

            string lockToken = received.LockToken
                ?? throw new InvalidOperationException("SQLite broker smoke did not assign a lock token.");
            if (reopened.Complete(lockToken) != SettlementResult.Success)
            {
                throw new InvalidOperationException("SQLite broker smoke could not complete the message.");
            }
        }

        using (MessageQueue verified = new(QueueName, databasePath))
        {
            if (verified.Count != 0)
            {
                throw new InvalidOperationException("SQLite broker smoke left a message after completion.");
            }
        }
    }
}
