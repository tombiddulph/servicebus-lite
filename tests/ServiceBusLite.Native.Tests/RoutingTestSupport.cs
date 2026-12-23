using Microsoft.Azure.Amqp.Encoding;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

internal sealed class ManualTimeProvider(DateTimeOffset now) : TimeProvider
{
    private DateTimeOffset _now = now;

    public override DateTimeOffset GetUtcNow() => _now;

    public void Advance(TimeSpan by) => _now += by;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
        new InactiveTimer();

    private sealed class InactiveTimer : ITimer
    {
        public bool Change(TimeSpan dueTime, TimeSpan period) => true;

        public void Dispose()
        {
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

internal sealed class RoutingFixture : IDisposable
{
    public static readonly DateTimeOffset Origin = new(2026, 3, 2, 12, 0, 0, TimeSpan.Zero);

    public RoutingFixture(
        string configJson,
        string? databasePath = null,
        ManualTimeProvider? clock = null,
        bool registerQueues = true)
    {
        Clock = clock ?? new ManualTimeProvider(Origin);
        Store = new QueueMetadataStore(databasePath);
        Store.SeedQueues(ConfigJsonParser.Parse(configJson), Assert.Fail);
        Registry = new NativeEntityRegistry();
        Routing = databasePath is null
            ? new NativeRouting(Store, Registry, sharedStorage: null, timeProvider: Clock)
            : new NativeRouting(Store, Registry, databasePath, Clock);
        if (!registerQueues)
        {
            return;
        }

        foreach (QueueMetadata metadata in Store.GetAll())
        {
            var queue = new MessageQueue(
                metadata.Name,
                QueueMetadataOptionsMapper.Parse(metadata.DescriptionXml),
                Clock);
            Registry.Register(queue.Name, queue, allowSend: true);
            Routing.ConfigureQueueForwarding(queue);
            Queues[queue.Name] = queue;
        }
    }

    public ManualTimeProvider Clock { get; }

    public QueueMetadataStore Store { get; }

    public NativeEntityRegistry Registry { get; }

    public NativeRouting Routing { get; }

    public Dictionary<string, MessageQueue> Queues { get; } = [with(StringComparer.OrdinalIgnoreCase)];

    public MessageQueue Queue(string name) => Queues[name];

    public void Dispose()
    {
        foreach (MessageQueue queue in Queues.Values)
        {
            queue.Dispose();
        }

        Routing.Dispose();
        Store.Dispose();
    }
}

internal static class RoutingMessages
{
    public const string ScheduledEnqueueTimeKey = "x-opt-scheduled-enqueue-time";
    public const string PartitionKeyKey = "x-opt-partition-key";

    public static byte[] Encode(
        string? messageId = null,
        string? subject = null,
        string? correlationId = null,
        string? contentType = null,
        string? sessionId = null,
        string? partitionKey = null,
        DateTimeOffset? scheduledEnqueueTime = null,
        IReadOnlyDictionary<string, object?>? applicationProperties = null,
        byte[]? body = null,
        uint? ttl = null)
    {
        AmqpAnnotationCollection? annotations = null;
        if (partitionKey is not null || scheduledEnqueueTime is not null)
        {
            var entries = new List<KeyValuePair<object?, object?>>();
            if (partitionKey is not null)
            {
                entries.Add(new(new AmqpSymbol(PartitionKeyKey), partitionKey));
            }

            if (scheduledEnqueueTime is not null)
            {
                entries.Add(new(
                    new AmqpSymbol(ScheduledEnqueueTimeKey),
                    scheduledEnqueueTime.Value.UtcDateTime));
            }

            annotations = new AmqpAnnotationCollection(entries);
        }

        uint mask = 0;
        if (messageId is not null)
        {
            mask |= 1u << 0;
        }

        if (subject is not null)
        {
            mask |= 1u << 3;
        }

        if (correlationId is not null)
        {
            mask |= 1u << 5;
        }

        if (contentType is not null)
        {
            mask |= 1u << 6;
        }

        if (sessionId is not null)
        {
            mask |= 1u << 10;
        }

        AmqpHeader? header = ttl is null ? null : new AmqpHeader { Ttl = ttl.Value };
        AmqpProperties? properties = mask == 0
            ? null
            : new AmqpProperties
            {
                MessageId = messageId,
                Subject = subject,
                CorrelationId = correlationId,
                ContentType = contentType is null ? null : new AmqpSymbol(contentType),
                GroupId = sessionId,
                FieldMask = mask
            };
        return AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = header,
            MessageAnnotations = annotations,
            Properties = properties,
            ApplicationProperties = applicationProperties,
            Body = AmqpBody.FromData([body ?? "body"u8.ToArray()])
        });
    }

    public static byte[] BuildBatch(params byte[][] messages)
    {
        var bytes = new List<byte>();
        foreach (byte[] message in messages)
        {
            bytes.Add(0x00);
            bytes.Add(0x53);
            bytes.Add(0x75);
            if (message.Length <= byte.MaxValue)
            {
                bytes.Add(0xa0);
                bytes.Add((byte)message.Length);
            }
            else
            {
                bytes.Add(0xb0);
                bytes.Add((byte)(message.Length >> 24));
                bytes.Add((byte)(message.Length >> 16));
                bytes.Add((byte)(message.Length >> 8));
                bytes.Add((byte)message.Length);
            }

            bytes.AddRange(message);
        }

        return [.. bytes];
    }

    public static List<ReceivedMessage> Receive(MessageQueue queue, int count)
    {
        var result = new List<ReceivedMessage>(count);
        for (int index = 0; index < count; index++)
        {
            ReceivedMessage? message = queue.Receive(ReceiveMode.ReceiveAndDelete);
            Assert.NotNull(message);
            result.Add(message);
        }

        return result;
    }
}
