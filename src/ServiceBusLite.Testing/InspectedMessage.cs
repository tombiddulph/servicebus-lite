using System.Buffers;
using System.Collections.ObjectModel;
using System.Diagnostics.CodeAnalysis;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite.Testing;

/// <summary>Selects the main queue or its dead-letter subqueue for inspection and waits.</summary>
[SuppressMessage("Naming", "CA1711:Identifiers should not have incorrect suffix",
    Justification = "TestSubQueue selects a subqueue, matching the Service Bus domain term.")]
public enum TestSubQueue
{
    Main,
    DeadLetter,
}

/// <summary>Lifecycle state of a message observed through the testing helpers.</summary>
public enum TestMessageState
{
    Active,
    Locked,
    Deferred,
    Scheduled,
    DeadLettered,
}

/// <summary>Convenience aliases for <see cref="TestMessageState"/> values.</summary>
public static class MessageState
{
    public const TestMessageState Active = TestMessageState.Active;
    public const TestMessageState Locked = TestMessageState.Locked;
    public const TestMessageState Deferred = TestMessageState.Deferred;
    public const TestMessageState Scheduled = TestMessageState.Scheduled;
    public const TestMessageState DeadLettered = TestMessageState.DeadLettered;
}

/// <summary>
/// Identifies a queue or a topic subscription. Natural paths such as
/// <c>orders</c> and <c>events/Subscriptions/west</c> convert implicitly, and
/// <c>new TestEntity(topic, subscription)</c> addresses a subscription directly.
/// </summary>
public readonly record struct TestEntity
{
    public TestEntity(string entityPath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(entityPath);
        string trimmed = entityPath.Trim();
        const string marker = "/Subscriptions/";
        int index = trimmed.IndexOf(marker, StringComparison.OrdinalIgnoreCase);
        if (index >= 0)
        {
            string topic = trimmed[..index];
            string subscription = trimmed[(index + marker.Length)..];
            if (string.IsNullOrWhiteSpace(topic) || string.IsNullOrWhiteSpace(subscription) ||
                subscription.Contains('/'))
            {
                throw new ArgumentException(
                    $"Entity path '{entityPath}' must be 'queue', 'topic/Subscriptions/subscription', or 'topic, subscription'.",
                    nameof(entityPath));
            }

            Path = $"{topic}/Subscriptions/{subscription}";
            Topic = topic;
            Subscription = subscription;
            return;
        }

        if (trimmed.EndsWith("/$deadletterqueue", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException(
                "Address dead letters with TestSubQueue.DeadLetter rather than a $deadletterqueue suffix.",
                nameof(entityPath));
        }

        Path = trimmed;
        Topic = null;
        Subscription = null;
    }

    public TestEntity(string topic, string subscription)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentException.ThrowIfNullOrWhiteSpace(subscription);
        string trimmedTopic = topic.Trim();
        string trimmedSubscription = subscription.Trim();
        if (trimmedSubscription.Contains('/'))
        {
            throw new ArgumentException("A subscription name cannot contain '/'.", nameof(subscription));
        }

        Path = $"{trimmedTopic}/Subscriptions/{trimmedSubscription}";
        Topic = trimmedTopic;
        Subscription = trimmedSubscription;
    }

    public string Path { get; }
    public string? Topic { get; }
    public string? Subscription { get; }
    public bool IsSubscription => Subscription is not null;

    public static TestEntity Queue(string name) => new(name);

    public static TestEntity CreateSubscription(string topic, string subscription) => new(topic, subscription);

    public static implicit operator TestEntity(string entityPath) => new(entityPath);

    public override string ToString() => Path;
}

/// <summary>
/// Immutable, non-consuming snapshot of one message stored in a queue or subscription
/// (or its dead-letter subqueue). Inspecting never locks the message or increments delivery count.
/// </summary>
public sealed record InspectedMessage(
    long SequenceNumber,
    string? MessageId,
    string? CorrelationId,
    string? Subject,
    string? ContentType,
    string? SessionId,
    string? ReplyTo,
    string? ReplyToSessionId,
    string? PartitionKey,
    TestMessageState State,
    int DeliveryCount,
    DateTimeOffset EnqueuedTime,
    DateTimeOffset? ScheduledEnqueueTime,
    DateTimeOffset? ExpiresAt,
    string? DeadLetterReason,
    string? DeadLetterErrorDescription,
    string? DeadLetterSource,
    BinaryData Body,
    IReadOnlyDictionary<string, object?> ApplicationProperties);

internal static class MessageInspector
{
    internal static IReadOnlyList<InspectedMessage> ReadQueue(MessageQueue queue)
    {
        var messages = new List<InspectedMessage>();
        long fromSequence = 0;
        while (true)
        {
            QueueSnapshot snapshot = queue.Inspect(
                fromSequenceNumber: fromSequence,
                maxMessages: 100,
                includePayload: true);
            foreach (MessageSnapshot row in snapshot.Messages)
            {
                messages.Add(Convert(row, queue.IsDeadLetterQueue));
            }

            if (snapshot.NextSequenceNumber is not { } next || next <= fromSequence)
            {
                break;
            }

            fromSequence = next;
        }

        return Array.AsReadOnly(messages.ToArray());
    }

    private static InspectedMessage Convert(MessageSnapshot row, bool deadLetterQueue)
    {
        AmqpEnvelope? envelope = null;
        if (row.Payload is { Length: > 0 } payload)
        {
            try
            {
                envelope = AmqpMessageCodec.DecodeEnvelope(payload);
            }
            catch (Exception ex) when (ex is not (OutOfMemoryException or OperationCanceledException))
            {
                envelope = null;
            }
        }

        string? messageId = row.MessageId ?? AmqpMessageCodec.StringIdentifier(envelope?.Properties?.MessageId);
        string? correlationId = row.CorrelationId ?? AmqpMessageCodec.StringIdentifier(envelope?.Properties?.CorrelationId);
        string? subject = row.Subject ?? envelope?.Properties?.Subject;
        string? contentType = row.ContentType ?? envelope?.Properties?.ContentType?.Value;
        string? deadLetterSource = null;
        if (envelope?.MessageAnnotations is { } annotations &&
            annotations.TryGetValue(AmqpMessageCodec.DeadLetterSourceAnnotation, out object? source) &&
            source is string sourceText)
        {
            deadLetterSource = sourceText;
        }

        TestMessageState state = row.State switch
        {
            ServiceBusLite.Broker.MessageState.Active when deadLetterQueue => TestMessageState.DeadLettered,
            ServiceBusLite.Broker.MessageState.Locked => TestMessageState.Locked,
            ServiceBusLite.Broker.MessageState.Deferred => TestMessageState.Deferred,
            ServiceBusLite.Broker.MessageState.Scheduled => TestMessageState.Scheduled,
            _ => TestMessageState.Active,
        };

        return new InspectedMessage(
            row.SequenceNumber,
            messageId,
            correlationId,
            subject,
            contentType,
            envelope?.Properties?.GroupId,
            envelope?.Properties?.ReplyTo,
            envelope?.Properties?.ReplyToGroupId,
            envelope?.PartitionKey,
            state,
            row.DeliveryCount,
            row.EnqueuedTime,
            row.ScheduledFor,
            row.ExpiresAt,
            row.DeadLetterReason,
            row.DeadLetterDescription,
            deadLetterSource,
            ExtractBody(envelope),
            CopyProperties(envelope?.ApplicationProperties, row.DeadLetterReason, row.DeadLetterDescription));
    }

    private static BinaryData ExtractBody(AmqpEnvelope? envelope)
    {
        if (envelope is null)
        {
            return BinaryData.Empty;
        }

        return envelope.Body.Kind switch
        {
            AmqpBodyKind.None => BinaryData.Empty,
            AmqpBodyKind.Data => BinaryData.FromBytes(envelope.Body.DataBytes.ToArray()),
            AmqpBodyKind.AmqpValue => envelope.Body.Value switch
            {
                null => BinaryData.Empty,
                string text => BinaryData.FromString(text),
                byte[] bytes => BinaryData.FromBytes(bytes),
                var value => BinaryData.FromBytes(EncodeValue(value)),
            },
            AmqpBodyKind.AmqpSequence => envelope.Body.Sequences.Count == 0
                ? BinaryData.FromBytes(EncodeValue(new List<object?>()))
                : BinaryData.FromBytes(EncodeValue(envelope.Body.Sequences[^1])),
            _ => BinaryData.Empty,
        };
    }

    private static byte[] EncodeValue(object? value)
    {
        var buffer = new ArrayBufferWriter<byte>(128);
        AmqpEncoder.WriteValue(buffer, value);
        return buffer.WrittenSpan.ToArray();
    }

    private static ReadOnlyDictionary<string, object?> CopyProperties(
        IReadOnlyDictionary<string, object?>? source,
        string? reason,
        string? description)
    {
        var properties = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (source is not null)
        {
            foreach (KeyValuePair<string, object?> property in source)
            {
                properties[property.Key] = property.Value is byte[] bytes ? bytes.ToArray() : property.Value;
            }
        }

        if (reason is not null)
        {
            properties[AmqpMessageCodec.DeadLetterReasonProperty] = reason;
        }

        if (description is not null)
        {
            properties[AmqpMessageCodec.DeadLetterErrorDescriptionProperty] = description;
        }

        return new ReadOnlyDictionary<string, object?>(properties);
    }
}
