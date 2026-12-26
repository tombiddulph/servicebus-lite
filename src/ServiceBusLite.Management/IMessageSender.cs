using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

public interface IMessageSender
{
    Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken);
    Task CancelAsync(MessageKey key, CancellationToken cancellationToken);
}

public sealed record SendRequest(EntityId Destination, ReadOnlyMemory<byte> Body,
    IReadOnlyDictionary<string, PropertyValue>? ApplicationProperties = null,
    string? MessageId = null, string? CorrelationId = null, string? Subject = null,
    string? ContentType = null, string? ReplyTo = null, TimeSpan? TimeToLive = null,
    DateTimeOffset? ScheduledFor = null, string? SessionId = null, string? ReplyToSessionId = null,
    string? PartitionKey = null);

public sealed record SendResult(string MessageId,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    long? SequenceNumber);
