namespace ServiceBusLite.Broker;

/// <summary>Counts cover the whole selected queue or DLQ, independent of the page and filter.</summary>
public sealed record QueueCounts(int Active, int Locked, int Deferred, int Scheduled)
{
    public int Total => Active + Locked + Deferred + Scheduled;
}

/// <summary>Resume at NextSequenceNumber (inclusive), or stop when it is null.</summary>
public sealed record QueueSnapshot(
    bool IsDeadLetterQueue, QueueCounts Counts, IReadOnlyList<MessageSnapshot> Messages, long? NextSequenceNumber);

/// <summary>
/// A token-free observation. Payload is a detached encoded envelope, omitted for metadata-only
/// reads and over-budget rows. Text fields are omitted if they alone exceed the budget.
/// </summary>
public sealed record MessageSnapshot(
    long SequenceNumber, MessageState State, int DeliveryCount, DateTimeOffset EnqueuedTime,
    DateTimeOffset? ExpiresAt, DateTimeOffset? LockedUntil, DateTimeOffset? ScheduledFor,
    int PayloadSize, byte[]? Payload, string? MessageId, string? Subject,
    string? DeadLetterReason, string? DeadLetterDescription, string? ContentType = null, string? CorrelationId = null)
{
    internal Guid? PublicationId { get; init; }
    internal Guid? DiagnosticInstanceId { get; init; }
    internal IReadOnlyDictionary<string, string?>? PropertyValues { get; init; }
}
