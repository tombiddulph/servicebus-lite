using ServiceBusLite.Broker.Diagnostics;

namespace ServiceBusLite.Broker;

/// <summary>How a receive transfers ownership of a message.</summary>
public enum ReceiveMode
{
    /// <summary>Remove the message before returning it; no settlement.</summary>
    ReceiveAndDelete,

    /// <summary>Lock the message and return an exclusive token to settle it with.</summary>
    PeekLock,
}

/// <summary>Lifecycle state a message is in, as observed by a receiver.</summary>
public enum MessageState
{
    Active,
    Locked,
    Deferred,
    Scheduled,
}

/// <summary>Outcome of a lock settlement operation.</summary>
public enum SettlementResult
{
    Success,
    LockLost,
    InvalidState,
}

internal readonly record struct DiagnosticForwardHop(
    string SourceEntityPath,
    string TargetEntityPath,
    string? CopyRule = null,
    bool IsDeadLetter = false,
    DiagnosticMessage? StepIdentity = null,
    DiagnosticHistory? History = null);

/// <summary>
/// A message on its way into a queue. The payload is the opaque encoded AMQP body;
/// system and application properties travel alongside it for routing and filters.
/// </summary>
public sealed class Message
{
    private ReadOnlyMemory<byte> _payloadMemory;

    // Ingress only. A null cache means the canonical payload must be checked.
    // Payload rewrites and storage clones deliberately do not inherit this hint.
    internal sealed record SendSchedule(DateTimeOffset? Time);
    internal SendSchedule? ParsedSchedule { get; init; }
    internal object? ParsedEnvelope { get; init; }
    // When true, UserProperties is an immutable broker-owned dictionary that may be shared across stored copies.
    internal bool SharedUserProperties { get; init; }

    public Message()
    {
    }

    private Message(Message source, bool clonePayload, bool cloneUserProperties)
    {
        _payloadMemory = clonePayload ? source.PayloadMemory.ToArray() : source.PayloadMemory;

        MessageId = source.MessageId;
        ContentType = source.ContentType;
        CorrelationId = source.CorrelationId;
        Subject = source.Subject;
        PartitionKey = source.PartitionKey;
        SessionId = source.SessionId;
        TimeToLive = source.TimeToLive;
        UserProperties = !cloneUserProperties && source.SharedUserProperties
            ? source.UserProperties
            : CloneUserProperties(source.UserProperties);
        SharedUserProperties = !cloneUserProperties && source.SharedUserProperties;
        DeadLetterReason = source.DeadLetterReason;
        DeadLetterDescription = source.DeadLetterDescription;
        FlowId = source.FlowId;
        FlowStarted = source.FlowStarted;
        BranchId = source.BranchId;
    }

    private static Dictionary<string, object?> CloneUserProperties(Dictionary<string, object?> source)
    {
        if (source.Count == 0)
        {
            return [with(StringComparer.Ordinal)];
        }

        var copy = new Dictionary<string, object?>(source.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, object?> property in source)
        {
            copy.Add(property.Key, property.Value is byte[] bytes ? bytes.ToArray() : property.Value);
        }

        return copy;
    }

    public byte[] Payload
    {
        get => _payloadMemory.IsEmpty ? [] : _payloadMemory.ToArray();
        init
        {
            ArgumentNullException.ThrowIfNull(value);
            _payloadMemory = value;
        }
    }

    internal ReadOnlyMemory<byte> PayloadMemory
    {
        get => _payloadMemory;
        init => _payloadMemory = value;
    }

    internal Message Clone(bool clonePayload, bool cloneUserProperties = true) =>
        new(this, clonePayload, cloneUserProperties);

    internal Message WithPayload(ReadOnlyMemory<byte> payload, Dictionary<string, object?> userProperties)
    {
        ArgumentNullException.ThrowIfNull(userProperties);
        return CloneTransient(payload, userProperties, PublishTopic, CopyRule, TopicCopy,
            DiagnosticIdentity, DiagnosticParent, ForwardHops, DuplicateChecks);
    }

    private Message CloneTransient(ReadOnlyMemory<byte> payload, Dictionary<string, object?> userProperties,
        string? publishTopic, string? copyRule, bool topicCopy, DiagnosticMessage? diagnosticIdentity,
        DiagnosticMessage? diagnosticParent, IReadOnlyList<DiagnosticForwardHop> forwardHops,
        IReadOnlyList<DuplicateCheck> duplicateChecks) => new()
    {
        PayloadMemory = payload,
        MessageId = MessageId,
        ContentType = ContentType,
        CorrelationId = CorrelationId,
        Subject = Subject,
        PartitionKey = PartitionKey,
        SessionId = SessionId,
        TimeToLive = TimeToLive,
        UserProperties = userProperties,
        SharedUserProperties = ReferenceEquals(userProperties, UserProperties) && SharedUserProperties,
        PublishTopic = publishTopic,
        CopyRule = copyRule,
        TopicCopy = topicCopy,
        DiagnosticBody = DiagnosticBody,
        DiagnosticIdentity = diagnosticIdentity,
        DiagnosticParent = diagnosticParent,
        ForwardedThrough = ForwardedThrough,
        ForwardHops = forwardHops,
        DuplicateChecks = duplicateChecks,
        DeadLetterReason = DeadLetterReason,
        DeadLetterDescription = DeadLetterDescription,
        FlowId = FlowId,
        FlowStarted = FlowStarted,
        BranchId = BranchId,
    };

    public string? MessageId { get; init; }
    public string? ContentType { get; init; }
    public string? CorrelationId { get; init; }
    public string? Subject { get; init; }
    public string? PartitionKey { get; init; }
    public string? SessionId { get; init; }

    /// <summary>Message-level TTL. <c>null</c> falls back to the queue default.</summary>
    public TimeSpan? TimeToLive { get; init; }

    public Dictionary<string, object?> UserProperties { get; init; } = [];

    // Transient inputs, never cloned into a queue entry or persisted.
    internal string? PublishTopic { get; init; }
    internal bool DiagnosticUnmatched { get; set; }
    internal string? CopyRule { get; init; }
    internal bool TopicCopy { get; init; }
    internal byte[]? DiagnosticBody { get; init; }
    internal DiagnosticMessage? DiagnosticIdentity { get; init; }
    internal DiagnosticMessage? DiagnosticParent { get; init; }
    // Keep the actual generations through pre-expanded management and transactional sends.
    // Like duplicate checks, this path belongs to the batch, never to a stored entry.
    internal sealed record ForwardingSource(MessageQueue Queue, ForwardingSource? Previous);
    internal ForwardingSource? ForwardedThrough { get; set; }

    internal Message WithForwardingSource(MessageQueue source)
    {
        var copy = (Message)MemberwiseClone();
        copy.ForwardedThrough = new ForwardingSource(source, ForwardedThrough);
        return copy;
    }

    internal IReadOnlyList<DiagnosticForwardHop> ForwardHops { get; init; } = [];
    internal IReadOnlyList<DuplicateCheck> DuplicateChecks { get; init; } = [];

    internal Message WithDiagnosticIdentity(DiagnosticMessage identity) =>
        CloneTransient(PayloadMemory, UserProperties, PublishTopic, CopyRule, TopicCopy,
            identity, DiagnosticParent, ForwardHops, DuplicateChecks);

    internal Message WithForwardHop(DiagnosticForwardHop hop, DiagnosticMessage? diagnosticParent)
    {
        var hops = new DiagnosticForwardHop[ForwardHops.Count + 1];
        for (var index = 0; index < ForwardHops.Count; index++)
        {
            hops[index] = ForwardHops[index];
        }

        hops[^1] = hop;
        return CloneTransient(PayloadMemory, UserProperties, null, null, false,
            null, diagnosticParent, hops, DuplicateChecks);
    }

    internal Message WithDuplicateCheck(DuplicateCheck check)
    {
        if (DuplicateChecks.Any(existing => existing.Context.Key == check.Context.Key))
        {
            return this;
        }

        var checks = new DuplicateCheck[DuplicateChecks.Count + 1];
        for (var index = 0; index < DuplicateChecks.Count; index++)
        {
            checks[index] = DuplicateChecks[index];
        }

        checks[^1] = check;
        return CloneTransient(PayloadMemory, UserProperties, PublishTopic, CopyRule, TopicCopy,
            DiagnosticIdentity, DiagnosticParent, ForwardHops, checks);
    }

    // Set by the dead-letter path so the DLQ can surface the reason.
    internal string? DeadLetterReason { get; set; }
    internal string? DeadLetterDescription { get; set; }

    // In-memory correlation state for optional message flow tracing.
    internal Guid? FlowId { get; set; }
    internal bool FlowStarted { get; set; }
    internal Guid? BranchId { get; set; }
}

/// <summary>Snapshot of a message handed to a receiver, including lock metadata.</summary>
public sealed class ReceivedMessage
{
    internal ReceivedMessage(Message message, long sequenceNumber, int deliveryCount, DateTimeOffset enqueuedTime,
        DateTimeOffset? expiresAt, MessageState state, string? lockToken, DateTimeOffset? lockedUntil)
    {
        Message = message;
        SequenceNumber = sequenceNumber;
        DeliveryCount = deliveryCount;
        EnqueuedTime = enqueuedTime;
        ExpiresAt = expiresAt;
        State = state;
        LockToken = lockToken;
        LockedUntil = lockedUntil;
    }

    internal Message Message { get; }

    public byte[] Payload => Message.Payload;
    internal ReadOnlyMemory<byte> PayloadMemory => Message.PayloadMemory;
    public string? MessageId => Message.MessageId;
    public string? ContentType => Message.ContentType;
    public string? CorrelationId => Message.CorrelationId;
    public string? Subject => Message.Subject;
    public string? PartitionKey => Message.PartitionKey;
    public string? SessionId => Message.SessionId;
    public IReadOnlyDictionary<string, object?> UserProperties => Message.UserProperties;
    public string? DeadLetterReason => Message.DeadLetterReason;
    public string? DeadLetterDescription => Message.DeadLetterDescription;

    public long SequenceNumber { get; }
    public int DeliveryCount { get; }
    public DateTimeOffset EnqueuedTime { get; }
    public DateTimeOffset? ExpiresAt { get; }
    public MessageState State { get; }

    /// <summary>Exclusive settlement token. <c>null</c> for receive-and-delete and peek.</summary>
    public string? LockToken { get; }

    /// <summary>UTC deadline after which the lock is lost. <c>null</c> when not locked.</summary>
    public DateTimeOffset? LockedUntil { get; }
}
