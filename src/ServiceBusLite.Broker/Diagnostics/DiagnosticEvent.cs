namespace ServiceBusLite.Broker.Diagnostics;

public enum DiagnosticEventKind
{
    Published, Copied, Scheduled, Activated, Cancelled, Delivered, LockRenewed,
    Abandoned, LockExpired, Deferred, DeferredRetrieved, Completed, ReceivedAndDeleted,
    Expired, DeadLettered, Removed, FaultInjected
}

/// <summary>
/// Create once per publish. Reuse for retries; create a distinct child for each routed copy.
/// Public IDs longer than 128 characters are omitted, never used as instance keys.
/// </summary>
public sealed class DiagnosticMessage(string? messageId = null, string? correlationId = null)
{
    public Guid InstanceId { get; } = Guid.NewGuid();
    public Guid? ParentInstanceId { get; private init; }
    public string? MessageId { get; } = messageId is { Length: <= 128 } ? messageId : null;
    public string? CorrelationId { get; } = correlationId is { Length: <= 128 } ? correlationId : null;

    public DiagnosticMessage CreateCopy() => new(MessageId, CorrelationId) { ParentInstanceId = InstanceId };
}

public readonly record struct DiagnosticCursor(Guid BrokerInstanceId, long Position);

/// <summary>DeliveryAttempt is a per-instance attempt number, independent of any settlement token.</summary>
public sealed record DiagnosticEvent(
    DiagnosticCursor Cursor,
    DateTimeOffset TimestampUtc,
    DiagnosticEventKind Kind,
    DiagnosticMessage Message,
    string? EntityPath,
    long? SequenceNumber,
    int? DeliveryAttempt,
    string? RuleName,
    int? CapturedBodyBytes,
    string? FaultType = null,
    string? FaultRuleId = null)
{
    public override string ToString() => $"{Cursor} {Kind}";
}

/// <summary>Inclusive missing positions in the current broker instance.</summary>
public readonly record struct DiagnosticGap(long First, long Last);

public sealed record DiagnosticPage(
    IReadOnlyList<DiagnosticEvent> Events,
    DiagnosticCursor Next,
    DiagnosticGap? Gap,
    bool BrokerChanged,
    bool Enabled);
