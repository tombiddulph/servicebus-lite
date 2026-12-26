namespace ServiceBusLite.Testing;

/// <summary>Structured step recorded while a message moved through a test host broker.</summary>
public enum MessageFlowStepKind
{
    Published,
    RuleMatched,
    TopicRuleMatched = RuleMatched,
    Forwarded,
    AutoForwarded = Forwarded,
    DeadLetterForwarded,
    DeadLetterAutoForwarded = DeadLetterForwarded,
    Enqueued,
    Scheduled,
    Activated,
    Received,
    Delivered = Received,
    ReceivedAndDeleted,
    Abandoned,
    Deferred,
    DeferredRetrieved,
    Completed,
    LockRenewed,
    LockExpired,
    Expired,
    DeadLettered,
    DeadLetter = DeadLettered,
    Cancelled,
    Removed,
}

/// <summary>One hop or lifecycle transition in a message flow trace.</summary>
public sealed record MessageFlowStep(
    DateTimeOffset TimestampUtc,
    MessageFlowStepKind Kind,
    Guid FlowId,
    string? MessageId,
    string? CorrelationId,
    string? SourceEntity,
    string? TargetEntity,
    string? Topic,
    string? Subscription,
    string? RuleName,
    string? Action,
    long? SequenceNumber,
    string? Reason,
    string? Detail)
{
    public DateTimeOffset Timestamp => TimestampUtc;
    public string? Entity => TargetEntity ?? SourceEntity;
    public string? Source => SourceEntity;
    public string? Target => TargetEntity;
    public string? SubscriptionName => Subscription;
    public string? Rule => RuleName;
    public string? SqlAction => Action;
    public string? Description => Detail;

    public override string ToString()
    {
        var route = SourceEntity is null ? TargetEntity : TargetEntity is null ? SourceEntity : $"{SourceEntity} -> {TargetEntity}";
        var suffix = Reason is not null ? $" ({Reason})" : string.Empty;
        return $"{Kind}: {route}{suffix}";
    }
}

/// <summary>Recorded path of one message across topic rules, forwarding hops and settlements.</summary>
public sealed record MessageFlowTrace(
    Guid FlowId,
    string? MessageId,
    string? CorrelationId,
    IReadOnlyList<string> MessageIds,
    IReadOnlyList<MessageFlowStep> Steps)
{
    public bool Contains(MessageFlowStepKind kind) => Steps.Any(step => step.Kind == kind);

    public IEnumerable<MessageFlowStep> OfKind(MessageFlowStepKind kind) =>
        Steps.Where(step => step.Kind == kind);

    public IReadOnlyList<MessageFlowStep> Events => Steps;

    public override string ToString() =>
        $"Flow {FlowId} for '{MessageId}' ({Steps.Count} steps): {string.Join(", ", Steps.Select(step => step.Kind))}";
}
