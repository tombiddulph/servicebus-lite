namespace ServiceBusLite.Management;

public interface IRoutingPreview
{
    RoutingPreview Preview(SendRequest request, CancellationToken cancellationToken);

    RoutingPreview Preview(SendRequest request, RoutingPreviewOptions options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        return options.Recursive || options.Explain
            ? throw new NotSupportedException("Requested routing preview options are not supported.")
            : Preview(request, cancellationToken);
    }
}

public sealed record RoutingPreviewOptions(
    bool Recursive = false,
    int? MaxDepth = null,
    int? MaxHops = null,
    int? MaxEvaluatedRules = null,
    int? MaxCopies = null,
    bool Explain = false
)
{
    public const int MaxAllowedDepth = 16;
    public const int MaxAllowedHops = 64;
    public const int MaxAllowedEvaluatedRules = 500;
    public const int MaxAllowedCopies = 256;

    internal bool IsDefaultFlat =>
        !Recursive
        && !Explain
        && MaxDepth is null && MaxHops is null && MaxEvaluatedRules is null && MaxCopies is null;
}

public sealed record RoutingPreview(
    DateTimeOffset ObservedAt,
    IReadOnlyList<SubscriptionResult> Subscriptions,
    bool Recursive = false,
    IReadOnlyList<RoutingHop>? Hops = null,
    IReadOnlyList<RoutingDelivery>? FinalDeliveries = null,
    IReadOnlyList<RoutingPreviewIssue>? Issues = null,
    bool Truncated = false,
    string? Note = null,
    IReadOnlyList<ForwardingAnalysisFinding>? Analysis = null,
    bool AnalysisTruncated = false)
{
    public const string DefaultNote =
        "Prediction uses current rules and forwarding settings without publishing messages. " +
        "Rules may change before delivery, and messages published by consumers cannot be predicted.";
}

/// <summary>A static conclusion for one forwarding rule path, independent of the example message.</summary>
public sealed record ForwardingAnalysisFinding(
    string Classification,
    IReadOnlyList<string> Path,
    IReadOnlyList<string> Rules,
    string Detail);

public sealed record SubscriptionResult(
    string Name,
    int Copies,
    IReadOnlyList<RuleResult> Rules,
    string? ForwardTo = null);

public sealed record RuleResult(
    string Name,
    bool ImplicitDefault,
    int? CopyIndex,
    IReadOnlyList<PropertyChange> Changes,
    string? Action = null,
    FilterExplanation? Explanation = null
);

public sealed record FilterExplanation(
    bool? Result,
    IReadOnlyList<FilterComparison> Comparisons,
    bool Truncated,
    string Expression,
    IReadOnlyList<FilterPredicate> Predicates
);

public sealed record FilterPredicate(
    string Kind,
    int Start,
    int End,
    bool? Result,
    IReadOnlyList<FilterPropertyObservation> Properties
);

public sealed record FilterPropertyObservation(string Name, string State);

public sealed record FilterComparison(
    string? LeftProperty,
    string Operator,
    string? RightProperty,
    bool? Result,
    string? Reason
);

public sealed record PropertyChange(string Name, PropertyValue? Before, PropertyValue After);

public sealed record RoutingEntityRef(EntityKind Kind, string Name, string? Topic = null);

public enum RoutingHopOutcome
{
    Delivered,
    Forwarded,
    Routed,
    NoMatch,
    MissingDestination,
    CycleDetected,
    LimitExceeded,
}

public sealed record RoutingHop(
    int Depth,
    RoutingEntityRef From,
    int? SourceCopyIndex,
    string ToName,
    EntityKind? ToKind,
    RoutingHopOutcome Outcome,
    string? ForwardTo = null,
    IReadOnlyList<SubscriptionResult>? Subscriptions = null,
    string? Detail = null,
    IReadOnlyList<RoutingActionOrigin>? ActionOrigins = null
);

public sealed record RoutingActionOrigin(
    string Topic,
    string Subscription,
    string Rule,
    string Action
);

public sealed record RoutingDelivery(
    EntityKind Kind,
    string Name,
    string? Topic,
    int Copies);

public enum RoutingPreviewIssueKind
{
    MissingDestination,
    CycleDetected,
    LimitExceeded,
}

public sealed record RoutingPreviewIssue(
    RoutingPreviewIssueKind Kind,
    RoutingEntityRef Source,
    string Target,
    string Message);
