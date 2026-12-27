using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;

namespace ServiceBusLite.Testing;

/// <summary>A synthetic routing input. Only explicitly allowlisted application properties are evaluated.</summary>
public sealed record RoutingContractFixture(
    string? Subject,
    IReadOnlyDictionary<string, object?> ApplicationProperties
);

/// <summary>A count before and after comparison. Negative delta indicates lost copies or matches.</summary>
public sealed record RoutingContractCount(
    string Topic,
    string Name,
    string? Detail,
    int Baseline,
    int Candidate
)
{
    public int Delta => Candidate - Baseline;
}

/// <summary>A value-free forwarding hop, including its outcome and originating copy.</summary>
public sealed record RoutingContractHop(
    int Depth,
    RoutingNodeRef From,
    int? SourceCopyIndex,
    string ToName,
    RoutingNodeKind? ToKind,
    RoutingHopStatus Status,
    string? ForwardTo
);

/// <summary>
/// A value-free comparison of two synthetic inputs against one topology. Results may be incomplete
/// when either traversal is truncated. Names and topology paths can themselves be sensitive.
/// </summary>
public sealed record RoutingContractComparison(
    string Topic,
    IReadOnlyList<RoutingContractCount> Subscriptions,
    IReadOnlyList<RoutingContractCount> MatchedRules,
    IReadOnlyList<RoutingContractCount> Destinations,
    IReadOnlyList<RoutingContractHop> BaselineHops,
    IReadOnlyList<RoutingContractHop> CandidateHops,
    bool BaselineTruncated,
    bool CandidateTruncated
)
{
    /// <summary>False when either traversal was cut short by a preview limit.</summary>
    public bool IsComplete => !BaselineTruncated && !CandidateTruncated;

    /// <summary>Whether the evaluated portions contain different routing outcomes.</summary>
    public bool HasObservedDifferences =>
        Subscriptions.Count != 0
        || MatchedRules.Count != 0
        || Destinations.Count != 0
        || !BaselineHops.SequenceEqual(CandidateHops);

    /// <summary>True for observed differences or an incomplete comparison.</summary>
    public bool HasDifferences => !IsComplete || HasObservedDifferences;

    /// <summary>True only when both traversals completed and their routing outcomes agree.</summary>
    public bool IsMatch => !HasDifferences;

    /// <summary>Exports routing outcomes, never fixture property values or rule actions.</summary>
    public string ToJson(bool indented = false) => RoutingContractExporter.ToJson(this, indented);
}

/// <summary>Opt-in, non-publishing comparison using the broker's recursive routing evaluator.</summary>
public static class RoutingContractComparer
{
    /// <summary>
    /// Compares two fixtures against the same caller-owned topology and SQL options. Do not mutate
    /// the topology or fixtures during this call. Body data is deliberately not considered.
    /// </summary>
    public static RoutingContractComparison Compare(
        RoutingTopologySnapshot topology,
        string topic,
        RoutingContractFixture baseline,
        RoutingContractFixture candidate,
        IEnumerable<string> allowedApplicationProperties,
        SqlOptions? sqlOptions = null,
        RoutingPreviewLimits? limits = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(baseline);
        ArgumentNullException.ThrowIfNull(candidate);
        ArgumentNullException.ThrowIfNull(allowedApplicationProperties);
        var allowlist = new HashSet<string>(allowedApplicationProperties, StringComparer.Ordinal);
        RecursiveRoutingPreview Evaluate(RoutingContractFixture fixture)
        {
            ArgumentNullException.ThrowIfNull(fixture.ApplicationProperties);
            var system = new Dictionary<string, object?>();
            if (fixture.Subject is not null)
            {
                system["Subject"] = fixture.Subject;
                system["Label"] = fixture.Subject;
            }
            var application = fixture
                .ApplicationProperties.Where(pair => allowlist.Contains(pair.Key))
                .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);
            return RoutingTopologyPreview.PreviewTopic(
                topology,
                topic,
                system,
                application,
                sqlOptions,
                limits,
                cancellationToken
            );
        }

        RecursiveRoutingPreview before = Evaluate(baseline);
        RecursiveRoutingPreview after = Evaluate(candidate);
        return new RoutingContractComparison(
            topic,
            Diff(Subscriptions(before), Subscriptions(after)),
            Diff(Rules(before), Rules(after)),
            Diff(Deliveries(before), Deliveries(after)),
            Hops(before),
            Hops(after),
            before.Truncated,
            after.Truncated
        );
    }

    private static IEnumerable<(string Topic, RoutingSubscriptionNode Node)> Nodes(
        RecursiveRoutingPreview preview
    )
    {
        foreach (var node in preview.Subscriptions)
        {
            yield return (preview.TopicName, node);
        }
        foreach (var hop in preview.Hops)
        {
            if (hop.Subscriptions is not null)
            {
                foreach (var node in hop.Subscriptions)
                {
                    yield return (hop.ToName, node);
                }
            }
        }
    }

    private static IEnumerable<(Key Key, int Count)> Subscriptions(
        RecursiveRoutingPreview preview
    ) =>
        Nodes(preview)
            .Select(item =>
                (
                    new Key(item.Topic, item.Node.Preview.SubscriptionName, null),
                    item.Node.Preview.CopyCount
                )
            );

    private static IEnumerable<(Key Key, int Count)> Rules(RecursiveRoutingPreview preview) =>
        Nodes(preview)
            .SelectMany(item =>
                item.Node.Preview.Rules.Where(rule => rule.Matched)
                    .Select(rule =>
                        (new Key(item.Topic, item.Node.Preview.SubscriptionName, rule.Name), 1)
                    )
            );

    private static IEnumerable<(Key Key, int Count)> Deliveries(RecursiveRoutingPreview preview) =>
        preview.FinalDeliveries.Select(delivery =>
            (
                new Key(delivery.Topic ?? "", delivery.Name, delivery.Kind.ToString()),
                delivery.Copies
            )
        );

    private static RoutingContractHop[] Hops(RecursiveRoutingPreview preview) =>
        [
            .. preview.Hops.Select(hop => new RoutingContractHop(
                hop.Depth,
                hop.From,
                hop.SourceCopyIndex,
                hop.ToName,
                hop.ToKind,
                hop.Status,
                hop.ForwardTo
            )),
        ];

    private static RoutingContractCount[] Diff(
        IEnumerable<(Key Key, int Count)> baseline,
        IEnumerable<(Key Key, int Count)> candidate
    )
    {
        static Dictionary<Key, int> Counts(IEnumerable<(Key Key, int Count)> items) =>
            items
                .GroupBy(item => item.Key)
                .ToDictionary(group => group.Key, group => group.Sum(item => item.Count));
        var before = Counts(baseline);
        var after = Counts(candidate);
        return
        [
            .. before
                .Keys.Union(after.Keys)
                .OrderBy(key => key.Topic, StringComparer.Ordinal)
                .ThenBy(key => key.Name, StringComparer.Ordinal)
                .ThenBy(key => key.Detail, StringComparer.Ordinal)
                .Select(key => new RoutingContractCount(
                    key.Topic,
                    key.Name,
                    key.Detail,
                    before.GetValueOrDefault(key),
                    after.GetValueOrDefault(key)
                ))
                .Where(change => change.Baseline != change.Candidate),
        ];
    }

    private sealed record Key(string Topic, string Name, string? Detail);
}
