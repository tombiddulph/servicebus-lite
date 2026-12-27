using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Broker.Routing;

public enum RoutingNodeKind
{
    Queue,
    Topic,
    Subscription,
}

public sealed record RoutingNodeRef(RoutingNodeKind Kind, string Name, string? Topic = null);

public enum RoutingHopStatus
{
    Delivered,
    Forwarded,
    Routed,
    NoMatch,
    MissingDestination,
    CycleDetected,
    LimitExceeded,
}

public enum RoutingIssueKind
{
    MissingDestination,
    CycleDetected,
    LimitExceeded,
}

public sealed record RoutingPreviewLimits(
    int MaxDepth = RoutingPreviewLimits.DefaultMaxDepth,
    int MaxHops = RoutingPreviewLimits.DefaultMaxHops,
    int MaxEvaluatedRules = RoutingPreviewLimits.DefaultMaxEvaluatedRules,
    int MaxCopies = RoutingPreviewLimits.DefaultMaxCopies,
    bool Explain = false
)
{
    public const int DefaultMaxDepth = 16;
    public const int DefaultMaxHops = 64;
    public const int DefaultMaxEvaluatedRules = 500;
    public const int DefaultMaxCopies = 256;

    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxDepth, 1, nameof(MaxDepth));
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxHops, 1, nameof(MaxHops));
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxEvaluatedRules, 1, nameof(MaxEvaluatedRules));
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxCopies, 1, nameof(MaxCopies));
    }
}

public sealed record RoutingTopologySnapshot(
    IReadOnlyDictionary<string, TopicConfiguration> Topics,
    IReadOnlyDictionary<string, QueueConfiguration> Queues)
{
    public static RoutingTopologySnapshot FromConfiguration(BrokerConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        var topics = new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase);
        foreach (TopicConfiguration topic in configuration.Topics)
        {
            topics[topic.Name] = topic;
        }

        var queues = new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase);
        foreach (QueueConfiguration queue in configuration.Queues)
        {
            queues[queue.Name] = queue;
        }

        return new RoutingTopologySnapshot(topics, queues);
    }
}

public sealed record RoutingSubscriptionNode(SubscriptionPreview Preview, string? ForwardTo);

public sealed record RoutingActionOrigin(
    string Topic,
    string Subscription,
    string Rule,
    string Action
);

public sealed record RoutingHopPreview(
    int Depth,
    RoutingNodeRef From,
    int? SourceCopyIndex,
    string ToName,
    RoutingNodeKind? ToKind,
    RoutingHopStatus Status,
    string? ForwardTo = null,
    IReadOnlyList<RoutingSubscriptionNode>? Subscriptions = null,
    string? Detail = null,
    IReadOnlyList<RoutingActionOrigin>? ActionOrigins = null);

public sealed record RoutingFinalDelivery(
    RoutingNodeKind Kind,
    string Name,
    string? Topic,
    int Copies);

public sealed record RoutingIssue(
    RoutingIssueKind Kind,
    RoutingNodeRef Source,
    string Target,
    string Message);

public sealed record RecursiveRoutingPreview(
    string TopicName,
    IReadOnlyList<RoutingSubscriptionNode> Subscriptions,
    IReadOnlyList<RoutingHopPreview> Hops,
    IReadOnlyList<RoutingFinalDelivery> FinalDeliveries,
    IReadOnlyList<RoutingIssue> Issues,
    bool Truncated);

/// <summary>
/// Evaluates a synthetic message through chained topics and forwarding destinations without mutating
/// broker state. Evaluates downstream rules against post-action system and application properties,
/// and reports missing destinations, cycles and exceeded traversal limits explicitly.
/// </summary>
public static class RoutingTopologyPreview
{
    public static RecursiveRoutingPreview PreviewTopic(
        RoutingTopologySnapshot topology,
        string topicName,
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties,
        SqlOptions? sqlOptions = null,
        RoutingPreviewLimits? limits = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(topology);
        ArgumentException.ThrowIfNullOrWhiteSpace(topicName);
        ArgumentNullException.ThrowIfNull(systemProperties);
        ArgumentNullException.ThrowIfNull(applicationProperties);

        SqlOptions effectiveSqlOptions = sqlOptions ?? new SqlOptions();
        RoutingPreviewLimits effectiveLimits = limits ?? new RoutingPreviewLimits();
        effectiveLimits.Validate();

        var topics = new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, TopicConfiguration> entry in topology.Topics)
        {
            topics[entry.Key] = entry.Value;
        }

        var queues = new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, QueueConfiguration> entry in topology.Queues)
        {
            queues[entry.Key] = entry.Value;
        }

        if (!topics.TryGetValue(topicName, out TopicConfiguration? rootTopic))
        {
            throw new KeyNotFoundException($"Topic '{topicName}' was not found in the topology snapshot.");
        }

        var state = new TraversalState(topics, queues, effectiveSqlOptions, effectiveLimits, cancellationToken);
        return state.Run(rootTopic, systemProperties, applicationProperties);
    }

    private sealed class TraversalState(
        Dictionary<string, TopicConfiguration> topics,
        Dictionary<string, QueueConfiguration> queues,
        SqlOptions sqlOptions,
        RoutingPreviewLimits limits,
        CancellationToken cancellationToken)
    {
        private readonly List<RoutingHopPreview> _hops = [];
        private readonly List<RoutingIssue> _issues = [];
        private readonly Dictionary<DeliveryKey, DeliveryCounter> _deliveries = [];
        private readonly List<(string Key, string DisplayName)> _ancestors = [];
        private readonly List<RoutingActionOrigin> _actionOrigins = [];
        private int _evaluatedRules;
        private int _totalHops;
        private int _totalCopies;
        private bool _truncated;
        private bool _globalLimitReached;

        public RecursiveRoutingPreview Run(
            TopicConfiguration rootTopic,
            IReadOnlyDictionary<string, object?> systemProperties,
            IReadOnlyDictionary<string, object?> applicationProperties)
        {
            _ancestors.Add((TopicKey(rootTopic.Name), rootTopic.Name));
            try
            {
                (List<RoutingSubscriptionNode> rootSubscriptions, _) =
                    EvaluateTopic(rootTopic, systemProperties, applicationProperties);

                foreach (RoutingSubscriptionNode subNode in rootSubscriptions)
                {
                    if (_globalLimitReached)
                    {
                        break;
                    }

                    DispatchSubscriptionCopies(rootTopic.Name, subNode, depth: 0);
                }

                RoutingFinalDelivery[] finalDeliveries =
                [
                    .. _deliveries.Values
                        .OrderBy(static item => item.Kind)
                        .ThenBy(static item => item.Topic, StringComparer.OrdinalIgnoreCase)
                        .ThenBy(static item => item.Name, StringComparer.OrdinalIgnoreCase)
                        .Select(static item => new RoutingFinalDelivery(item.Kind, item.Name, item.Topic, item.Copies)),
                ];

                return new RecursiveRoutingPreview(
                    rootTopic.Name,
                    rootSubscriptions,
                    _hops,
                    finalDeliveries,
                    _issues,
                    _truncated);
            }
            finally
            {
                _ancestors.RemoveAt(_ancestors.Count - 1);
            }
        }

        private (List<RoutingSubscriptionNode> Subscriptions, bool HitRuleLimit) EvaluateTopic(
            TopicConfiguration topic,
            IReadOnlyDictionary<string, object?> systemProperties,
            IReadOnlyDictionary<string, object?> applicationProperties)
        {
            var results = new List<RoutingSubscriptionNode>(topic.Subscriptions.Count);
            foreach (SubscriptionConfiguration sub in topic.Subscriptions)
            {
                cancellationToken.ThrowIfCancellationRequested();
                int ruleCost = Math.Max(1, sub.Rules.Count);
                if (_evaluatedRules + ruleCost > limits.MaxEvaluatedRules)
                {
                    _truncated = true;
                    _globalLimitReached = true;
                    _issues.Add(new RoutingIssue(
                        RoutingIssueKind.LimitExceeded,
                        new RoutingNodeRef(RoutingNodeKind.Topic, topic.Name),
                        sub.Name,
                        $"Maximum evaluated rules ({limits.MaxEvaluatedRules}) exceeded while evaluating topic '{topic.Name}'."));
                    return (results, true);
                }

                _evaluatedRules += ruleCost;
                SubscriptionPreview preview = SubscriptionRouter.Preview(sub, systemProperties, applicationProperties, sqlOptions,
                    limits.Explain
                );
                string? forwardTo = NormalizeOptionalForward(sub.Properties.ForwardTo);
                results.Add(new RoutingSubscriptionNode(preview, forwardTo));
            }

            return (results, false);
        }

        private void DispatchSubscriptionCopies(string topicName, RoutingSubscriptionNode subNode, int depth)
        {
            if (subNode.Preview.CopyCount == 0)
            {
                return;
            }

            if (subNode.ForwardTo is null)
            {
                RecordSubscriptionDelivery(topicName, subNode.Preview.SubscriptionName, subNode.Preview.CopyCount);
                return;
            }

            var from = new RoutingNodeRef(RoutingNodeKind.Subscription, subNode.Preview.SubscriptionName, topicName);
            for (int copyIndex = 0; copyIndex < subNode.Preview.Copies.Count; copyIndex++)
            {
                if (_globalLimitReached)
                {
                    break;
                }

                RoutedMessage copy = subNode.Preview.Copies[copyIndex];
                RulePreview? action = limits.Explain
                    ? subNode.Preview.Rules.FirstOrDefault(r =>
                        r.CopyIndex == copyIndex && r.ActionExpression is not null
                    )
                    : null;
                if (action is not null)
                {
                    _actionOrigins.Add(
                        new RoutingActionOrigin(
                            topicName,
                            subNode.Preview.SubscriptionName,
                            action.Name,
                            action.ActionExpression!
                        )
                    );
                }
                try
                {
                    FollowForward(from, copyIndex, subNode.ForwardTo, copy.SystemProperties, copy.ApplicationProperties, depth + 1);
                }
                finally
                {
                    if (action is not null)
                    {
                        _actionOrigins.RemoveAt(_actionOrigins.Count - 1);
                    }
                }
            }
        }

        private void FollowForward(
            RoutingNodeRef from,
            int? sourceCopyIndex,
            string rawTarget,
            IReadOnlyDictionary<string, object?> systemProperties,
            IReadOnlyDictionary<string, object?> applicationProperties,
            int depth)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_globalLimitReached)
            {
                return;
            }

            if (_totalHops >= limits.MaxHops)
            {
                _truncated = true;
                _globalLimitReached = true;
                string message = $"Maximum forwarding hops ({limits.MaxHops}) exceeded.";
                _issues.Add(new RoutingIssue(RoutingIssueKind.LimitExceeded, from, rawTarget, message));
                _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, rawTarget, null,
                    RoutingHopStatus.LimitExceeded, Detail: message));
                return;
            }

            _totalHops++;

            if (depth > limits.MaxDepth)
            {
                _truncated = true;
                string message = $"Maximum forwarding depth ({limits.MaxDepth}) exceeded at '{rawTarget}'.";
                _issues.Add(new RoutingIssue(RoutingIssueKind.LimitExceeded, from, rawTarget, message));
                _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, rawTarget, null,
                    RoutingHopStatus.LimitExceeded, Detail: message));
                return;
            }

            string? parsedTarget = ForwardingTarget.Parse(rawTarget, out string? parseError);
            if (parseError is not null || parsedTarget is null)
            {
                string message = $"Forwarding destination '{rawTarget}' is invalid: {parseError ?? "empty target."}";
                _issues.Add(new RoutingIssue(RoutingIssueKind.MissingDestination, from, rawTarget, message));
                _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, rawTarget, null,
                    RoutingHopStatus.MissingDestination, Detail: message));
                return;
            }

            if (queues.TryGetValue(parsedTarget, out QueueConfiguration? queue))
            {
                string queueKey = QueueKey(queue.Name);
                if (TryFindAncestor(queueKey, out int cycleStart))
                {
                    string chain = FormatCycle(cycleStart, queue.Name);
                    string message = $"Forwarding cycle detected: {chain}.";
                    _issues.Add(new RoutingIssue(RoutingIssueKind.CycleDetected, from, queue.Name, message));
                    _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, queue.Name, RoutingNodeKind.Queue,
                        RoutingHopStatus.CycleDetected, Detail: message));
                    return;
                }

                string? queueForwardTo = NormalizeOptionalForward(queue.Properties.ForwardTo);
                if (queueForwardTo is null)
                {
                    if (_totalCopies + 1 > limits.MaxCopies)
                    {
                        _truncated = true;
                        _globalLimitReached = true;
                        string message = $"Maximum routed copies ({limits.MaxCopies}) exceeded at queue '{queue.Name}'.";
                        _issues.Add(new RoutingIssue(RoutingIssueKind.LimitExceeded, from, queue.Name, message));
                        _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, queue.Name, RoutingNodeKind.Queue,
                            RoutingHopStatus.LimitExceeded, Detail: message));
                        return;
                    }

                    AddDelivery(RoutingNodeKind.Queue, queue.Name, null, 1);
                    _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, queue.Name, RoutingNodeKind.Queue,
                        RoutingHopStatus.Delivered));
                    return;
                }

                _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, queue.Name, RoutingNodeKind.Queue,
                    RoutingHopStatus.Forwarded, ForwardTo: queueForwardTo));
                _ancestors.Add((queueKey, queue.Name));
                try
                {
                    FollowForward(new RoutingNodeRef(RoutingNodeKind.Queue, queue.Name), null, queueForwardTo,
                        systemProperties, applicationProperties, depth + 1);
                }
                finally
                {
                    _ancestors.RemoveAt(_ancestors.Count - 1);
                }

                return;
            }

            if (topics.TryGetValue(parsedTarget, out TopicConfiguration? topic))
            {
                string topicKey = TopicKey(topic.Name);
                if (TryFindAncestor(topicKey, out int cycleStart))
                {
                    string chain = FormatCycle(cycleStart, topic.Name);
                    string message = $"Forwarding cycle detected: {chain}.";
                    _issues.Add(new RoutingIssue(RoutingIssueKind.CycleDetected, from, topic.Name, message));
                    _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, topic.Name, RoutingNodeKind.Topic,
                        RoutingHopStatus.CycleDetected, Detail: message));
                    return;
                }

                _ancestors.Add((topicKey, topic.Name));
                try
                {
                    (List<RoutingSubscriptionNode> subNodes, bool hitRuleLimit) =
                        EvaluateTopic(topic, systemProperties, applicationProperties);

                    RoutingHopStatus status;
                    string? detail = null;
                    if (hitRuleLimit)
                    {
                        status = RoutingHopStatus.LimitExceeded;
                        detail = $"Maximum evaluated rules ({limits.MaxEvaluatedRules}) exceeded while evaluating topic '{topic.Name}'.";
                    }
                    else
                    {
                        bool anyMatch = subNodes.Any(static item => item.Preview.CopyCount > 0);
                        status = anyMatch ? RoutingHopStatus.Routed : RoutingHopStatus.NoMatch;
                        if (!anyMatch)
                        {
                            detail = topic.Subscriptions.Count == 0
                                ? $"Topic '{topic.Name}' has no subscriptions."
                                : "No subscription matched this synthetic message; other messages may match.";
                        }
                    }

                    _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, topic.Name, RoutingNodeKind.Topic,
                        status, Subscriptions: subNodes, Detail: detail,
                            ActionOrigins: limits.Explain ? [.. _actionOrigins] : null
                        ));

                    foreach (RoutingSubscriptionNode subNode in subNodes)
                    {
                        if (_globalLimitReached)
                        {
                            break;
                        }

                        DispatchSubscriptionCopies(topic.Name, subNode, depth);
                    }
                }
                finally
                {
                    _ancestors.RemoveAt(_ancestors.Count - 1);
                }

                return;
            }

            string missingMessage = $"Forwarding destination '{parsedTarget}' was not found.";
            _issues.Add(new RoutingIssue(RoutingIssueKind.MissingDestination, from, parsedTarget, missingMessage));
            _hops.Add(new RoutingHopPreview(depth, from, sourceCopyIndex, parsedTarget, null,
                RoutingHopStatus.MissingDestination, Detail: missingMessage));
        }

        private void RecordSubscriptionDelivery(string topicName, string subscriptionName, int count)
        {
            if (_totalCopies + count > limits.MaxCopies)
            {
                int allowed = Math.Max(0, limits.MaxCopies - _totalCopies);
                if (allowed > 0)
                {
                    AddDelivery(RoutingNodeKind.Subscription, subscriptionName, topicName, allowed);
                }

                _truncated = true;
                _globalLimitReached = true;
                _issues.Add(new RoutingIssue(
                    RoutingIssueKind.LimitExceeded,
                    new RoutingNodeRef(RoutingNodeKind.Subscription, subscriptionName, topicName),
                    subscriptionName,
                    $"Maximum routed copies ({limits.MaxCopies}) exceeded at subscription '{topicName}/{subscriptionName}'."));
                return;
            }

            AddDelivery(RoutingNodeKind.Subscription, subscriptionName, topicName, count);
        }

        private void AddDelivery(RoutingNodeKind kind, string name, string? topic, int count)
        {
            _totalCopies += count;
            var key = new DeliveryKey(kind, name, topic);
            if (_deliveries.TryGetValue(key, out DeliveryCounter? existing))
            {
                existing.Copies += count;
            }
            else
            {
                _deliveries[key] = new DeliveryCounter(kind, name, topic, count);
            }
        }

        private bool TryFindAncestor(string key, out int index)
        {
            for (int i = 0; i < _ancestors.Count; i++)
            {
                if (string.Equals(_ancestors[i].Key, key, StringComparison.OrdinalIgnoreCase))
                {
                    index = i;
                    return true;
                }
            }

            index = -1;
            return false;
        }

        private string FormatCycle(int startIndex, string closingName) =>
            string.Join(" -> ", _ancestors.Skip(startIndex).Select(static item => item.DisplayName).Append(closingName));

        private static string TopicKey(string name) => "topic:" + name;
        private static string QueueKey(string name) => "queue:" + name;

        private static string? NormalizeOptionalForward(string? raw)
        {
            if (string.IsNullOrWhiteSpace(raw))
            {
                return null;
            }

            string? parsed = ForwardingTarget.Parse(raw, out string? error);
            return error is null && parsed is not null ? parsed : raw.Trim();
        }
    }

    private readonly struct DeliveryKey(RoutingNodeKind kind, string name, string? topic) : IEquatable<DeliveryKey>
    {
        public RoutingNodeKind Kind { get; } = kind;
        public string Name { get; } = name;
        public string? Topic { get; } = topic;

        public bool Equals(DeliveryKey other) =>
            Kind == other.Kind &&
            string.Equals(Name, other.Name, StringComparison.OrdinalIgnoreCase) &&
            string.Equals(Topic, other.Topic, StringComparison.OrdinalIgnoreCase);

        public override bool Equals(object? obj) => obj is DeliveryKey other && Equals(other);

        public override int GetHashCode() => HashCode.Combine(
            Kind,
            StringComparer.OrdinalIgnoreCase.GetHashCode(Name),
            Topic is null ? 0 : StringComparer.OrdinalIgnoreCase.GetHashCode(Topic));
    }

    private sealed class DeliveryCounter(RoutingNodeKind kind, string name, string? topic, int copies)
    {
        public RoutingNodeKind Kind { get; } = kind;
        public string Name { get; } = name;
        public string? Topic { get; } = topic;
        public int Copies { get; set; } = copies;
    }
}
