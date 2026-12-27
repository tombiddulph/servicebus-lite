using Microsoft.Azure.Amqp;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite;

internal sealed partial class NativeReader
{
    public RoutingPreview Preview(SendRequest request, CancellationToken cancellationToken) =>
        Preview(request, new RoutingPreviewOptions(), cancellationToken);

    public RoutingPreview Preview(SendRequest request, RoutingPreviewOptions options,
        CancellationToken cancellationToken)
    {
        if (request?.Destination?.Kind != EntityKind.Topic || options is null ||
            options.MaxDepth is < 1 or > RoutingPreviewOptions.MaxAllowedDepth ||
            options.MaxHops is < 1 or > RoutingPreviewOptions.MaxAllowedHops ||
            options.MaxEvaluatedRules is < 1 or > RoutingPreviewOptions.MaxAllowedEvaluatedRules ||
            options.MaxCopies is < 1 or > RoutingPreviewOptions.MaxAllowedCopies)
        {
            throw Invalid();
        }

        (TopicConfiguration rootTopic, RoutingTopologySnapshot? topology) = WithBroker(() =>
        {
            Resolve(request.Destination);
            if (!host.Routing.TryGetTopic(request.Destination.Name, out NativeTopicRuntime runtime) ||
                runtime.Scheduled.InstanceId != request.Destination.InstanceId)
            {
                throw new ManagementException(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");
            }

            TopicConfiguration liveRoot = SnapshotTopic(runtime);
            if (!options.Recursive)
            {
                return (liveRoot, (RoutingTopologySnapshot?)null);
            }

            var topics = new Dictionary<string, TopicConfiguration>(StringComparer.OrdinalIgnoreCase);
            foreach (NativeTopicRuntime topicRuntime in host.Routing.GetTopics())
            {
                topics[topicRuntime.Name] = SnapshotTopic(topicRuntime);
            }

            topics[liveRoot.Name] = liveRoot;

            var queues = new Dictionary<string, QueueConfiguration>(StringComparer.OrdinalIgnoreCase);
            foreach (NativeEntityBinding binding in host.Registry.Snapshot())
            {
                if (!binding.AllowSend || binding.IsDeadLetter || binding.RootQueue.TopicName is not null)
                {
                    continue;
                }

                MessageQueue queue = binding.RootQueue;
                queues[queue.Name] = new QueueConfiguration(
                    queue.Name,
                    new QueueProperties(
                        DeadLetteringOnMessageExpiration: null,
                        DefaultMessageTimeToLive: null,
                        DuplicateDetectionHistoryTimeWindow: null,
                        LockDuration: null,
                        MaxDeliveryCount: null,
                        RequiresDuplicateDetection: null,
                        RequiresSession: queue.RequiresSession,
                        ForwardDeadLetteredMessagesTo: queue.Options.ForwardDeadLetteredMessagesTo,
                        ForwardTo: queue.Options.ForwardTo,
                        Status: queue.Options.Status));
            }

            return (liveRoot, new RoutingTopologySnapshot(topics, queues));
        }, cancellationToken);

        DateTimeOffset observed = clock.GetUtcNow();
        Broker.Message message = ManagementSend.Create(request);
        try
        {
            AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(message.PayloadMemory);
            (Dictionary<string, object?> system, Dictionary<string, object?> application) =
                NativeTopicPublisher.ReadProperties(envelope);

            if (!options.Recursive)
            {
                int remaining = options.MaxEvaluatedRules ?? RoutingPreviewOptions.MaxAllowedEvaluatedRules;
                var results = new List<SubscriptionResult>(rootTopic.Subscriptions.Count);
                foreach (SubscriptionConfiguration sub in rootTopic.Subscriptions)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    remaining -= Math.Max(1, sub.Rules.Count);
                    if (remaining < 0)
                    {
                        throw new ManagementException(ManagementError.InvalidRequest,
                            "Preview supports up to 500 rules.");
                    }

                    SubscriptionPreview preview = SubscriptionRouter.Preview(sub, system, application, store.SqlOptions,
                        options.Explain
                    );
                    results.Add(MapSubscription(preview, sub.Properties.ForwardTo));
                }

                return new RoutingPreview(observed, results, Note: RoutingPreview.DefaultNote);
            }

            var limits = new RoutingPreviewLimits(
                MaxDepth: options.MaxDepth ?? RoutingPreviewLimits.DefaultMaxDepth,
                MaxHops: options.MaxHops ?? RoutingPreviewLimits.DefaultMaxHops,
                MaxEvaluatedRules: options.MaxEvaluatedRules ?? RoutingPreviewLimits.DefaultMaxEvaluatedRules,
                MaxCopies: options.MaxCopies ?? RoutingPreviewLimits.DefaultMaxCopies,
                Explain: options.Explain
            );
            RecursiveRoutingPreview recursive = RoutingTopologyPreview.PreviewTopic(
                topology!, rootTopic.Name, system, application, store.SqlOptions, limits, cancellationToken);
            ForwardingAnalysisResult analysis = ForwardingAnalysis.Analyze(
                topology!, rootTopic.Name, limits, cancellationToken);

            SubscriptionResult[] subscriptions = [.. recursive.Subscriptions.Select(MapSubscriptionNode),
            ];
            RoutingHop[] hops = [.. recursive.Hops.Select(MapHop)];
            RoutingDelivery[] finalDeliveries = [.. recursive.FinalDeliveries.Select(MapDelivery)];
            RoutingPreviewIssue[] issues = [.. recursive.Issues.Select(MapIssue)];

            return new RoutingPreview(
                observed,
                subscriptions,
                Recursive: true,
                Hops: hops,
                FinalDeliveries: finalDeliveries,
                Issues: issues,
                Truncated: recursive.Truncated,
                Note: RoutingPreview.DefaultNote,
                Analysis: [.. analysis.Findings.Select(f => new ForwardingAnalysisFinding(
                    f.Classification, f.Path, f.Rules, f.Detail))],
                AnalysisTruncated: analysis.Truncated);
        }
        catch (Exception ex) when (ex is AmqpException or InvalidDataException or ArgumentException or
            InvalidOperationException or InvalidCastException or OverflowException or SqlParseException)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Cannot encode or preview this draft.");
        }
    }

    private static TopicConfiguration SnapshotTopic(NativeTopicRuntime runtime)
    {
        TopicConfiguration configuration = runtime.Configuration;
        SubscriptionConfiguration[] subscriptions =
        [
            .. configuration.Subscriptions.Select(sub =>
            {
                string? liveForwardTo = runtime.Subscriptions.TryGetValue(sub.Name, out MessageQueue? queue)
                    ? queue.Options.ForwardTo
                    : sub.Properties.ForwardTo;
                return string.Equals(liveForwardTo, sub.Properties.ForwardTo, StringComparison.Ordinal)
                    ? sub
                    : sub with { Properties = sub.Properties with { ForwardTo = liveForwardTo },
                    };
            }),
        ];
        return configuration with { Subscriptions = subscriptions };
    }

    private static SubscriptionResult MapSubscriptionNode(RoutingSubscriptionNode node) =>
        MapSubscription(node.Preview, node.ForwardTo);

    private static SubscriptionResult MapSubscription(SubscriptionPreview preview, string? forwardTo)
    {
        RuleResult[] rules =
        [
            .. preview.Rules.Select(rule => new RuleResult(
                rule.Name,
                rule.IsImplicitDefault,
                rule.CopyIndex,
                [
                    .. rule.Changes.Select(change => new PropertyChange(
                        change.Name,
                        change.ExistedBefore ? ManagementEnvelope.Property(change.Before) : null,
                        ManagementEnvelope.Property(change.After))),
                ],
                rule.ActionExpression,
                rule.Explanation is null
                    ? null
                    : new FilterExplanation(
                        rule.Explanation.Result,
                        [
                            .. rule.Explanation.Comparisons.Select(c => new FilterComparison(
                                c.LeftProperty,
                                c.Operator,
                                c.RightProperty,
                                c.Result,
                                c.Reason
                            )),
                        ],
                        rule.Explanation.Truncated,
                        rule.Explanation.Expression,
                        [
                            .. rule.Explanation.Predicates.Select(p => new FilterPredicate(
                                p.Kind,
                                p.Start,
                                p.End,
                                p.Result,
                                [
                                    .. p.Properties.Select(v => new FilterPropertyObservation(
                                        v.Name,
                                        v.State
                                    )),
                                ]
                            )),
                        ]
                    )
            )),
        ];
        return new SubscriptionResult(preview.SubscriptionName, preview.CopyCount, rules,
            string.IsNullOrWhiteSpace(forwardTo) ? null : forwardTo);
    }

    private static RoutingHop MapHop(RoutingHopPreview hop) => new(
        hop.Depth,
        MapRef(hop.From),
        hop.SourceCopyIndex,
        hop.ToName,
        hop.ToKind is { } kind ? MapKind(kind) : null,
        MapOutcome(hop.Status),
        hop.ForwardTo,
        hop.Subscriptions is null ? null : [.. hop.Subscriptions.Select(MapSubscriptionNode)],
        hop.Detail,
            hop.ActionOrigins is null
                ? null
                :
                [
                    .. hop.ActionOrigins.Select(
                        a => new ServiceBusLite.Management.RoutingActionOrigin(
                            a.Topic,
                            a.Subscription,
                            a.Rule,
                            a.Action
                        )
                    ),
                ]
        );

    private static RoutingDelivery MapDelivery(RoutingFinalDelivery delivery) =>
        new(MapKind(delivery.Kind), delivery.Name, delivery.Topic, delivery.Copies);

    private static RoutingPreviewIssue MapIssue(RoutingIssue issue) =>
        new(MapIssueKind(issue.Kind), MapRef(issue.Source), issue.Target, issue.Message);

    private static RoutingEntityRef MapRef(RoutingNodeRef node) =>
        new(MapKind(node.Kind), node.Name, node.Topic);

    private static EntityKind MapKind(RoutingNodeKind kind) => kind switch
    {
        RoutingNodeKind.Queue => EntityKind.Queue,
        RoutingNodeKind.Topic => EntityKind.Topic,
        RoutingNodeKind.Subscription => EntityKind.Subscription,
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null),
        };

    private static RoutingHopOutcome MapOutcome(RoutingHopStatus status) => status switch
    {
        RoutingHopStatus.Delivered => RoutingHopOutcome.Delivered,
        RoutingHopStatus.Forwarded => RoutingHopOutcome.Forwarded,
        RoutingHopStatus.Routed => RoutingHopOutcome.Routed,
        RoutingHopStatus.NoMatch => RoutingHopOutcome.NoMatch,
        RoutingHopStatus.MissingDestination => RoutingHopOutcome.MissingDestination,
        RoutingHopStatus.CycleDetected => RoutingHopOutcome.CycleDetected,
        RoutingHopStatus.LimitExceeded => RoutingHopOutcome.LimitExceeded,
        _ => throw new ArgumentOutOfRangeException(nameof(status), status, null),
        };

    private static RoutingPreviewIssueKind MapIssueKind(RoutingIssueKind kind) => kind switch
    {
        RoutingIssueKind.MissingDestination => RoutingPreviewIssueKind.MissingDestination,
        RoutingIssueKind.CycleDetected => RoutingPreviewIssueKind.CycleDetected,
        RoutingIssueKind.LimitExceeded => RoutingPreviewIssueKind.LimitExceeded,
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null),
        };
}
