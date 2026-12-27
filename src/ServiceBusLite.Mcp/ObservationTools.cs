using System.ComponentModel;
using System.Globalization;
using System.Text.Json;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Mcp;

internal sealed partial class DiagnosticTools
{
    private const int MaxObservationTopicLength = 260;
    private const int MaxObservationPropertyCount = 128;
    private const int MaxObservationPropertyNameLength = 512;
    private const int MaxObservationPropertyValueLength = 16 * 1024;
    private const int MaxObservationPropertyCharacters = 64 * 1024;
    private const int MaxObservationCursorLength = 2048;

    // Leave room in the size check for the opaque token produced by Continue.
    private static readonly string ObservationCursorPlaceholder = new('c', 256);

    [McpServerTool(Name = "preview_routing", Title = "Preview routing",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Evaluates synthetic string application properties against the current rules of a topic " +
        "without publishing a message. Returns predicted subscription copies, matched and rejected rules, " +
        "rule actions and property changes. Set recursive=true to follow forwarding hops across chained " +
        "topics and queues using post-action properties, reporting final copy counts plus missing " +
        "destinations, cycles and exceeded limits. Recursive output also reports bounded static rule-path " +
        "contradictions, empty topics and unknown expressions, separately from the example result. " +
        "Uses current rules and forwarding settings and cannot " +
        "predict what consumers will publish. Read-only; never sends, schedules or mutates broker state, " +
        "and never returns message bodies, message previews, descriptions or arbitrary application properties.")]
    public Task<CallToolResult> PreviewRoutingAsync(
        [Description("Exact topic name.")] string topic,
        [Description("Optional synthetic string application properties used only for rule evaluation.")]
        Dictionary<string, string>? properties = null,
        [Description("When true, follows forwarding hops across chained topics and queues using post-action properties. Defaults to false.")]
        bool recursive = false,
        [Description("Optional maximum forwarding hop depth when recursive is true (1 to 16).")]
        int? maxDepth = null,
        [Description("Include bounded SQL predicate diagnostics for synthetic inputs.")]
            bool explain = false,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            if (string.IsNullOrWhiteSpace(topic))
            {
                throw new ArgumentException("topic must be a non-empty topic name.", nameof(topic));
            }

            if (topic.Length > MaxObservationTopicLength)
            {
                throw new ArgumentException("topic is too long.", nameof(topic));
            }

            if (maxDepth is not null)
            {
                if (!recursive)
                {
                    throw new ArgumentException("maxDepth is only valid when recursive is true.", nameof(maxDepth));
                }

                if (maxDepth is < 1 or > RoutingPreviewOptions.MaxAllowedDepth)
                {
                    throw new ArgumentException(
                        $"maxDepth must be between 1 and {RoutingPreviewOptions.MaxAllowedDepth}.", nameof(maxDepth));
                }
            }

            var synthetic = ObservationProperties(properties);
            var destination = await ResolveAsync(client, nameof(EntityKind.Topic), topic, null, ct)
                .ConfigureAwait(false);
            var request = new SendRequest(destination, ReadOnlyMemory<byte>.Empty, synthetic);
            var preview = await Task.Run(
                () => recursive || explain
                                ? client.Preview(request, new RoutingPreviewOptions(Recursive: recursive, MaxDepth: maxDepth,
                                        Explain: explain
                                    ), ct)
                    : client.Preview(request, ct),
                ct).ConfigureAwait(false);
            var observedAt = ObservationUtc(preview.ObservedAt);
            var note = preview.Note ?? RoutingPreview.DefaultNote;

            if (!recursive)
            {
                object BuildFlat(int subscriptionCount, int ruleLimit)
                {
                    var subscriptions = preview.Subscriptions.Take(subscriptionCount)
                        .Select(subscription => ObservationSubscription(subscription, ruleLimit))
                        .ToArray();
                    return new
                    {
                        topic = destination.Name,
                        observedAt,
                        note,
                        subscriptionCount = preview.Subscriptions.Count,
                        subscriptionsTruncated = subscriptionCount < preview.Subscriptions.Count,
                        subscriptions,
                        };
                }

                var flatSubscriptions = Math.Min(100, preview.Subscriptions.Count);
                var flatRules = Math.Min(100, 200 / Math.Max(1, flatSubscriptions));
                var flatResult = BuildFlat(flatSubscriptions, flatRules);
                while (!Fits(flatResult) && flatSubscriptions > 0)
                {
                    ct.ThrowIfCancellationRequested();
                    if (flatRules > 0)
                    {
                        flatRules /= 2;
                    }
                    else
                    {
                        flatSubscriptions /= 2;
                    }

                    flatResult = BuildFlat(flatSubscriptions, flatRules);
                }

                return flatResult;
            }

            IReadOnlyList<RoutingHop> allHops = preview.Hops ?? [];
            IReadOnlyList<RoutingDelivery> allDeliveries = preview.FinalDeliveries ?? [];
            IReadOnlyList<RoutingPreviewIssue> allIssues = preview.Issues ?? [];
            IReadOnlyList<ForwardingAnalysisFinding> allAnalysis = preview.Analysis ?? [];

            object BuildRecursive(int subscriptionCount, int hopCount, int hopSubLimit, int ruleLimit,
                int deliveryCount, int issueCount, int analysisCount)
            {
                var subscriptions = preview.Subscriptions.Take(subscriptionCount)
                    .Select(subscription => ObservationSubscription(subscription, ruleLimit))
                    .ToArray();
                var hops = allHops.Take(hopCount)
                    .Select(hop => ObservationHop(hop, hopSubLimit, ruleLimit))
                    .ToArray();
                var finalDeliveries = allDeliveries.Take(deliveryCount)
                    .Select(ObservationDelivery)
                    .ToArray();
                var issues = allIssues.Take(issueCount)
                    .Select(ObservationIssue)
                    .ToArray();
                bool subscriptionsTruncated = subscriptionCount < preview.Subscriptions.Count;
                bool hopsTruncated = hopCount < allHops.Count;
                bool finalDeliveriesTruncated = deliveryCount < allDeliveries.Count;
                bool issuesTruncated = issueCount < allIssues.Count;
                bool anyRulesTruncated = preview.Subscriptions.Take(subscriptionCount)
                    .Any(sub => sub.Rules.Count > ruleLimit) ||
                    allHops.Take(hopCount).Any(hop => hop.Subscriptions is not null &&
                        (hop.Subscriptions.Count > hopSubLimit ||
                         hop.Subscriptions.Take(hopSubLimit).Any(sub => sub.Rules.Count > ruleLimit)));

                return new
                {
                    topic = destination.Name,
                    observedAt,
                    recursive = true,
                    note,
                    truncated = preview.Truncated || subscriptionsTruncated || hopsTruncated ||
                        finalDeliveriesTruncated || issuesTruncated || anyRulesTruncated ||
                        preview.AnalysisTruncated || analysisCount < allAnalysis.Count,
                    subscriptionCount = preview.Subscriptions.Count,
                    subscriptionsTruncated,
                    subscriptions,
                    hopCount = allHops.Count,
                    hopsTruncated,
                    hops,
                    finalDeliveryCount = allDeliveries.Count,
                    finalDeliveriesTruncated,
                    finalDeliveries,
                    issueCount = allIssues.Count,
                    issuesTruncated,
                    issues,
                    analysisCount = allAnalysis.Count,
                    analysisTruncated = preview.AnalysisTruncated || analysisCount < allAnalysis.Count,
                    analysis = allAnalysis.Take(analysisCount).ToArray(),
                    };
            }

            var recSubscriptions = Math.Min(100, preview.Subscriptions.Count);
            var recHops = Math.Min(64, allHops.Count);
            var recHopSubs = 50;
            var recRules = Math.Min(100, 200 / Math.Max(1, recSubscriptions + recHops));
            var recDeliveries = Math.Min(100, allDeliveries.Count);
            var recIssues = Math.Min(64, allIssues.Count);
            var recAnalysis = Math.Min(64, allAnalysis.Count);
            var recResult = BuildRecursive(recSubscriptions, recHops, recHopSubs, recRules, recDeliveries, recIssues, recAnalysis);
            while (!Fits(recResult) &&
                (recRules > 0 || recHopSubs > 0 || recHops > 0 || recSubscriptions > 0 ||
                 recDeliveries > 0 || recIssues > 0 || recAnalysis > 0))
            {
                ct.ThrowIfCancellationRequested();
                if (recRules > 0)
                {
                    recRules /= 2;
                }
                else if (recHopSubs > 0)
                {
                    recHopSubs /= 2;
                }
                else if (recHops > 0)
                {
                    recHops /= 2;
                }
                else if (recSubscriptions > 0)
                {
                    recSubscriptions /= 2;
                }
                else if (recDeliveries > 0)
                {
                    recDeliveries /= 2;
                }
                else if (recIssues > 0)
                {
                    recIssues /= 2;
                }
                else
                {
                    recAnalysis /= 2;
                }

                recResult = BuildRecursive(recSubscriptions, recHops, recHopSubs, recRules, recDeliveries, recIssues, recAnalysis);
            }

            return recResult;
        }, cancellationToken);
    }

    [McpServerTool(Name = "get_metrics", Title = "Get metrics",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Returns the current local ServiceBusLite metrics snapshot for a one-minute window, " +
        "including sample age, per-second message rates, queue and namespace gauges, and allowlisted " +
        "per-entity metrics. Read-only; accepts no arguments.")]
    public Task<CallToolResult> GetMetricsAsync(CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var snapshot = await Task.Run(() => client.GetMetrics(1), ct).ConfigureAwait(false);
            var samples = snapshot.Samples.Select(ObservationMetricSample).ToArray();
            object result = new
            {
                windowMinutes = snapshot.WindowMinutes,
                sampleAgeSeconds = snapshot.SampleAgeSeconds,
                samples,
                };
            if (Fits(result) || snapshot.Samples.Count == 0)
            {
                return result;
            }

            // Keep the most recent sample and trim its entity list until the result fits.
            var latest = snapshot.Samples[^1];
            List<object> entities = latest.Entities is null
                ? []
                : [.. latest.Entities.Select(pair => ObservationMetricEntity(pair.Key, pair.Value)),
                    ];
            while (true)
            {
                var latestSample = new
                {
                    sampledAt = ObservationUtc(latest.SampledAt),
                    perSecond = ObservationMetricRates(latest.PerSecond),
                    gauges = ObservationMetricGauges(latest.Gauges),
                    entitiesTruncated = true,
                    entities = entities.ToArray(),
                    };
                result = new
                {
                    windowMinutes = snapshot.WindowMinutes,
                    sampleAgeSeconds = snapshot.SampleAgeSeconds,
                    samples = new[] { latestSample },
                    };
                if (Fits(result) || entities.Count == 0)
                {
                    return result;
                }

                ct.ThrowIfCancellationRequested();
                entities.RemoveRange(entities.Count / 2, entities.Count - entities.Count / 2);
            }
        }, cancellationToken);
    }

    [McpServerTool(Name = "get_activity", Title = "Get activity",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Returns newest-first, bounded activity metadata for the current broker run, including " +
        "activity and body-capture status, retention gaps, history positions and an optional continuation " +
        "cursor. Capture settings are reported only and are never enabled or changed. Never returns message " +
        "bodies, previews, descriptions or application properties.")]
    public Task<CallToolResult> GetActivityAsync(
        [Description("Page size from 1 to 50. Defaults to 10.")] int limit = 10,
        [Description("Opaque cursor from a previous get_activity result.")] string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var pageSize = PageSize(limit);
            ValidateObservationCursor(cursor);
            var status = await Task.Run(() => client.GetActivityStatus(), ct).ConfigureAwait(false);
            var scope = JsonSerializer.Serialize(new
            {
                tool = "get_activity",
                instance = Environment.GetEnvironmentVariable(
                    LocalManagementChannel.InstanceEnvironmentVariable) ?? "",
                brokerInstanceId = status.BrokerInstanceId.ToString(),
                filters = new { },
                    });
            var through = ObservationResumePosition(Resume(scope, cursor), cursor, status.Latest);
            var page = await Task.Run(
                () => client.ReadActivity(new ActivityQuery(status.BrokerInstanceId, through)), ct)
                .ConfigureAwait(false);
            var rows = page.Events.Select(ObservationActivityItem).ToArray();
            var count = Math.Min(pageSize, rows.Length);
            string? NextPosition(int included) => included < rows.Length
                ? page.Events[included].Position.ToString(CultureInfo.InvariantCulture)
                : page.NextThrough is { } next
                    ? next.ToString(CultureInfo.InvariantCulture)
                    : null;

            while (count > 0)
            {
                var nextPosition = NextPosition(count);
                var candidate = new
                {
                    brokerInstanceId = status.BrokerInstanceId.ToString(),
                    latest = status.Latest.ToString(CultureInfo.InvariantCulture),
                    missingThrough = status.MissingThrough.ToString(CultureInfo.InvariantCulture),
                    enabled = status.Enabled,
                    captureBodies = status.CaptureBodies,
                    bodyByteBudget = status.BodyByteBudget,
                    items = rows.Take(count).ToArray(),
                    nextCursor = nextPosition is null ? null : ObservationCursorPlaceholder,
                    };
                if (Fits(candidate))
                {
                    return Final(count);
                }

                count--;
            }

            return Final(0);

            object Final(int included)
            {
                var nextPosition = NextPosition(included);
                var nextCursor = nextPosition is null ? null : Continue(scope, nextPosition);
                return new
                {
                    brokerInstanceId = status.BrokerInstanceId.ToString(),
                    latest = status.Latest.ToString(CultureInfo.InvariantCulture),
                    missingThrough = status.MissingThrough.ToString(CultureInfo.InvariantCulture),
                    enabled = status.Enabled,
                    captureBodies = status.CaptureBodies,
                    bodyByteBudget = status.BodyByteBudget,
                    items = rows.Take(included).ToArray(),
                    nextCursor,
                    };
            }
        }, cancellationToken);
    }

    private static Dictionary<string, PropertyValue>? ObservationProperties(
        Dictionary<string, string>? properties)
    {
        if (properties is null)
        {
            return null;
        }

        if (properties.Count > MaxObservationPropertyCount)
        {
            throw new ArgumentException(
                $"properties must contain at most {MaxObservationPropertyCount} entries.", nameof(properties));
        }

        var mapped = new Dictionary<string, PropertyValue>(StringComparer.Ordinal);
        var characters = 0;
        foreach (var pair in properties)
        {
            if (string.IsNullOrWhiteSpace(pair.Key) || pair.Key.Length > MaxObservationPropertyNameLength)
            {
                throw new ArgumentException("properties contains an invalid property name.", nameof(properties));
            }

            if (pair.Value is null || pair.Value.Length > MaxObservationPropertyValueLength)
            {
                throw new ArgumentException("properties contains an invalid property value.", nameof(properties));
            }

            characters += pair.Key.Length + pair.Value.Length;
            if (characters > MaxObservationPropertyCharacters)
            {
                throw new ArgumentException("properties is too large.", nameof(properties));
            }

            mapped[pair.Key] = new PropertyValue("string", pair.Value);
        }

        return mapped;
    }

    private static object ObservationSubscription(SubscriptionResult subscription, int ruleLimit) => new
    {
        name = subscription.Name,
        copies = subscription.Copies,
        forwardTo = subscription.ForwardTo,
        rulesTruncated = subscription.Rules.Count > ruleLimit,
        rules = subscription.Rules.Take(ruleLimit)
            .Select(ObservationRule)
            .ToArray(),
        };

    private static object ObservationRule(RuleResult rule) => new
    {
        name = rule.Name,
        implicitDefault = rule.ImplicitDefault,
        matched = rule.CopyIndex.HasValue,
        copyIndex = rule.CopyIndex,
        action = rule.Action,
            explanation = rule.Explanation,
            changes = rule.Changes.Select(change => new
        {
            name = change.Name,
            before = ObservationPropertyValue(change.Before),
            after = ObservationPropertyValue(change.After),
                }).ToArray(),
        };

    private static object ObservationHop(RoutingHop hop, int subscriptionLimit, int ruleLimit) => new
    {
        depth = hop.Depth,
        from = ObservationEntityRef(hop.From),
        sourceCopyIndex = hop.SourceCopyIndex,
        toName = hop.ToName,
        toKind = hop.ToKind?.ToString(),
        outcome = hop.Outcome.ToString(),
        forwardTo = hop.ForwardTo,
        detail = hop.Detail,
            actionOrigins = hop.ActionOrigins,
        subscriptionsTruncated = hop.Subscriptions is not null && subscriptionLimit < hop.Subscriptions.Count,
        subscriptions = hop.Subscriptions?.Take(subscriptionLimit)
            .Select(sub => ObservationSubscription(sub, ruleLimit))
            .ToArray(),
        };

    private static object ObservationDelivery(RoutingDelivery delivery) => new
    {
        kind = delivery.Kind.ToString(),
        name = delivery.Name,
        topic = delivery.Topic,
        copies = delivery.Copies,
        };

    private static object ObservationIssue(RoutingPreviewIssue issue) => new
    {
        kind = issue.Kind.ToString(),
        source = ObservationEntityRef(issue.Source),
        target = issue.Target,
        message = issue.Message,
        };

    private static object ObservationEntityRef(RoutingEntityRef entity) => new
    {
        kind = entity.Kind.ToString(),
        name = entity.Name,
        topic = entity.Topic,
        };

    private static object? ObservationPropertyValue(PropertyValue? value) =>
        value is null ? null : new { type = value.Type, value = value.Value };

    private static object ObservationMetricRates(MetricRates rates) => new
    {
        sent = rates.Sent,
        routedCopies = rates.RoutedCopies,
        delivered = rates.Delivered,
        completed = rates.Completed,
        abandoned = rates.Abandoned,
        expired = rates.Expired,
        deadLettered = rates.DeadLettered,
        successfulPublishOperations = rates.SuccessfulPublishOperations,
        successfulReceiveOperations = rates.SuccessfulReceiveOperations,
        successfulSettlementOperations = rates.SuccessfulSettlementOperations,
        };

    private static object ObservationMetricGauges(MetricGauges gauges) => new
    {
        active = gauges.Active,
        locked = gauges.Locked,
        deferred = gauges.Deferred,
        scheduled = gauges.Scheduled,
        deadLetterDepth = gauges.DeadLetterDepth,
        connections = gauges.Connections,
        links = gauges.Links,
        mainDepth = gauges.MainDepth,
        workingSetBytes = gauges.WorkingSetBytes,
        sqliteBytes = gauges.SqliteBytes,
        };

    private static object ObservationMetricEntity(EntityId entity, LocalMetricSample sample) => new
    {
        kind = entity.Kind.ToString(),
        name = entity.Name,
        topic = entity.Topic,
        instanceId = entity.InstanceId.ToString(),
        perSecond = ObservationMetricRates(sample.PerSecond),
        gauges = ObservationMetricGauges(sample.Gauges),
        };

    private static object ObservationMetricSample(LocalMetricSample sample) => new
    {
        sampledAt = ObservationUtc(sample.SampledAt),
        perSecond = ObservationMetricRates(sample.PerSecond),
        gauges = ObservationMetricGauges(sample.Gauges),
        entitiesTruncated = sample.EntitiesTruncated,
        entities = sample.Entities?.Select(pair => ObservationMetricEntity(pair.Key, pair.Value)).ToArray(),
        };

    private static object ObservationActivityItem(ActivityEvent item) => new
    {
        position = item.Position.ToString(CultureInfo.InvariantCulture),
        timestampUtc = ObservationUtc(item.TimestampUtc),
        result = item.Result,
        entityPath = item.EntityPath,
        sequenceNumber = item.SequenceNumber?.ToString(CultureInfo.InvariantCulture),
        deliveryAttempt = item.DeliveryAttempt,
        ruleName = item.RuleName,
        instanceId = item.InstanceId.ToString(),
        parentInstanceId = item.ParentInstanceId?.ToString(),
        messageId = item.MessageId,
        correlationId = item.CorrelationId,
        capturedBodyBytes = item.CapturedBodyBytes,
        };

    private static string ObservationUtc(DateTimeOffset value) =>
        value.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

    private static void ValidateObservationCursor(string? cursor)
    {
        if (cursor is not null && (string.IsNullOrWhiteSpace(cursor) || cursor.Length > MaxObservationCursorLength))
        {
            throw new ArgumentException("cursor is invalid or no longer available.", nameof(cursor));
        }
    }

    private static long ObservationResumePosition(string? position, string? cursor, long latest)
    {
        if (position is null)
        {
            if (cursor is not null)
            {
                throw new ArgumentException("The cursor is stale or does not match this request.", nameof(cursor));
            }

            return latest;
        }

        if (!long.TryParse(position, NumberStyles.None, CultureInfo.InvariantCulture, out var through) ||
            through <= 0 || through > latest)
        {
            throw new ArgumentException("The cursor is stale or does not match this request.", nameof(cursor));
        }

        return through;
    }

    [McpServerTool(Name = "list_waiting_entities", Title = "List waiting entities",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Lists queues and subscriptions with active messages and no attached AMQP receivers, " +
        "bounded by scan and response limits. Distinguishes session-enabled entities and paused " +
        "(ReceiveDisabled or Disabled) entities, and includes available credit where known, oldest " +
        "active message age and last settlement time. A detached receiver can be normal for polling " +
        "consumers. Read-only and non-consuming; never exposes client addresses or credentials.")]
    public Task<CallToolResult> ListWaitingEntitiesAsync(
        [Description("Optional entity kind filter: Queue or Subscription. Omit to inspect both.")] string? kind = null,
        [Description("Optional parent topic name when inspecting subscriptions.")] string? topic = null,
        [Description("Optional case-insensitive entity name substring filter.")] string? search = null,
        [Description("When true (default), includes paused (ReceiveDisabled or Disabled) entities.")] bool includePaused = true,
        [Description("When true (default), includes session-enabled entities.")] bool includeSessionEntities = true,
        [Description("Maximum entities to return, from 1 to 50. Defaults to 25.")] int limit = 25,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var pageSize = PageSize(limit);
            EntityKind? parsedKind = null;
            if (kind is not null)
            {
                parsedKind = ParseEntityKind(kind);
                if (parsedKind == EntityKind.Topic)
                {
                    throw new ArgumentException("kind must be Queue or Subscription.", nameof(kind));
                }
            }

            if (topic is not null)
            {
                if (parsedKind == EntityKind.Queue)
                {
                    throw new ArgumentException("topic is only valid when inspecting subscriptions.", nameof(topic));
                }

                if (string.IsNullOrWhiteSpace(topic) || topic.Length > WaitingEntitiesOperations.MaxTopicLength)
                {
                    throw new ArgumentException("topic must be a valid topic name.", nameof(topic));
                }
            }

            var searchFilter = ValidateEntitySearch(search);
            var query = new WaitingEntitiesQuery(
                parsedKind,
                topic,
                searchFilter,
                includePaused,
                includeSessionEntities,
                pageSize);
            var page = await client.ListWaitingEntitiesAsync(query, ct).ConfigureAwait(false);
            var allItems = page.Items.Select(ObservationWaitingEntity).ToArray();
            var observedAt = ObservationUtc(page.ObservedAt);

            var count = allItems.Length;
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                var candidate = new
                {
                    observedAt,
                    scannedEntities = page.ScannedEntities,
                    totalWaiting = page.TotalWaiting,
                    receiverTelemetryUnavailable = page.ReceiverTelemetryUnavailable,
                    truncated = page.Truncated || count < allItems.Length,
                    note = WaitingEntitiesOperations.ObservationalNote,
                    items = allItems.Take(count).ToArray(),
                    };
                if (count == 0 || Fits(candidate))
                {
                    return candidate;
                }

                count--;
            }
        }, cancellationToken);
    }

    private static object ObservationWaitingEntity(WaitingEntityItem item) => new
    {
        kind = item.Id.Kind.ToString(),
        name = item.Id.Name,
        topic = item.Id.Topic,
        instanceId = item.Id.InstanceId.ToString(),
        requiresSession = item.RequiresSession,
        status = item.Status,
        isPaused = item.IsPaused,
        active = item.Active,
        locked = item.Locked,
        deferred = item.Deferred,
        scheduled = item.Scheduled,
        deadLetter = item.DeadLetter,
        attachedReceivers = item.AttachedReceivers,
        sessionReceivers = item.SessionReceivers,
        availableCredit = item.AvailableCredit,
        oldestActiveEnqueuedAt = item.OldestActiveEnqueuedAt is { } oldest ? ObservationUtc(oldest) : null,
        oldestActiveAgeSeconds = OldestActiveAgeSeconds(item.ObservedAt, item.OldestActiveEnqueuedAt),
        lastSettledAt = item.LastSettledAt is { } settled ? ObservationUtc(settled) : null,
        };
}
