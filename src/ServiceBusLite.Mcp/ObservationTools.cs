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
        "without publishing a message. Returns predicted subscription copies, matched rules and rule " +
        "property changes. Read-only; never sends, schedules or mutates broker state, and never returns " +
        "message bodies, message previews, descriptions or arbitrary application properties.")]
    public Task<CallToolResult> PreviewRoutingAsync(
        [Description("Exact topic name.")] string topic,
        [Description("Optional synthetic string application properties used only for rule evaluation.")]
        Dictionary<string, string>? properties = null,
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

            var synthetic = ObservationProperties(properties);
            var destination = await ResolveAsync(client, nameof(EntityKind.Topic), topic, null, ct)
                .ConfigureAwait(false);
            var request = new SendRequest(destination, ReadOnlyMemory<byte>.Empty, synthetic);
            var preview = await Task.Run(() => client.Preview(request, ct), ct).ConfigureAwait(false);
            var observedAt = ObservationUtc(preview.ObservedAt);

            object Build(int subscriptionCount, int ruleLimit)
            {
                var subscriptions = preview.Subscriptions.Take(subscriptionCount)
                    .Select(subscription => new
                    {
                        name = subscription.Name,
                        copies = subscription.Copies,
                        rulesTruncated = subscription.Rules.Count > ruleLimit,
                        rules = subscription.Rules.Take(ruleLimit)
                            .Select(ObservationRule)
                            .ToArray()
                    })
                    .ToArray();
                return new
                {
                    topic = destination.Name,
                    observedAt,
                    subscriptionCount = preview.Subscriptions.Count,
                    subscriptionsTruncated = subscriptionCount < preview.Subscriptions.Count,
                    subscriptions
                };
            }

            var subscriptions = Math.Min(100, preview.Subscriptions.Count);
            var rules = Math.Min(100, 200 / Math.Max(1, subscriptions));
            var result = Build(subscriptions, rules);
            while (!Fits(result) && subscriptions > 0)
            {
                ct.ThrowIfCancellationRequested();
                if (rules > 0)
                {
                    rules /= 2;
                }
                else
                {
                    subscriptions /= 2;
                }

                result = Build(subscriptions, rules);
            }

            return result;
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
                samples
            };
            if (Fits(result) || snapshot.Samples.Count == 0)
            {
                return result;
            }

            // Keep the most recent sample and trim its entity list until the result fits.
            var latest = snapshot.Samples[^1];
            List<object> entities = latest.Entities is null
                ? []
                : [.. latest.Entities.Select(pair => ObservationMetricEntity(pair.Key, pair.Value))];
            while (true)
            {
                var latestSample = new
                {
                    sampledAt = ObservationUtc(latest.SampledAt),
                    perSecond = ObservationMetricRates(latest.PerSecond),
                    gauges = ObservationMetricGauges(latest.Gauges),
                    entitiesTruncated = true,
                    entities = entities.ToArray()
                };
                result = new
                {
                    windowMinutes = snapshot.WindowMinutes,
                    sampleAgeSeconds = snapshot.SampleAgeSeconds,
                    samples = new[] { latestSample }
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
                filters = new { }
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
                    nextCursor = nextPosition is null ? null : ObservationCursorPlaceholder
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
                    nextCursor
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

    private static object ObservationRule(RuleResult rule) => new
    {
        name = rule.Name,
        implicitDefault = rule.ImplicitDefault,
        copyIndex = rule.CopyIndex,
        changes = rule.Changes.Select(change => new
        {
            name = change.Name,
            before = ObservationPropertyValue(change.Before),
            after = ObservationPropertyValue(change.After)
        }).ToArray()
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
        successfulSettlementOperations = rates.SuccessfulSettlementOperations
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
        sqliteBytes = gauges.SqliteBytes
    };

    private static object ObservationMetricEntity(EntityId entity, LocalMetricSample sample) => new
    {
        kind = entity.Kind.ToString(),
        name = entity.Name,
        topic = entity.Topic,
        instanceId = entity.InstanceId.ToString(),
        perSecond = ObservationMetricRates(sample.PerSecond),
        gauges = ObservationMetricGauges(sample.Gauges)
    };

    private static object ObservationMetricSample(LocalMetricSample sample) => new
    {
        sampledAt = ObservationUtc(sample.SampledAt),
        perSecond = ObservationMetricRates(sample.PerSecond),
        gauges = ObservationMetricGauges(sample.Gauges),
        entitiesTruncated = sample.EntitiesTruncated,
        entities = sample.Entities?.Select(pair => ObservationMetricEntity(pair.Key, pair.Value)).ToArray()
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
        capturedBodyBytes = item.CapturedBodyBytes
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
}
