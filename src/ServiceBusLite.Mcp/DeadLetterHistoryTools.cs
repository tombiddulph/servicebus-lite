using System.ComponentModel;
using System.Globalization;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using ServiceBusLite.Management;

namespace ServiceBusLite.Mcp;

internal sealed partial class DiagnosticTools
{
    private const int MaxDeadLetterAttemptLimit = 64;
    private const int MaxDeadLetterEventLimit = 100;
    private const int MaxDeadLetterRelatedLimit = 10;

    [McpServerTool(Name = "inspect_dead_letter_attempts", Title = "Inspect dead-letter attempts",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Links a sampled dead-lettered message (by entity and dead-letter sequenceNumber) to its " +
        "retained delivery attempts and settlements, returning timestamps, attempt numbers, observed outcomes " +
        "(such as Delivered, Abandoned, LockExpired, Deferred, DeadLettered, and Redriven), and distinguishing " +
        "the original delivery from later redrives or separate sends with the same messageId. Explicitly flags " +
        "missing or incomplete history when capture was disabled or records expired, and never infers a specific " +
        "cause from delivery count alone. Read-only and non-consuming; leaves the dead-letter message untouched " +
        "and never returns lock tokens, message bodies, dead-letter descriptions or arbitrary application properties.")]
    public Task<CallToolResult> InspectDeadLetterAttemptsAsync(
        [Description("Entity kind: Queue or Subscription.")] string kind,
        [Description("Exact entity name.")] string name,
        [Description("Positive 64-bit dead-letter sequence number as a decimal string.")] string sequenceNumber,
        [Description("Parent topic name; required for Subscription and omitted otherwise.")] string? topic = null,
        [Description("Maximum retained timeline events to return (1 to 100). Defaults to 50.")] int limit = 50,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var target = ValidateEntityTarget(kind, name, topic);
            if (target == EntityKind.Topic)
            {
                throw new ArgumentException("Topics do not have a dead-letter subqueue.", nameof(kind));
            }

            if (limit is < 1 or > MaxDeadLetterEventLimit)
            {
                throw new ArgumentOutOfRangeException(nameof(limit),
                    $"limit must be between 1 and {MaxDeadLetterEventLimit}.");
            }

            long parsedSequence = MessageSequenceFilter(sequenceNumber, nameof(sequenceNumber))
                ?? throw new ArgumentException("sequenceNumber is required.", nameof(sequenceNumber));

            var entity = await ResolveAsync(client, kind, name, topic, ct).ConfigureAwait(false);
            string entityPath = entity.Kind == EntityKind.Subscription
                ? $"{entity.Topic}/Subscriptions/{entity.Name}"
                : entity.Name;

            var query = new DeadLetterDeliveryQuery(
                entityPath,
                parsedSequence,
                BrokerInstanceId: null,
                MaxAttempts: MaxDeadLetterAttemptLimit,
                MaxEvents: limit,
                MaxRelated: MaxDeadLetterRelatedLimit);

            DeadLetterDeliveryHistory history = await Task.Run(
                () => client.GetDeadLetterDeliveryHistory(query), ct).ConfigureAwait(false);

            return FitDeadLetterHistoryResult(history, ct);
        }, cancellationToken);
    }

    private static object FitDeadLetterHistoryResult(DeadLetterDeliveryHistory history, CancellationToken ct)
    {
        int attemptLimit = history.Attempts.Count;
        int timelineLimit = history.Timeline.Count;
        int relatedLimit = history.RelatedDeliveries.Count;
        int relatedAttemptLimit = history.RelatedDeliveries.Count == 0
            ? 0
            : history.RelatedDeliveries.Max(item => item.Attempts.Count);
        bool includeAttemptEvents = true;

        object Build(
            int attemptsCount,
            int timelineCount,
            int relatedCount,
            int relatedAttemptsPerItem,
            bool withAttemptEvents)
        {
            bool attemptsTruncated = history.AttemptsTruncated || attemptsCount < history.Attempts.Count;
            bool timelineTruncated = history.TimelineTruncated || timelineCount < history.Timeline.Count;
            bool relatedTruncated = history.RelatedTruncated || relatedCount < history.RelatedDeliveries.Count ||
                history.RelatedDeliveries.Take(relatedCount)
                    .Any(item => item.AttemptsTruncated || relatedAttemptsPerItem < item.Attempts.Count);
            bool trimmedForSize = attemptsCount < history.Attempts.Count ||
                timelineCount < history.Timeline.Count ||
                relatedCount < history.RelatedDeliveries.Count ||
                !withAttemptEvents;

            var gaps = new List<object>(history.Gaps.Count + 1);
            foreach (DeadLetterHistoryGap gap in history.Gaps)
            {
                gaps.Add(DeadLetterGapItem(gap));
            }

            if (trimmedForSize && !history.Gaps.Any(g => g.Kind == DeadLetterHistoryGapKind.Truncated))
            {
                gaps.Add(new
                {
                    kind = DeadLetterHistoryGapKind.Truncated.ToString(),
                    message = $"Trimmed output to {attemptsCount} attempts, {timelineCount} timeline events, and {relatedCount} related deliveries to stay within the 32 KiB response limit.",
                    missingThrough = (string?)null
                });
            }

            DeadLetterSampleSummary sample = history.Sample;
            return new
            {
                brokerInstanceId = history.BrokerInstanceId.ToString(),
                status = history.Status.ToString(),
                captureEnabled = history.CaptureEnabled,
                latestPosition = history.LatestPosition.ToString(CultureInfo.InvariantCulture),
                missingThrough = history.MissingThrough.ToString(CultureInfo.InvariantCulture),
                truncated = attemptsTruncated || timelineTruncated || relatedTruncated ||
                    history.MissingThrough > 0 || !history.CaptureEnabled || !withAttemptEvents,
                attemptsTruncated,
                timelineTruncated,
                relatedTruncated,
                sample = new
                {
                    entityPath = sample.EntityPath,
                    deadLetterEntityPath = sample.DeadLetterEntityPath,
                    sequenceNumber = sample.SequenceNumber.ToString(CultureInfo.InvariantCulture),
                    originalSequenceNumber = sample.OriginalSequenceNumber?.ToString(CultureInfo.InvariantCulture),
                    enqueuedAtUtc = sample.EnqueuedAtUtc is { } enq ? ObservationUtc(enq) : null,
                    deadLetteredAtUtc = sample.DeadLetteredAtUtc is { } dl ? ObservationUtc(dl) : null,
                    existsInDeadLetterQueue = sample.ExistsInDeadLetterQueue,
                    deadLetterDeliveryCount = sample.DeadLetterDeliveryCount,
                    observedDeliveryAttempts = sample.ObservedDeliveryAttempts,
                    deadLetterReason = sample.DeadLetterReason,
                    deadLetterReasonOmitted = sample.DeadLetterReasonOmitted,
                    messageId = sample.MessageId,
                    correlationId = sample.CorrelationId,
                    subject = sample.Subject,
                    instanceId = sample.InstanceId?.ToString(),
                    parentInstanceId = sample.ParentInstanceId?.ToString(),
                    rootInstanceId = sample.RootInstanceId?.ToString(),
                    origin = sample.Origin.ToString()
                },
                attempts = history.Attempts.Take(attemptsCount)
                    .Select(attempt => DeadLetterAttemptItem(attempt, withAttemptEvents))
                    .ToArray(),
                timeline = history.Timeline.Take(timelineCount)
                    .Select(DeadLetterTimelineItem)
                    .ToArray(),
                relatedDeliveries = history.RelatedDeliveries.Take(relatedCount)
                    .Select(item => DeadLetterRelatedItem(item, relatedAttemptsPerItem))
                    .ToArray(),
                gaps = gaps.ToArray(),
                notes = history.Notes.Select(DeadLetterNoteItem).ToArray()
            };
        }

        object result = Build(attemptLimit, timelineLimit, relatedLimit, relatedAttemptLimit, includeAttemptEvents);
        while (!Fits(result) &&
            (timelineLimit > 0 || includeAttemptEvents || relatedAttemptLimit > 0 || relatedLimit > 0 || attemptLimit > 0))
        {
            ct.ThrowIfCancellationRequested();
            if (timelineLimit > 0)
            {
                timelineLimit /= 2;
            }
            else if (includeAttemptEvents)
            {
                includeAttemptEvents = false;
            }
            else if (relatedAttemptLimit > 0)
            {
                relatedAttemptLimit /= 2;
            }
            else if (relatedLimit > 0)
            {
                relatedLimit /= 2;
            }
            else
            {
                attemptLimit /= 2;
            }

            result = Build(attemptLimit, timelineLimit, relatedLimit, relatedAttemptLimit, includeAttemptEvents);
        }

        return result;
    }

    private static object DeadLetterAttemptItem(DeadLetterDeliveryAttempt attempt, bool includeEvents) => new
    {
        attemptNumber = attempt.AttemptNumber,
        deliveredAtUtc = attempt.DeliveredAtUtc is { } delivered ? ObservationUtc(delivered) : null,
        settledAtUtc = attempt.SettledAtUtc is { } settled ? ObservationUtc(settled) : null,
        outcome = attempt.Outcome,
        lockRenewed = attempt.LockRenewed,
        lockRenewalCount = attempt.LockRenewalCount,
        ledToDeadLetter = attempt.LedToDeadLetter,
        events = includeEvents
            ? (object[])[.. attempt.Events.Select(DeadLetterTimelineItem)]
            : []
    };

    private static object DeadLetterTimelineItem(DeadLetterTimelineEvent item) => new
    {
        position = item.Position.ToString(CultureInfo.InvariantCulture),
        timestampUtc = ObservationUtc(item.TimestampUtc),
        outcome = item.Outcome,
        entityPath = item.EntityPath,
        sourceEntityPath = item.SourceEntityPath,
        sequenceNumber = item.SequenceNumber?.ToString(CultureInfo.InvariantCulture),
        deliveryAttempt = item.DeliveryAttempt,
        ruleName = item.RuleName,
        isDeadLetterSubqueue = item.IsDeadLetterSubqueue
    };

    private static object DeadLetterRelatedItem(DeadLetterRelatedDelivery related, int maxAttempts) => new
    {
        relationship = related.Relationship.ToString(),
        instanceId = related.InstanceId.ToString(),
        entityPath = related.EntityPath,
        mainSequenceNumber = related.MainSequenceNumber?.ToString(CultureInfo.InvariantCulture),
        deadLetterSequenceNumber = related.DeadLetterSequenceNumber?.ToString(CultureInfo.InvariantCulture),
        firstObservedUtc = ObservationUtc(related.FirstObservedUtc),
        lastObservedUtc = ObservationUtc(related.LastObservedUtc),
        deadLetteredAtUtc = related.DeadLetteredAtUtc is { } dl ? ObservationUtc(dl) : null,
        redrivenAtUtc = related.RedrivenAtUtc is { } red ? ObservationUtc(red) : null,
        attemptsTruncated = related.AttemptsTruncated || maxAttempts < related.Attempts.Count,
        attempts = related.Attempts.Take(maxAttempts)
            .Select(attempt => DeadLetterAttemptItem(attempt, includeEvents: false))
            .ToArray(),
        outcomes = related.Outcomes
    };

    private static object DeadLetterGapItem(DeadLetterHistoryGap gap) => new
    {
        kind = gap.Kind.ToString(),
        message = gap.Message,
        missingThrough = gap.MissingThrough?.ToString(CultureInfo.InvariantCulture)
    };

    private static object DeadLetterNoteItem(DeadLetterHistoryNote note) => new
    {
        kind = note.Kind.ToString(),
        message = note.Message
    };
}
