using System.ComponentModel;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Mcp;

internal sealed partial class DiagnosticTools
{
    private const int MaxMessageFilterLength = 512;
    private const int MaxMessageCursorLength = 2048;

    // Leave room in the size check for the opaque token produced by Continue.
    private static readonly string MessageCursorPlaceholder = new('c', 256);
    private static readonly JsonSerializerOptions MessageScopeJsonOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    [McpServerTool(Name = "peek_messages", Title = "Peek messages",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Reads a bounded, non-consuming page of message metadata summaries from a queue, " +
        "topic schedule or subscription main/dead-letter subqueue. Returns sequenceNumber decimal strings, " +
        "nextCursor, and only allowlisted metadata. Never returns bodies, previews, descriptions or " +
        "application properties.")]
    public Task<CallToolResult> PeekMessagesAsync(
        [Description("Entity kind: Queue, Topic or Subscription.")] string kind,
        [Description("Exact entity name.")] string name,
        [Description("Parent topic name; required for Subscription and omitted otherwise.")] string? topic = null,
        [Description("Subqueue: Main or DeadLetter. Defaults to Main.")] string subqueue = "Main",
        [Description("Page size from 1 to 50. Defaults to 10.")] int limit = 10,
        [Description("Opaque cursor from a previous peek_messages result.")] string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var target = ValidateEntityTarget(kind, name, topic);
            var parsedSubqueue = ParseMessageSubqueue(subqueue);
            if (target == EntityKind.Topic && parsedSubqueue == Subqueue.DeadLetter)
            {
                throw new ArgumentException("Topics do not have a dead-letter subqueue.", nameof(subqueue));
            }

            var pageSize = PageSize(limit);
            ValidateMessageCursor(cursor);
            var entity = await ResolveAsync(client, kind, name, topic, ct).ConfigureAwait(false);
            var scope = MessageScope("peek_messages", entity, new { subqueue = parsedSubqueue.ToString() });
            var fromSequence = MessageResumePosition(Resume(scope, cursor), cursor);

            var page = await client.ListMessagesAsync(
                new MessageQuery(entity, parsedSubqueue, FromSequence: fromSequence, Limit: pageSize), ct)
                .ConfigureAwait(false);
            var items = page.Items.Select(MessageItem).ToArray();
            var sequences = page.Items.Select(row => row.Key.SequenceNumber).ToArray();
            return FitMessageResult(pageSize, sequences, page.NextSequence, scope,
                (count, nextCursor) => new { items = items.Take(count).ToArray(), nextCursor });
        }, cancellationToken);
    }

    [McpServerTool(Name = "search_messages", Title = "Search messages",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Searches a bounded, non-consuming snapshot of message metadata in a queue, topic " +
        "schedule or subscription main/dead-letter subqueue using safe metadata filters. Returns matching " +
        "sequenceNumber decimal strings, nextCursor and only allowlisted metadata. Never returns bodies, " +
        "previews, descriptions or arbitrary application properties.")]
    public Task<CallToolResult> SearchMessagesAsync(
        [Description("Entity kind: Queue, Topic or Subscription.")] string kind,
        [Description("Exact entity name.")] string name,
        [Description("Parent topic name; required for Subscription and omitted otherwise.")] string? topic = null,
        [Description("Subqueue: Main or DeadLetter. Defaults to Main.")] string subqueue = "Main",
        [Description("Page size from 1 to 50. Defaults to 10.")] int limit = 10,
        [Description("Opaque cursor from a previous search_messages result.")] string? cursor = null,
        [Description("Exact message identifier filter.")] string? messageId = null,
        [Description("Exact correlation identifier filter.")] string? correlationId = null,
        [Description("Exact subject filter.")] string? subject = null,
        [Description("Exact positive decimal sequence number filter.")] string? sequence = null,
        [Description("Exact content type filter.")] string? contentType = null,
        [Description("Exact dead-letter reason filter.")] string? deadLetterReason = null,
        [Description("Exact non-negative delivery count filter.")] int? deliveryCount = null,
        [Description("UTC enqueue lower bound (inclusive), ISO 8601.")] string? enqueuedFrom = null,
        [Description("UTC enqueue upper bound (exclusive), ISO 8601.")] string? enqueuedBefore = null,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var target = ValidateEntityTarget(kind, name, topic);
            var parsedSubqueue = ParseMessageSubqueue(subqueue);
            if (target == EntityKind.Topic && parsedSubqueue == Subqueue.DeadLetter)
            {
                throw new ArgumentException("Topics do not have a dead-letter subqueue.", nameof(subqueue));
            }

            var pageSize = PageSize(limit);
            ValidateMessageCursor(cursor);
            var messageFilter = MessageFilter(messageId, nameof(messageId));
            var correlationFilter = MessageFilter(correlationId, nameof(correlationId));
            var subjectFilter = MessageFilter(subject, nameof(subject));
            var contentTypeFilter = MessageFilter(contentType, nameof(contentType));
            var reasonFilter = MessageFilter(deadLetterReason, nameof(deadLetterReason));
            var sequenceFilter = MessageSequenceFilter(sequence, nameof(sequence));
            if (deliveryCount is < 0)
            {
                throw new ArgumentException("deliveryCount must be non-negative.", nameof(deliveryCount));
            }

            var fromTime = MessageTimestampFilter(enqueuedFrom, nameof(enqueuedFrom));
            var beforeTime = MessageTimestampFilter(enqueuedBefore, nameof(enqueuedBefore));
            if (fromTime is { } lower && beforeTime is { } upper && lower >= upper)
            {
                throw new ArgumentException("enqueuedFrom must be earlier than enqueuedBefore.",
                    nameof(enqueuedFrom));
            }

            var entity = await ResolveAsync(client, kind, name, topic, ct).ConfigureAwait(false);
            var filters = new
            {
                subqueue = parsedSubqueue.ToString(),
                messageId = messageFilter,
                correlationId = correlationFilter,
                subject = subjectFilter,
                sequence = sequenceFilter?.ToString(CultureInfo.InvariantCulture),
                contentType = contentTypeFilter,
                deadLetterReason = reasonFilter,
                deliveryCount,
                enqueuedFrom = fromTime is { } from ? MessageUtc(from) : null,
                enqueuedBefore = beforeTime is { } before ? MessageUtc(before) : null
            };
            var scope = MessageScope("search_messages", entity, filters);
            var fromSequence = MessageResumePosition(Resume(scope, cursor), cursor);

            var query = new MessageSearchQuery(entity, parsedSubqueue,
                Sequence: sequenceFilter,
                MessageId: messageFilter,
                CorrelationId: correlationFilter,
                Subject: subjectFilter,
                EnqueuedFrom: fromTime,
                EnqueuedBefore: beforeTime,
                DeliveryCount: deliveryCount,
                ContentType: contentTypeFilter,
                DeadLetterReason: reasonFilter);
            var page = await client.SearchMessagesAsync(query, fromSequence, ct).ConfigureAwait(false);
            var items = page.Items.Select(MessageItem).ToArray();
            var sequences = page.Items.Select(row => row.Key.SequenceNumber).ToArray();
            return FitMessageResult(pageSize, sequences, page.NextSequence, scope,
                (count, nextCursor) => new { items = items.Take(count).ToArray(), nextCursor });
        }, cancellationToken);
    }

    [McpServerTool(Name = "inspect_dead_letters", Title = "Inspect dead letters",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true)]
    [Description("Samples a bounded, non-consuming page of dead-letter message metadata and groups the " +
        "sample by dead-letter reason with counts and sample sequence numbers (which can be passed to " +
        "inspect_dead_letter_attempts for delivery-attempt drill-down). Returns sampledCount, reasons and " +
        "nextCursor; never returns bodies, previews, dead-letter descriptions or application properties.")]
    public Task<CallToolResult> InspectDeadLettersAsync(
        [Description("Entity kind: Queue or Subscription.")] string kind,
        [Description("Exact entity name.")] string name,
        [Description("Parent topic name; required for Subscription and omitted otherwise.")] string? topic = null,
        [Description("Sample size from 1 to 50. Defaults to 10.")] int limit = 10,
        [Description("Opaque cursor from a previous inspect_dead_letters result.")] string? cursor = null,
        CancellationToken cancellationToken = default)
    {
        return RunAsync(async (client, ct) =>
        {
            var target = ValidateEntityTarget(kind, name, topic);
            if (target == EntityKind.Topic)
            {
                throw new ArgumentException("Topics do not have a dead-letter subqueue.", nameof(kind));
            }

            var pageSize = PageSize(limit);
            ValidateMessageCursor(cursor);
            var entity = await ResolveAsync(client, kind, name, topic, ct).ConfigureAwait(false);
            var scope = MessageScope("inspect_dead_letters", entity, new { subqueue = Subqueue.DeadLetter.ToString() });
            var fromSequence = MessageResumePosition(Resume(scope, cursor), cursor);

            var page = await client.ListMessagesAsync(
                new MessageQuery(entity, Subqueue.DeadLetter, FromSequence: fromSequence, Limit: pageSize), ct)
                .ConfigureAwait(false);
            var rows = page.Items;
            var sequences = rows.Select(row => row.Key.SequenceNumber).ToArray();
            return FitMessageResult(pageSize, sequences, page.NextSequence, scope, (count, nextCursor) =>
            {
                var reasons = rows.Take(count)
                    .GroupBy(row => string.IsNullOrWhiteSpace(row.DeadLetterReason) ? null : row.DeadLetterReason)
                    .Select(group => new
                    {
                        reason = group.Key is { Length: > 1024 } ? null : group.Key,
                        reasonOmitted = group.Key is { Length: > 1024 },
                        count = group.Count(),
                        sampleSequenceNumbers = group
                            .Take(10)
                            .Select(row => row.Key.SequenceNumber.ToString(CultureInfo.InvariantCulture))
                            .ToArray()
                    })
                    .ToArray();
                return new { sampledCount = count, reasons, nextCursor };
            });
        }, cancellationToken);
    }

    private static Subqueue ParseMessageSubqueue(string? subqueue) => subqueue switch
    {
        var value when string.Equals(value, nameof(Subqueue.Main), StringComparison.OrdinalIgnoreCase) =>
            Subqueue.Main,
        var value when string.Equals(value, nameof(Subqueue.DeadLetter), StringComparison.OrdinalIgnoreCase) =>
            Subqueue.DeadLetter,
        _ => throw new ArgumentException("subqueue must be Main or DeadLetter.", nameof(subqueue))
    };

    private static void ValidateMessageCursor(string? cursor)
    {
        if (cursor is not null && (string.IsNullOrWhiteSpace(cursor) || cursor.Length > MaxMessageCursorLength))
        {
            throw new ArgumentException("cursor is invalid or no longer available.", nameof(cursor));
        }
    }

    private static long MessageResumePosition(string? position, string? cursor)
    {
        if (position is null)
        {
            if (cursor is not null)
            {
                throw new ArgumentException("The cursor is stale or does not match this request.", nameof(cursor));
            }

            return 0;
        }

        if (!long.TryParse(position, NumberStyles.None, CultureInfo.InvariantCulture, out var sequence) ||
            sequence <= 0)
        {
            throw new ArgumentException("The cursor is stale or does not match this request.", nameof(cursor));
        }

        return sequence;
    }

    private static string MessageScope(string tool, EntityId entity, object filters) =>
        JsonSerializer.Serialize(new
        {
            tool,
            entity = new
            {
                kind = entity.Kind.ToString(),
                name = entity.Name,
                topic = entity.Topic,
                instanceId = entity.InstanceId
            },
            filters
        }, MessageScopeJsonOptions);

    private static string? MessageFilter(string? value, string parameterName)
    {
        if (value is null)
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(value) || value.Length > MaxMessageFilterLength)
        {
            throw new ArgumentException($"{parameterName} must be a non-empty filter of at most " +
                $"{MaxMessageFilterLength} characters.", parameterName);
        }

        return value;
    }

    private static long? MessageSequenceFilter(string? value, string parameterName)
    {
        if (value is null)
        {
            return null;
        }

        if (value.Length == 0 || value.Length > 19 ||
            !long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var sequence) ||
            sequence <= 0)
        {
            throw new ArgumentException($"{parameterName} must be a positive decimal sequence number.",
                parameterName);
        }

        return sequence;
    }

    private static DateTimeOffset? MessageTimestampFilter(string? value, string parameterName)
    {
        if (value is null)
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(value) ||
            !DateTimeOffset.TryParse(value, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var timestamp))
        {
            throw new ArgumentException($"{parameterName} must be an ISO 8601 timestamp.", parameterName);
        }

        return timestamp.ToUniversalTime();
    }

    private static object MessageItem(MessageSummary row)
    {
        // One oversized header must not prevent the caller from reaching the next sequence.
        var omit = (long)(row.MessageId?.Length ?? 0) + (row.CorrelationId?.Length ?? 0) +
            (row.Subject?.Length ?? 0) + (row.ContentType?.Length ?? 0) + (row.DeadLetterReason?.Length ?? 0) > 2048;
        return new
        {
            sequenceNumber = row.Key.SequenceNumber.ToString(CultureInfo.InvariantCulture),
            state = row.State.ToString(),
            enqueuedAt = MessageUtc(row.EnqueuedAt),
            deliveryCount = row.DeliveryCount,
            encodedSize = row.EncodedSize,
            headersOmitted = omit,
            messageId = omit ? null : row.MessageId,
            correlationId = omit ? null : row.CorrelationId,
            subject = omit ? null : row.Subject,
            contentType = omit ? null : row.ContentType,
            expiresAt = row.ExpiresAt is { } expires ? MessageUtc(expires) : null,
            lockedUntil = row.LockedUntil is { } locked ? MessageUtc(locked) : null,
            scheduledFor = row.ScheduledFor is { } scheduled ? MessageUtc(scheduled) : null,
            deadLetterReason = omit ? null : row.DeadLetterReason
        };
    }

    private static string MessageUtc(DateTimeOffset value) =>
        value.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);

    private object FitMessageResult(
        int maxItems,
        long[] itemSequences,
        long? pageNextSequence,
        string scope,
        Func<int, string?, object> build)
    {
        var count = Math.Min(Math.Max(maxItems, 0), itemSequences.Length);
        string? NextPosition(int included) => included < itemSequences.Length
            ? itemSequences[included].ToString(CultureInfo.InvariantCulture)
            : pageNextSequence is > 0
                ? pageNextSequence.Value.ToString(CultureInfo.InvariantCulture)
                : null;

        while (count > 0)
        {
            var nextPosition = NextPosition(count);
            var candidate = build(count, nextPosition is null ? null : MessageCursorPlaceholder);
            if (Fits(candidate))
            {
                break;
            }

            count--;
        }

        // Always make forward progress when at least one item exists, even if that single item is large.
        if (count == 0 && itemSequences.Length > 0)
        {
            count = 1;
        }

        while (true)
        {
            var nextPosition = NextPosition(count);
            var nextCursor = nextPosition is null ? null : Continue(scope, nextPosition);
            var result = build(count, nextCursor);
            if (count <= 1 || Fits(result))
            {
                return result;
            }

            count--;
        }
    }
}
