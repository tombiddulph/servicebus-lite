using System.ComponentModel;
using System.Globalization;
using System.Text;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using ServiceBusLite.Management;

namespace ServiceBusLite.Mcp;

internal sealed partial class DiagnosticTools
{
    private const int MaxTraceEntityPathLength = 512;
    private const int MaxTraceIdentifierLength = 128;
    private const int MaxTraceIdInputLength = 64;
    private const int MaxTraceEventLimit = 100;
    private const int MaxTraceRelatedLimit = 25;
    private const int MaxTraceCandidateLimit = 25;

    [McpServerTool(
        Name = "trace_message",
        Title = "Trace message",
        ReadOnly = true,
        Destructive = false,
        Idempotent = true,
        OpenWorld = false,
        UseStructuredContent = true
    )]
    [Description(
        "Traces an observed message across broker-observed topic copies, forwarding hops and settlements "
            + "using retained activity metadata, and identifies related separate sends linked by correlation ID or W3C "
            + "trace context with explicit evidence for each link. Resolve an observed instance by entity (kind+name or "
            + "entityPath) and sequenceNumber where available, or look up by publicationId, messageId, correlationId or "
            + "traceId. Explicitly reports ambiguity (such as reused message IDs), missing correlation/trace metadata, "
            + "and history eviction or truncation gaps. Shared IDs alone do not prove causality. Read-only; uses retained "
            + "metadata only and never returns message bodies, previews, dead-letter descriptions or arbitrary application properties."
    )]
    public Task<CallToolResult> TraceMessageAsync(
        [Description(
            "Optional entity kind ('Queue', 'Topic', or 'Subscription') when resolving by entity and sequenceNumber."
        )]
            string? kind = null,
        [Description("Optional entity name when kind is specified.")] string? name = null,
        [Description("Optional topic name when kind is 'Subscription'.")] string? topic = null,
        [Description(
            "Optional subqueue ('Main' or 'DeadLetter') when kind and name are specified. Defaults to 'Main'."
        )]
            string? subqueue = null,
        [Description(
            "Optional direct entity path (e.g. 'orders', 'parcels/Subscriptions/sorting', or 'orders/$deadletterqueue'). Mutually exclusive with kind/name."
        )]
            string? entityPath = null,
        [Description(
            "Optional positive 64-bit sequence number as a decimal string. Requires entityPath or kind+name."
        )]
            string? sequenceNumber = null,
        [Description(
            "Optional broker publication UUID to trace a specific observed publication (for example after an ambiguous result)."
        )]
            string? publicationId = null,
        [Description("Optional exact messageId to trace in retained history.")]
            string? messageId = null,
        [Description("Optional exact correlationId to trace in retained history.")]
            string? correlationId = null,
        [Description(
            "Optional W3C trace ID (32-hex) or W3C traceparent value to trace in retained history."
        )]
            string? traceId = null,
        [Description("Maximum broker-observed events to return (1 to 100). Defaults to 50.")]
            int limit = 50,
        [Description("Return only the compact summary and cursors.")] bool summaryOnly = false,
        [Description("Continue broker-observed events using the cursor from a previous response.")]
            string? eventCursor = null,
        [Description("Continue related sends using the cursor from a previous response.")]
            string? relatedCursor = null,
        [Description("Maximum related sends to return (1 to 25).")] int relatedLimit = 25,
        CancellationToken cancellationToken = default
    )
    {
        return RunAsync(
            async (client, ct) =>
            {
                if (limit is < 1 or > MaxTraceEventLimit)
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(limit),
                        $"limit must be between 1 and {MaxTraceEventLimit}."
                    );
                }
                if (relatedLimit is < 1 or > MaxTraceRelatedLimit)
                {
                    throw new ArgumentOutOfRangeException(nameof(relatedLimit));
                }
                if (eventCursor is not null && relatedCursor is not null)
                {
                    throw new ArgumentException("Continue one stream at a time.");
                }
                if (summaryOnly && (eventCursor is not null || relatedCursor is not null))
                {
                    throw new ArgumentException(
                        "summaryOnly cannot be combined with a continuation cursor."
                    );
                }

                string? resolvedEntityPath = ResolveTraceEntityPath(
                    kind,
                    name,
                    topic,
                    subqueue,
                    entityPath
                );
                long? parsedSequence = ParseTraceSequence(sequenceNumber, resolvedEntityPath);
                Guid? parsedPublicationId = ParseTraceGuid(publicationId, nameof(publicationId));
                string? validatedMessageId = ValidateOptionalIdentifier(
                    messageId,
                    MaxTraceIdentifierLength,
                    nameof(messageId)
                );
                string? validatedCorrelationId = ValidateOptionalIdentifier(
                    correlationId,
                    MaxTraceIdentifierLength,
                    nameof(correlationId)
                );
                string? validatedTraceId = ValidateOptionalIdentifier(
                    traceId,
                    MaxTraceIdInputLength,
                    nameof(traceId)
                );

                if (
                    parsedSequence is null
                    && parsedPublicationId is null
                    && validatedMessageId is null
                    && validatedCorrelationId is null
                    && validatedTraceId is null
                )
                {
                    throw new ArgumentException(
                        "Provide an entity and sequenceNumber, or at least one of publicationId, messageId, correlationId, or traceId."
                    );
                }

                string key = TraceQueryKey(
                    resolvedEntityPath,
                    parsedSequence,
                    parsedPublicationId,
                    validatedMessageId,
                    validatedCorrelationId,
                    validatedTraceId
                );
                TraceCursor? cursor =
                    eventCursor is not null ? ParseTraceCursor(eventCursor, "events", key)
                    : relatedCursor is not null ? ParseTraceCursor(relatedCursor, "related", key)
                    : null;
                var query = new MessageTraceQuery(
                    BrokerInstanceId: cursor?.Broker,
                    EntityPath: resolvedEntityPath,
                    SequenceNumber: parsedSequence,
                    PublicationId: parsedPublicationId,
                    MessageId: validatedMessageId,
                    CorrelationId: validatedCorrelationId,
                    TraceId: validatedTraceId,
                    MaxEvents: summaryOnly || relatedCursor is not null ? 0 : limit,
                    MaxRelated: summaryOnly || eventCursor is not null ? 0 : relatedLimit,
                    MaxCandidates: MaxTraceCandidateLimit,
                    SnapshotPosition: cursor?.Snapshot,
                    SnapshotMissingThrough: cursor?.Missing,
                    EventsAfter: eventCursor is not null ? cursor!.After : 0,
                    RelatedAfter: relatedCursor is not null ? cursor!.After : 0
                );

                MessageTraceResult trace;
                try
                {
                    trace = await Task.Run(() => client.TraceMessage(query), ct)
                        .ConfigureAwait(false);
                }
                catch (ManagementException ex)
                    when (cursor is not null && ex.Error == ManagementError.StaleTarget)
                {
                    throw new TraceSnapshotExpiredException();
                }
                return FitTraceResult(
                    trace,
                    query,
                    key,
                    summaryOnly,
                    eventCursor is null && relatedCursor is null,
                    eventCursor is not null,
                    relatedCursor is not null,
                    ct
                );
            },
            cancellationToken
        );
    }

    private static object FitTraceResult(
        MessageTraceResult trace,
        MessageTraceQuery query,
        string key,
        bool summaryOnly,
        bool both,
        bool eventsOnly,
        bool relatedOnly,
        CancellationToken ct
    )
    {
        int eventLimit = trace.BrokerObservedEvents.Count;
        int relatedLimit = trace.RelatedSends.Count;
        int relatedEventLimit =
            trace.RelatedSends.Count == 0 ? 0 : trace.RelatedSends.Max(send => send.Events.Count);
        int candidateLimit = trace.AmbiguousMatches.Count;

        object Build(
            int eventsCount,
            int relatedCount,
            int relatedEventsPerSend,
            int candidatesCount
        )
        {
            bool eventsTruncated =
                trace.EventsTruncated || eventsCount < trace.BrokerObservedEvents.Count;
            bool relatedTruncated =
                trace.RelatedTruncated || relatedCount < trace.RelatedSends.Count;
            bool candidatesTruncated =
                trace.CandidatesTruncated || candidatesCount < trace.AmbiguousMatches.Count;
            bool relatedEventsTrimmed = trace
                .RelatedSends.Take(relatedCount)
                .Any(send => send.EventsTruncated || relatedEventsPerSend < send.Events.Count);

            var gaps = new List<object>(trace.Gaps.Count + 2);
            foreach (TraceGap gap in trace.Gaps)
            {
                gaps.Add(TraceGapItem(gap));
            }

            if (eventsCount < trace.BrokerObservedEvents.Count && !trace.EventsTruncated)
            {
                gaps.Add(
                    new
                    {
                        kind = TraceGapKind.EventsTruncated.ToString(),
                        message = $"Trimmed broker-observed events to {eventsCount} of {trace.BrokerObservedEvents.Count} to stay within the 32 KiB response limit.",
                        missingThrough = (string?)null,
                    }
                );
            }

            if (
                (relatedCount < trace.RelatedSends.Count && !trace.RelatedTruncated)
                || (
                    relatedEventsTrimmed
                    && !trace.RelatedSends.Take(relatedCount).Any(send => send.EventsTruncated)
                )
            )
            {
                gaps.Add(
                    new
                    {
                        kind = TraceGapKind.RelatedTruncated.ToString(),
                        message = $"Trimmed related separate sends to {relatedCount} of {trace.RelatedSends.Count} (up to {relatedEventsPerSend} events each) to stay within the 32 KiB response limit.",
                        missingThrough = (string?)null,
                    }
                );
            }

            if (candidatesCount < trace.AmbiguousMatches.Count && !trace.CandidatesTruncated)
            {
                gaps.Add(
                    new
                    {
                        kind = TraceGapKind.CandidatesTruncated.ToString(),
                        message = $"Trimmed ambiguous matches to {candidatesCount} of {trace.AmbiguousMatches.Count} to stay within the 32 KiB response limit.",
                        missingThrough = (string?)null,
                    }
                );
            }

            return new
            {
                brokerInstanceId = trace.BrokerInstanceId.ToString(),
                resolution = trace.Resolution.ToString(),
                captureEnabled = trace.CaptureEnabled,
                latestPosition = trace.LatestPosition.ToString(CultureInfo.InvariantCulture),
                missingThrough = trace.MissingThrough.ToString(CultureInfo.InvariantCulture),
                truncated = eventsTruncated
                    || relatedTruncated
                    || candidatesTruncated
                    || relatedEventsTrimmed
                    || trace.MissingThrough > 0
                    || !trace.CaptureEnabled,
                eventsTruncated,
                relatedTruncated,
                candidatesTruncated,
                retainedEventCount = trace.RetainedEventCount,
                retainedRelatedCount = trace.RetainedRelatedCount,
                returnedEventCount = eventsCount,
                returnedRelatedCount = relatedCount,
                eventTruncationReason = eventsCount < trace.BrokerObservedEvents.Count
                    ? "responseBudget"
                : trace.EventsTruncated
                    ? (summaryOnly || relatedOnly ? "notRequested" : "pageLimit")
                : null,
                relatedTruncationReason = relatedCount < trace.RelatedSends.Count ? "responseBudget"
                : trace.RelatedTruncated
                    ? (summaryOnly || eventsOnly ? "notRequested" : "pageLimit")
                : null,
                eventCursor = trace.Resolution == MessageTraceResolution.Resolved
                && (summaryOnly || ((both || eventsOnly) && eventsTruncated))
                    ? MakeTraceCursor(
                        "events",
                        trace,
                        query,
                        key,
                        eventsCount > 0
                            ? trace.BrokerObservedEvents[eventsCount - 1].Position
                            : query.EventsAfter
                    )
                    : null,
                relatedCursor = trace.Resolution == MessageTraceResolution.Resolved
                && (summaryOnly || ((both || relatedOnly) && relatedTruncated))
                    ? MakeTraceCursor(
                        "related",
                        trace,
                        query,
                        key,
                        relatedCount > 0
                            ? trace.RelatedSends[relatedCount - 1].FirstPosition
                            : query.RelatedAfter
                    )
                    : null,
                target = trace.Target is null ? null : TraceSummaryItem(trace.Target),
                brokerObservedEvents = trace
                    .BrokerObservedEvents.Take(eventsCount)
                    .Select(TraceEventItem)
                    .ToArray(),
                relatedSends = trace
                    .RelatedSends.Take(relatedCount)
                    .Select(send => TraceRelatedItem(send, relatedEventsPerSend))
                    .ToArray(),
                ambiguousMatches = trace
                    .AmbiguousMatches.Take(candidatesCount)
                    .Select(TraceSummaryItem)
                    .ToArray(),
                gaps = gaps.ToArray(),
                notes = trace.Notes.Select(TraceNoteItem).ToArray(),
            };
        }

        object result = Build(eventLimit, relatedLimit, relatedEventLimit, candidateLimit);
        while (
            !Fits(result)
            && (relatedEventLimit > 0 || relatedLimit > 0 || eventLimit > 0 || candidateLimit > 0)
        )
        {
            ct.ThrowIfCancellationRequested();
            if (relatedEventLimit > 0)
            {
                relatedEventLimit /= 2;
            }
            else if (relatedLimit > 0)
            {
                relatedLimit /= 2;
            }
            else if (eventLimit > 0)
            {
                eventLimit /= 2;
            }
            else
            {
                candidateLimit /= 2;
            }

            result = Build(eventLimit, relatedLimit, relatedEventLimit, candidateLimit);
        }

        if (
            !Fits(result)
            || (eventsOnly && trace.BrokerObservedEvents.Count > 0 && eventLimit == 0)
            || (relatedOnly && trace.RelatedSends.Count > 0 && relatedLimit == 0)
        )
        {
            throw new InvalidOperationException(
                "A trace item cannot fit within the response budget."
            );
        }
        return result;
    }

    private sealed record TraceCursor(Guid Broker, long Snapshot, long Missing, long After);

    private sealed class TraceSnapshotExpiredException : Exception;

    private static string TraceQueryKey(
        string? entity,
        long? sequence,
        Guid? publication,
        string? message,
        string? correlation,
        string? trace
    ) =>
        string.Join(
            "|",
            new[]
            {
                entity,
                sequence?.ToString(CultureInfo.InvariantCulture),
                publication?.ToString(),
                message,
                correlation,
                trace,
            }.Select(value =>
                value is null ? "-" : Convert.ToBase64String(Encoding.UTF8.GetBytes(value))
            )
        );

    private static string MakeTraceCursor(
        string stream,
        MessageTraceResult trace,
        MessageTraceQuery query,
        string key,
        long after
    )
    {
        string payload = string.Join(
            "|",
            "1",
            stream,
            trace.BrokerInstanceId.ToString(),
            (query.SnapshotPosition ?? trace.LatestPosition).ToString(CultureInfo.InvariantCulture),
            (query.SnapshotMissingThrough ?? trace.MissingThrough).ToString(
                CultureInfo.InvariantCulture
            ),
            after.ToString(CultureInfo.InvariantCulture),
            key
        );
        return Convert.ToBase64String(Encoding.UTF8.GetBytes(payload));
    }

    private static TraceCursor ParseTraceCursor(string value, string stream, string key)
    {
        if (value.Length > 4096)
        {
            throw new ArgumentException("Invalid trace cursor.");
        }
        try
        {
            string[] parts = Encoding.UTF8.GetString(Convert.FromBase64String(value)).Split('|', 7);
            if (
                parts.Length != 7
                || parts[0] != "1"
                || parts[1] != stream
                || parts[6] != key
                || !Guid.TryParse(parts[2], out Guid broker)
                || !long.TryParse(
                    parts[3],
                    NumberStyles.None,
                    CultureInfo.InvariantCulture,
                    out long snapshot
                )
                || !long.TryParse(
                    parts[4],
                    NumberStyles.None,
                    CultureInfo.InvariantCulture,
                    out long missing
                )
                || !long.TryParse(
                    parts[5],
                    NumberStyles.None,
                    CultureInfo.InvariantCulture,
                    out long after
                )
                || broker == Guid.Empty
                || missing > snapshot
                || after > snapshot
            )
            {
                throw new ArgumentException("Trace cursor does not match the query or stream.");
            }
            return new TraceCursor(broker, snapshot, missing, after);
        }
        catch (FormatException)
        {
            throw new ArgumentException("Invalid trace cursor.");
        }
    }

    private static string? ResolveTraceEntityPath(
        string? kind,
        string? name,
        string? topic,
        string? subqueue,
        string? entityPath
    )
    {
        bool hasStructured =
            kind is not null || name is not null || topic is not null || subqueue is not null;
        if (entityPath is not null && hasStructured)
        {
            throw new ArgumentException("Specify either entityPath or kind/name, not both.");
        }

        if (entityPath is not null)
        {
            if (
                string.IsNullOrWhiteSpace(entityPath)
                || entityPath.Length > MaxTraceEntityPathLength
            )
            {
                throw new ArgumentException("entityPath is invalid.", nameof(entityPath));
            }

            return entityPath.Trim();
        }

        if (!hasStructured)
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(kind) || string.IsNullOrWhiteSpace(name))
        {
            throw new ArgumentException(
                "Both kind and name are required when specifying a structured entity."
            );
        }

        if (
            !Enum.TryParse<EntityKind>(kind.Trim(), ignoreCase: true, out EntityKind parsedKind)
            || !kind.Trim().Equals(parsedKind.ToString(), StringComparison.OrdinalIgnoreCase)
        )
        {
            throw new ArgumentException(
                "kind must be 'Queue', 'Topic', or 'Subscription'.",
                nameof(kind)
            );
        }

        string trimmedName = name.Trim();
        string basePath;
        if (parsedKind == EntityKind.Subscription)
        {
            if (string.IsNullOrWhiteSpace(topic))
            {
                throw new ArgumentException(
                    "topic is required when kind is 'Subscription'.",
                    nameof(topic)
                );
            }

            basePath = $"{topic.Trim()}/Subscriptions/{trimmedName}";
        }
        else
        {
            if (topic is not null)
            {
                throw new ArgumentException(
                    "topic is only valid when kind is 'Subscription'.",
                    nameof(topic)
                );
            }

            basePath = trimmedName;
        }

        Subqueue parsedSubqueue = Subqueue.Main;
        if (subqueue is not null)
        {
            if (
                !Enum.TryParse<Subqueue>(subqueue.Trim(), ignoreCase: true, out parsedSubqueue)
                || !subqueue
                    .Trim()
                    .Equals(parsedSubqueue.ToString(), StringComparison.OrdinalIgnoreCase)
            )
            {
                throw new ArgumentException(
                    "subqueue must be 'Main' or 'DeadLetter'.",
                    nameof(subqueue)
                );
            }

            if (parsedKind == EntityKind.Topic && parsedSubqueue != Subqueue.Main)
            {
                throw new ArgumentException(
                    "DeadLetter subqueue is not valid for a Topic.",
                    nameof(subqueue)
                );
            }
        }

        string fullPath =
            parsedSubqueue == Subqueue.DeadLetter ? $"{basePath}/$deadletterqueue" : basePath;
        if (fullPath.Length > MaxTraceEntityPathLength)
        {
            throw new ArgumentException("Resolved entity path is too long.");
        }

        return fullPath;
    }

    private static long? ParseTraceSequence(string? sequenceNumber, string? entityPath)
    {
        if (sequenceNumber is null)
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(entityPath))
        {
            throw new ArgumentException(
                "sequenceNumber requires entityPath or kind and name.",
                nameof(sequenceNumber)
            );
        }

        if (
            !long.TryParse(
                sequenceNumber.Trim(),
                NumberStyles.None,
                CultureInfo.InvariantCulture,
                out long value
            )
            || value <= 0
        )
        {
            throw new ArgumentException(
                "sequenceNumber must be a positive 64-bit integer.",
                nameof(sequenceNumber)
            );
        }

        return value;
    }

    private static Guid? ParseTraceGuid(string? value, string parameterName)
    {
        if (value is null)
        {
            return null;
        }

        if (!Guid.TryParse(value.Trim(), out Guid parsed) || parsed == Guid.Empty)
        {
            throw new ArgumentException(
                $"{parameterName} must be a valid non-empty UUID.",
                parameterName
            );
        }

        return parsed;
    }

    private static string? ValidateOptionalIdentifier(
        string? value,
        int maxLength,
        string parameterName
    )
    {
        if (value is null)
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(value) || value.Length > maxLength)
        {
            throw new ArgumentException($"{parameterName} is invalid.", parameterName);
        }

        return value;
    }

    private static object TraceSummaryItem(MessageTraceSummary summary) =>
        new
        {
            publicationId = summary.PublicationId.ToString(),
            originEntityPath = summary.OriginEntityPath,
            originSequenceNumber = summary.OriginSequenceNumber?.ToString(
                CultureInfo.InvariantCulture
            ),
            firstObservedUtc = ObservationUtc(summary.FirstObservedUtc),
            lastObservedUtc = ObservationUtc(summary.LastObservedUtc),
            messageId = summary.MessageId,
            correlationId = summary.CorrelationId,
            subject = summary.Subject,
            traceId = summary.TraceId,
            traceSource = summary.TraceSource,
            eventCount = summary.EventCount,
            entities = summary.Entities.Take(16).ToArray(),
            retainedEntityCount = summary.Entities.Count,
            entitiesTruncated = summary.Entities.Count > 16,
            outcomes = summary.Outcomes,
        };

    private static object TraceEventItem(MessageTraceEvent item) =>
        new
        {
            position = item.Position.ToString(CultureInfo.InvariantCulture),
            timestampUtc = ObservationUtc(item.TimestampUtc),
            result = item.Result,
            entityPath = item.EntityPath,
            sourceEntityPath = item.SourceEntityPath,
            sequenceNumber = item.SequenceNumber?.ToString(CultureInfo.InvariantCulture),
            deliveryAttempt = item.DeliveryAttempt,
            ruleName = item.RuleName,
            instanceId = item.InstanceId.ToString(),
            parentInstanceId = item.ParentInstanceId?.ToString(),
            rootInstanceId = item.RootInstanceId.ToString(),
            messageId = item.MessageId,
            correlationId = item.CorrelationId,
            subject = item.Subject,
            traceId = item.TraceId,
            traceSource = item.TraceSource,
        };

    private static object TraceRelatedItem(RelatedMessageTrace related, int maxEvents) =>
        new
        {
            relationship = "related",
            summary = TraceSummaryItem(related.Summary),
            evidence = related
                .Evidence.Select(evidence => new
                {
                    kind = evidence.Kind.ToString(),
                    value = evidence.Value,
                    source = evidence.Source,
                    explanation = evidence.Explanation,
                })
                .ToArray(),
            eventsTruncated = related.EventsTruncated || maxEvents < related.Events.Count,
            events = related.Events.Take(maxEvents).Select(TraceEventItem).ToArray(),
        };

    private static object TraceGapItem(TraceGap gap) =>
        new
        {
            kind = gap.Kind.ToString(),
            message = gap.Message,
            missingThrough = gap.MissingThrough?.ToString(CultureInfo.InvariantCulture),
        };

    private static object TraceNoteItem(TraceNote note) =>
        new { kind = note.Kind.ToString(), message = note.Message };
}
