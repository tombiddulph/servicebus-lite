using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;

namespace ServiceBusLite.Native.Diagnostics;

internal sealed partial class NativeDiagnostics
{
    private const int MaxRelatedEventsPerSend = 25;

    public MessageTraceResult TraceMessage(MessageTraceQuery query)
    {
        EnsureNotDisposed();
        ValidateTraceQuery(query, out string? normalizedTraceId);

        DiagnosticSnapshot snapshot = History.Snapshot();
        if (query.BrokerInstanceId is { } expectedBroker && expectedBroker != snapshot.BrokerInstanceId)
        {
            throw new ManagementException(ManagementError.StaleTarget, "Broker restarted. Refresh trace.");
        }

        if (query.SnapshotPosition is { } watermark &&
            (watermark > snapshot.Latest || snapshot.MissingThrough > query.SnapshotMissingThrough))
        {
            throw new ManagementException(ManagementError.StaleTarget, "Trace history expired. Restart trace.");
        }

        var gaps = new List<TraceGap>();
        var notes = new List<TraceNote>();
        if (!snapshot.Enabled)
        {
            gaps.Add(new TraceGap(TraceGapKind.CaptureDisabled,
                "Activity capture is disabled; new events are not being recorded."));
        }

        if (snapshot.MissingThrough > 0)
        {
            gaps.Add(new TraceGap(TraceGapKind.HistoryEvicted,
                $"Activity history is incomplete: events 1–{snapshot.MissingThrough} expired, were cleared, or were evicted.",
                snapshot.MissingThrough));
        }

        IReadOnlyList<DiagnosticEvent> allEvents = snapshot.Events;
        int scopedCount = CountEventsThrough(allEvents, query.SnapshotPosition);
        HashSet<Guid> candidateRoots = FindCandidateRoots(allEvents, scopedCount, query, normalizedTraceId);
        List<PublicationGroup> matches = candidateRoots.Count == 0
            ? []
            : FilterMatches(MaterializeGroups(allEvents, scopedCount, candidateRoots), query, normalizedTraceId);

        if (matches.Count == 0)
        {
            if (gaps.Count > 0)
            {
                notes.Add(new TraceNote(TraceNoteKind.HistoryIncomplete,
                    "Retained activity history is incomplete; the requested message may have been evicted or sent while capture was disabled."));
            }

            return new MessageTraceResult(
                snapshot.BrokerInstanceId,
                MessageTraceResolution.NotFound,
                snapshot.Enabled,
                snapshot.Latest,
                snapshot.MissingThrough,
                Target: null,
                BrokerObservedEvents: [],
                RelatedSends: [],
                AmbiguousMatches: [],
                Gaps: gaps,
                Notes: notes);
        }

        if (matches.Count > 1)
        {
            matches.Sort(static (left, right) =>
            {
                int byTime = right.LastObservedUtc.CompareTo(left.LastObservedUtc);
                return byTime != 0
                    ? byTime
                    : right.Events[^1].Cursor.Position.CompareTo(left.Events[^1].Cursor.Position);
            });

            bool candidatesTruncated = matches.Count > query.MaxCandidates;
            int candidateCount = Math.Min(matches.Count, query.MaxCandidates);
            var candidates = new List<MessageTraceSummary>(candidateCount);
            for (int i = 0; i < candidateCount; i++)
            {
                candidates.Add(BuildSummary(matches[i]));
            }

            if (candidatesTruncated)
            {
                gaps.Add(new TraceGap(TraceGapKind.CandidatesTruncated,
                    $"Showing {candidateCount} of {matches.Count} matching broker publications."));
            }

            notes.Add(new TraceNote(TraceNoteKind.AmbiguousMatch,
                $"Matched {matches.Count} distinct broker publications. Specify entityPath and sequenceNumber, or publicationId, to trace a single observed message instance."));
            if (gaps.Count > 0)
            {
                notes.Add(new TraceNote(TraceNoteKind.HistoryIncomplete,
                    "Retained activity history is incomplete or bounded; additional matching publications may be missing."));
            }

            return new MessageTraceResult(
                snapshot.BrokerInstanceId,
                MessageTraceResolution.Ambiguous,
                snapshot.Enabled,
                snapshot.Latest,
                snapshot.MissingThrough,
                Target: null,
                BrokerObservedEvents: [],
                RelatedSends: [],
                AmbiguousMatches: candidates,
                Gaps: gaps,
                Notes: notes,
                CandidatesTruncated: candidatesTruncated);
        }

        PublicationGroup target = matches[0];
        if (snapshot.MissingThrough > 0 && !target.HasRootOrigin)
        {
            gaps.Add(new TraceGap(TraceGapKind.OriginMissing,
                "The original publication event for this message is no longer in retained history; earlier hops or copies may be missing.",
                snapshot.MissingThrough));
        }

        var remainingEvents = target.Events.Where(item => item.Cursor.Position > query.EventsAfter).ToList();
        bool eventsTruncated = remainingEvents.Count > query.MaxEvents;
        int eventCount = Math.Min(remainingEvents.Count, query.MaxEvents);
        var observedEvents = new List<MessageTraceEvent>(eventCount);
        for (int i = 0; i < eventCount; i++)
        {
            observedEvents.Add(ToTraceEvent(remainingEvents[i]));
        }

        if (eventsTruncated)
        {
            gaps.Add(new TraceGap(TraceGapKind.EventsTruncated,
                $"Showing {eventCount} of {target.Events.Count} broker-observed events for this publication."));
        }

        var relatedMatches = new List<(PublicationGroup Group, List<TraceLinkEvidence> Evidence)>();
        if (target.CorrelationIds.Count > 0 || target.TraceIds.Count > 0)
        {
            HashSet<Guid>? relatedRoots = FindRelatedRoots(allEvents, scopedCount, target);
            if (relatedRoots is { Count: > 0 })
            {
                List<PublicationGroup> relatedGroups = MaterializeGroups(allEvents, scopedCount, relatedRoots);
                foreach (PublicationGroup other in relatedGroups)
                {
                    List<TraceLinkEvidence>? evidence = BuildEvidence(target, other);
                    if (evidence is { Count: > 0 })
                    {
                        relatedMatches.Add((other, evidence));
                    }
                }
            }
        }

        relatedMatches.Sort(static (left, right) =>
            left.Group.Events[0].Cursor.Position.CompareTo(right.Group.Events[0].Cursor.Position));
        int retainedRelatedCount = relatedMatches.Count;
        relatedMatches = [.. relatedMatches.Where(item => item.Group.Events[0].Cursor.Position > query.RelatedAfter)];

        bool relatedTruncated = relatedMatches.Count > query.MaxRelated;
        int relatedCount = Math.Min(relatedMatches.Count, query.MaxRelated);
        int relatedEventLimit = Math.Min(query.MaxEvents, MaxRelatedEventsPerSend);
        var relatedSends = new List<RelatedMessageTrace>(relatedCount);
        for (int i = 0; i < relatedCount; i++)
        {
            (PublicationGroup group, List<TraceLinkEvidence> evidence) = relatedMatches[i];
            bool sendEventsTruncated = group.Events.Count > relatedEventLimit;
            int sendEventCount = Math.Min(group.Events.Count, relatedEventLimit);
            var sendEvents = new List<MessageTraceEvent>(sendEventCount);
            for (int j = 0; j < sendEventCount; j++)
            {
                sendEvents.Add(ToTraceEvent(group.Events[j]));
            }

            relatedSends.Add(new RelatedMessageTrace(
                BuildSummary(group),
                evidence,
                sendEvents,
                sendEventsTruncated,
                group.Events[0].Cursor.Position));
        }

        if (relatedTruncated)
        {
            gaps.Add(new TraceGap(TraceGapKind.RelatedTruncated,
                $"Showing {relatedCount} of {relatedMatches.Count} related separate sends."));
        }

        if (relatedSends.Count > 0)
        {
            notes.Add(new TraceNote(TraceNoteKind.SharedIdDoesNotProveCausality,
                "Related sends are separate broker publications matched only by retained correlation ID or W3C trace context; shared IDs alone do not prove causality."));
        }

        if (target.CorrelationIds.Count == 0)
        {
            notes.Add(new TraceNote(TraceNoteKind.MissingCorrelationId,
                "The traced message has no CorrelationId; correlation-based linking is unavailable."));
        }

        if (target.TraceIds.Count == 0)
        {
            notes.Add(new TraceNote(TraceNoteKind.MissingTraceContext,
                "The traced message has no retained W3C trace context (traceparent or Diagnostic-Id); trace-based linking is unavailable."));
        }

        if (relatedSends.Count == 0)
        {
            notes.Add(new TraceNote(TraceNoteKind.NoRelatedSends,
                "No separate sends in retained history matched this message's correlation or trace metadata."));
        }

        if (gaps.Count > 0)
        {
            notes.Add(new TraceNote(TraceNoteKind.HistoryIncomplete,
                "Retained activity history is incomplete or bounded; earlier hops or additional related sends may be missing."));
        }

        return new MessageTraceResult(
            snapshot.BrokerInstanceId,
            MessageTraceResolution.Resolved,
            snapshot.Enabled,
            snapshot.Latest,
            snapshot.MissingThrough,
            Target: BuildSummary(target),
            BrokerObservedEvents: observedEvents,
            RelatedSends: relatedSends,
            AmbiguousMatches: [],
            Gaps: gaps,
            Notes: notes,
            EventsTruncated: eventsTruncated,
            RelatedTruncated: relatedTruncated,
            RetainedEventCount: target.Events.Count,
            RetainedRelatedCount: retainedRelatedCount);
    }

    private static void ValidateTraceQuery(MessageTraceQuery? query, out string? normalizedTraceId)
    {
        normalizedTraceId = null;
        if (query is null ||
            query.MaxEvents is < 0 or > 256 ||
            query.MaxRelated is < 0 or > 50 ||
            query.MaxCandidates is < 1 or > 50 ||
            query.EventsAfter < 0 || query.RelatedAfter < 0 ||
            (query.SnapshotPosition is null) != (query.SnapshotMissingThrough is null) ||
            (query.SnapshotPosition is not null && query.BrokerInstanceId is null) ||
            query.SnapshotPosition < 0 || query.SnapshotMissingThrough < 0 ||
            query.SnapshotMissingThrough > query.SnapshotPosition ||
            query.EventsAfter > (query.SnapshotPosition ?? long.MaxValue) ||
            query.RelatedAfter > (query.SnapshotPosition ?? long.MaxValue) ||
            query.EntityPath is { Length: > 512 } ||
            query.MessageId is { Length: > 128 } ||
            query.CorrelationId is { Length: > 128 } ||
            query.TraceId is { Length: > 64 })
        {
            throw InvalidTrace();
        }

        if (query.EntityPath is not null && string.IsNullOrWhiteSpace(query.EntityPath))
        {
            throw InvalidTrace();
        }

        if (query.MessageId is not null && string.IsNullOrWhiteSpace(query.MessageId))
        {
            throw InvalidTrace();
        }

        if (query.CorrelationId is not null && string.IsNullOrWhiteSpace(query.CorrelationId))
        {
            throw InvalidTrace();
        }

        if (query.TraceId is not null)
        {
            if (!DiagnosticTraceContext.TryNormalizeTraceId(query.TraceId, out var normalized))
            {
                throw InvalidTrace();
            }

            normalizedTraceId = normalized;
        }

        if (query.SequenceNumber is { } sequence &&
            (sequence <= 0 || string.IsNullOrWhiteSpace(query.EntityPath)))
        {
            throw InvalidTrace();
        }

        if (query.PublicationId == Guid.Empty)
        {
            throw InvalidTrace();
        }

        bool hasSelector = query.SequenceNumber.HasValue ||
            query.PublicationId.HasValue ||
            !string.IsNullOrWhiteSpace(query.MessageId) ||
            !string.IsNullOrWhiteSpace(query.CorrelationId) ||
            normalizedTraceId is not null;
        if (!hasSelector)
        {
            throw InvalidTrace();
        }
    }

    private static int CountEventsThrough(IReadOnlyList<DiagnosticEvent> events, long? snapshotPosition)
    {
        if (snapshotPosition is not { } maxPosition)
        {
            return events.Count;
        }

        int low = 0;
        int high = events.Count;
        while (low < high)
        {
            int mid = low + ((high - low) >> 1);
            if (events[mid].Cursor.Position <= maxPosition)
            {
                low = mid + 1;
            }
            else
            {
                high = mid;
            }
        }

        return low;
    }

    private static HashSet<Guid> FindCandidateRoots(
        IReadOnlyList<DiagnosticEvent> events,
        int count,
        MessageTraceQuery query,
        string? normalizedTraceId)
    {
        var roots = new HashSet<Guid>();
        if (query.PublicationId is { } publicationId)
        {
            for (int i = 0; i < count; i++)
            {
                DiagnosticEvent item = events[i];
                if (item.Kind == DiagnosticEventKind.FaultInjected)
                {
                    continue;
                }

                DiagnosticMessage message = item.Message;
                if (message.RootInstanceId == publicationId || message.InstanceId == publicationId)
                {
                    roots.Add(message.RootInstanceId);
                }
            }

            return roots;
        }

        if (query.SequenceNumber is { } sequence)
        {
            string? entityPath = query.EntityPath?.Trim();
            for (int i = 0; i < count; i++)
            {
                DiagnosticEvent item = events[i];
                if (item.Kind != DiagnosticEventKind.FaultInjected &&
                    item.SequenceNumber == sequence &&
                    string.Equals(item.EntityPath, entityPath, StringComparison.OrdinalIgnoreCase))
                {
                    roots.Add(item.Message.RootInstanceId);
                }
            }

            return roots;
        }

        if (query.MessageId is { } messageId)
        {
            for (int i = 0; i < count; i++)
            {
                DiagnosticEvent item = events[i];
                if (item.Kind != DiagnosticEventKind.FaultInjected &&
                    string.Equals(item.Message.MessageId, messageId, StringComparison.Ordinal))
                {
                    roots.Add(item.Message.RootInstanceId);
                }
            }

            return roots;
        }

        if (query.CorrelationId is { } correlationId)
        {
            for (int i = 0; i < count; i++)
            {
                DiagnosticEvent item = events[i];
                if (item.Kind != DiagnosticEventKind.FaultInjected &&
                    string.Equals(item.Message.CorrelationId, correlationId, StringComparison.Ordinal))
                {
                    roots.Add(item.Message.RootInstanceId);
                }
            }

            return roots;
        }

        if (normalizedTraceId is not null)
        {
            for (int i = 0; i < count; i++)
            {
                DiagnosticEvent item = events[i];
                if (item.Kind != DiagnosticEventKind.FaultInjected &&
                    string.Equals(item.Message.TraceId, normalizedTraceId, StringComparison.Ordinal))
                {
                    roots.Add(item.Message.RootInstanceId);
                }
            }
        }

        return roots;
    }

    private static HashSet<Guid>? FindRelatedRoots(
        IReadOnlyList<DiagnosticEvent> events,
        int count,
        PublicationGroup target)
    {
        HashSet<Guid>? relatedRoots = null;
        bool hasCorrelations = target.CorrelationIds.Count > 0;
        bool hasTraces = target.TraceIds.Count > 0;
        Guid targetRoot = target.PublicationId;

        for (int i = 0; i < count; i++)
        {
            DiagnosticEvent item = events[i];
            if (item.Kind == DiagnosticEventKind.FaultInjected)
            {
                continue;
            }

            DiagnosticMessage message = item.Message;
            if (message.RootInstanceId == targetRoot)
            {
                continue;
            }

            if ((hasCorrelations && message.CorrelationId is { Length: > 0 } cid && target.CorrelationIds.Contains(cid)) ||
                (hasTraces && message.TraceId is { Length: > 0 } tid && target.TraceIds.ContainsKey(tid)))
            {
                (relatedRoots ??= []).Add(message.RootInstanceId);
            }
        }

        return relatedRoots;
    }

    private static List<PublicationGroup> MaterializeGroups(
        IReadOnlyList<DiagnosticEvent> events,
        int count,
        HashSet<Guid> rootIds)
    {
        var byRoot = new Dictionary<Guid, PublicationGroup>(rootIds.Count);
        var ordered = new List<PublicationGroup>(rootIds.Count);
        for (int i = 0; i < count; i++)
        {
            DiagnosticEvent item = events[i];
            if (item.Kind == DiagnosticEventKind.FaultInjected)
            {
                continue;
            }

            Guid rootId = item.Message.RootInstanceId;
            if (!rootIds.Contains(rootId))
            {
                continue;
            }

            if (!byRoot.TryGetValue(rootId, out PublicationGroup? group))
            {
                group = new PublicationGroup(rootId);
                byRoot.Add(rootId, group);
                ordered.Add(group);
            }

            group.Add(item);
        }

        return ordered;
    }

    private static List<PublicationGroup> FilterMatches(
        List<PublicationGroup> groups,
        MessageTraceQuery query,
        string? normalizedTraceId)
    {
        string? entityPath = query.EntityPath?.Trim();
        string? messageId = query.MessageId;
        string? correlationId = query.CorrelationId;

        var matches = new List<PublicationGroup>();
        foreach (PublicationGroup group in groups)
        {
            if (query.PublicationId is { } publicationId &&
                group.PublicationId != publicationId &&
                !group.InstanceIds.Contains(publicationId))
            {
                continue;
            }

            if (query.SequenceNumber is { } sequence)
            {
                bool matchedObservedInstance = false;
                foreach (DiagnosticEvent item in group.Events)
                {
                    if (item.SequenceNumber == sequence &&
                        string.Equals(item.EntityPath, entityPath, StringComparison.OrdinalIgnoreCase))
                    {
                        matchedObservedInstance = true;
                        break;
                    }
                }

                if (!matchedObservedInstance)
                {
                    continue;
                }
            }
            else if (entityPath is not null)
            {
                bool matchedEntity = false;
                foreach (DiagnosticEvent item in group.Events)
                {
                    if (string.Equals(item.EntityPath, entityPath, StringComparison.OrdinalIgnoreCase) ||
                        string.Equals(item.SourceEntityPath, entityPath, StringComparison.OrdinalIgnoreCase))
                    {
                        matchedEntity = true;
                        break;
                    }
                }

                if (!matchedEntity)
                {
                    continue;
                }
            }

            if (messageId is not null && !group.MessageIds.Contains(messageId))
            {
                continue;
            }

            if (correlationId is not null && !group.CorrelationIds.Contains(correlationId))
            {
                continue;
            }

            if (normalizedTraceId is not null && !group.TraceIds.ContainsKey(normalizedTraceId))
            {
                continue;
            }

            matches.Add(group);
        }

        return matches;
    }

    private static List<TraceLinkEvidence>? BuildEvidence(PublicationGroup target, PublicationGroup other)
    {
        List<TraceLinkEvidence>? evidence = null;

        if (target.CorrelationIds.Count > 0 && other.CorrelationIds.Count > 0)
        {
            List<string>? sharedCorrelations = null;
            foreach (string correlationId in target.CorrelationIds)
            {
                if (other.CorrelationIds.Contains(correlationId))
                {
                    (sharedCorrelations ??= []).Add(correlationId);
                }
            }

            if (sharedCorrelations is not null)
            {
                sharedCorrelations.Sort(StringComparer.Ordinal);
                evidence ??= [];
                foreach (string correlationId in sharedCorrelations)
                {
                    evidence.Add(new TraceLinkEvidence(
                        TraceEvidenceKind.CorrelationId,
                        correlationId,
                        Source: null,
                        Explanation: $"Shared CorrelationId '{correlationId}' with the traced message. Shared IDs alone do not prove causality."));
                }
            }
        }

        if (target.TraceIds.Count > 0 && other.TraceIds.Count > 0)
        {
            List<(string TraceId, string? Source)>? sharedTraces = null;
            foreach (KeyValuePair<string, string?> pair in target.TraceIds)
            {
                if (other.TraceIds.TryGetValue(pair.Key, out string? otherSource))
                {
                    (sharedTraces ??= []).Add((pair.Key, otherSource ?? pair.Value));
                }
            }

            if (sharedTraces is not null)
            {
                sharedTraces.Sort(static (a, b) => StringComparer.Ordinal.Compare(a.TraceId, b.TraceId));
                evidence ??= [];
                foreach ((string traceId, string? source) in sharedTraces)
                {
                    string sourceDetail = source is not null ? $" (from {source})" : "";
                    evidence.Add(new TraceLinkEvidence(
                        TraceEvidenceKind.TraceId,
                        traceId,
                        Source: source,
                        Explanation: $"Shared W3C trace ID '{traceId}'{sourceDetail} with the traced message. Shared IDs alone do not prove causality."));
                }
            }
        }

        return evidence;
    }

    private static MessageTraceSummary BuildSummary(PublicationGroup group)
    {
        DiagnosticEvent first = group.Events[0];
        var entities = new List<string>();
        var seenEntities = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var outcomes = new List<string>();
        var seenOutcomes = new HashSet<string>(StringComparer.Ordinal);

        foreach (DiagnosticEvent item in group.Events)
        {
            if (item.SourceEntityPath is { Length: > 0 } source && seenEntities.Add(source))
            {
                entities.Add(source);
            }

            if (item.EntityPath is { Length: > 0 } entity && seenEntities.Add(entity))
            {
                entities.Add(entity);
            }

            string result = item.Kind.ToString();
            if (seenOutcomes.Add(result))
            {
                outcomes.Add(result);
            }
        }

        return new MessageTraceSummary(
            group.PublicationId,
            first.EntityPath,
            first.SequenceNumber,
            group.FirstObservedUtc,
            group.LastObservedUtc,
            group.PrimaryMessageId,
            group.PrimaryCorrelationId,
            group.PrimarySubject,
            group.PrimaryTraceId,
            group.PrimaryTraceSource,
            group.Events.Count,
            entities,
            outcomes);
    }

    private static MessageTraceEvent ToTraceEvent(DiagnosticEvent item)
    {
        DiagnosticMessage message = item.Message;
        return new MessageTraceEvent(
            item.Cursor.Position,
            item.TimestampUtc,
            item.Kind.ToString(),
            item.EntityPath,
            item.SourceEntityPath,
            item.SequenceNumber,
            item.DeliveryAttempt,
            item.RuleName,
            message.InstanceId,
            message.ParentInstanceId,
            message.RootInstanceId,
            message.MessageId,
            message.CorrelationId,
            message.Subject,
            message.TraceId,
            message.TraceSource,
            item.FaultType,
            item.FaultRuleId);
    }

    private static ManagementException InvalidTrace() =>
        new(ManagementError.InvalidRequest, "Invalid trace query.");

    private sealed class PublicationGroup(Guid publicationId)
    {
        public Guid PublicationId { get; } = publicationId;
        public List<DiagnosticEvent> Events { get; } = [];
        public HashSet<Guid> InstanceIds { get; } = [];
        public HashSet<string> MessageIds { get; } = [with(StringComparer.Ordinal)];
        public HashSet<string> CorrelationIds { get; } = [with(StringComparer.Ordinal)];
        public Dictionary<string, string?> TraceIds { get; } = [with(StringComparer.Ordinal)];
        public string? PrimaryMessageId { get; private set; }
        public string? PrimaryCorrelationId { get; private set; }
        public string? PrimarySubject { get; private set; }
        public string? PrimaryTraceId { get; private set; }
        public string? PrimaryTraceSource { get; private set; }
        public DateTimeOffset FirstObservedUtc { get; private set; }
        public DateTimeOffset LastObservedUtc { get; private set; }

        public bool HasRootOrigin =>
            Events.Count > 0 &&
            Events[0].Message.ParentInstanceId is null &&
            Events[0].Kind is DiagnosticEventKind.Published or DiagnosticEventKind.Scheduled or DiagnosticEventKind.DuplicateSuppressed;

        public void Add(DiagnosticEvent item)
        {
            if (Events.Count == 0)
            {
                FirstObservedUtc = item.TimestampUtc;
            }

            LastObservedUtc = item.TimestampUtc;
            Events.Add(item);

            DiagnosticMessage message = item.Message;
            InstanceIds.Add(message.InstanceId);

            if (message.MessageId is { Length: > 0 } messageId)
            {
                PrimaryMessageId ??= messageId;
                MessageIds.Add(messageId);
            }

            if (message.CorrelationId is { Length: > 0 } correlationId)
            {
                PrimaryCorrelationId ??= correlationId;
                CorrelationIds.Add(correlationId);
            }

            if (message.Subject is { Length: > 0 } subject)
            {
                PrimarySubject ??= subject;
            }

            if (message.TraceId is { Length: > 0 } traceId)
            {
                if (PrimaryTraceId is null)
                {
                    PrimaryTraceId = traceId;
                    PrimaryTraceSource = message.TraceSource;
                }

                if (!TraceIds.TryGetValue(traceId, out string? existingSource) || existingSource is null)
                {
                    TraceIds[traceId] = message.TraceSource;
                }
            }
        }
    }
}
