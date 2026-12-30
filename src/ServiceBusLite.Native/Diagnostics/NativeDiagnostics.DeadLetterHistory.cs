using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Diagnostics;

internal sealed partial class NativeDiagnostics
{
    private const string DeadLetterSuffix = "/$deadletterqueue";
    private const int MaxReasonLength = 1024;
    private const int MaxLineageDepth = 64;
    private const int MaxRelatedAttempts = 16;

    public DeadLetterDeliveryHistory GetDeadLetterDeliveryHistory(DeadLetterDeliveryQuery query)
    {
        EnsureNotDisposed();
        ValidateDeadLetterQuery(query, out string mainPath, out string dlqPath);

        DiagnosticSnapshot snapshot = History.Snapshot();
        if (query.BrokerInstanceId is { } expectedBroker && expectedBroker != snapshot.BrokerInstanceId)
        {
            throw new ManagementException(ManagementError.StaleTarget,
                "Broker restarted. Refresh dead-letter history.");
        }

        MessageSnapshot? liveRow = TryPeekLiveDeadLetter(mainPath, query.SequenceNumber);
        (string? liveReason, bool liveReasonOmitted) = BoundReason(liveRow?.DeadLetterReason);

        var gaps = new List<DeadLetterHistoryGap>();
        var notes = new List<DeadLetterHistoryNote>();
        if (!snapshot.Enabled)
        {
            gaps.Add(new DeadLetterHistoryGap(DeadLetterHistoryGapKind.CaptureDisabled,
                "Activity capture is disabled; delivery attempts and settlements are not being recorded."));
        }

        if (snapshot.MissingThrough > 0)
        {
            gaps.Add(new DeadLetterHistoryGap(DeadLetterHistoryGapKind.HistoryEvicted,
                $"Activity history is incomplete: events 1–{snapshot.MissingThrough} expired, were cleared, or were evicted.",
                snapshot.MissingThrough));
        }

        InstanceGroup? targetGroup = ResolveAndMaterializeTargetInstance(snapshot.Events, liveRow, dlqPath,
            query.SequenceNumber);

        if (targetGroup is null)
        {
            gaps.Add(new DeadLetterHistoryGap(DeadLetterHistoryGapKind.HistoryUnavailable,
                "No retained delivery attempts or settlements were found for this dead-lettered message."));
            notes.Add(new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.CauseNotInferredFromCount,
                "Retained delivery history is unavailable; abandonment or lock-expiry causes are not inferred from delivery count or dead-letter reason."));

            var unavailableSample = new DeadLetterSampleSummary(
                EntityPath: mainPath,
                DeadLetterEntityPath: dlqPath,
                SequenceNumber: query.SequenceNumber,
                OriginalSequenceNumber: null,
                EnqueuedAtUtc: liveRow?.EnqueuedTime,
                DeadLetteredAtUtc: null,
                ExistsInDeadLetterQueue: liveRow is not null,
                DeadLetterDeliveryCount: liveRow?.DeliveryCount,
                ObservedDeliveryAttempts: 0,
                DeadLetterReason: liveReason,
                DeadLetterReasonOmitted: liveReasonOmitted,
                MessageId: BoundIdentifier(liveRow?.MessageId),
                CorrelationId: BoundIdentifier(liveRow?.CorrelationId),
                Subject: BoundIdentifier(liveRow?.Subject),
                InstanceId: liveRow?.DiagnosticInstanceId,
                ParentInstanceId: null,
                RootInstanceId: liveRow?.PublicationId,
                Origin: DeadLetterDeliveryOrigin.Unknown);

            return new DeadLetterDeliveryHistory(
                snapshot.BrokerInstanceId,
                DeadLetterHistoryStatus.Unavailable,
                snapshot.Enabled,
                snapshot.Latest,
                snapshot.MissingThrough,
                unavailableSample,
                Attempts: [],
                Timeline: [],
                RelatedDeliveries: [],
                Gaps: gaps,
                Notes: notes);
        }

        List<DeadLetterDeliveryAttempt> allAttempts = BuildAttempts(targetGroup.Events);
        List<DeadLetterTimelineEvent> allTimeline = BuildTimeline(targetGroup.Events);

        string? lookupMessageId = liveRow?.MessageId ?? targetGroup.MessageId;
        IndexRelevantInstances(
            snapshot.Events,
            targetGroup,
            mainPath,
            dlqPath,
            lookupMessageId,
            out Dictionary<Guid, InstanceGroup> byInstance,
            out Dictionary<Guid, List<Guid>> childrenByParent);

        (DeadLetterDeliveryOrigin origin, List<DeadLetterRelatedDelivery> allRelated) =
            AnalyzeOriginAndRelated(
                targetGroup,
                byInstance,
                childrenByParent,
                snapshot,
                mainPath,
                dlqPath,
                lookupMessageId,
                Math.Min(query.MaxAttempts, MaxRelatedAttempts));

        bool missingOrigin = !HasRetainedOrigin(targetGroup, byInstance);
        bool missingEarlierAttempts = allAttempts.Count > 0 &&
            (allAttempts[0].AttemptNumber > 1 ||
             HasAttemptNumberGap(allAttempts) ||
             allAttempts.Any(attempt => attempt.DeliveredAtUtc is null));
        if ((snapshot.MissingThrough > 0 || !snapshot.Enabled) && (missingOrigin || missingEarlierAttempts))
        {
            gaps.Add(new DeadLetterHistoryGap(DeadLetterHistoryGapKind.OriginMissing,
                "Earlier delivery attempts or the original enqueue event are missing from retained history.",
                snapshot.MissingThrough > 0 ? snapshot.MissingThrough : null));
        }

        bool attemptsTruncated = allAttempts.Count > query.MaxAttempts;
        bool timelineTruncated = allTimeline.Count > query.MaxEvents;
        bool relatedTruncated = allRelated.Count > query.MaxRelated;

        List<DeadLetterDeliveryAttempt> attempts = attemptsTruncated
            ? allAttempts.GetRange(0, query.MaxAttempts)
            : allAttempts;
        List<DeadLetterTimelineEvent> timeline = timelineTruncated
            ? allTimeline.GetRange(0, query.MaxEvents)
            : allTimeline;
        List<DeadLetterRelatedDelivery> related = relatedTruncated
            ? allRelated.GetRange(0, query.MaxRelated)
            : allRelated;

        if (attemptsTruncated || timelineTruncated || relatedTruncated)
        {
            gaps.Add(new DeadLetterHistoryGap(DeadLetterHistoryGapKind.Truncated,
                $"Showing {attempts.Count}/{allAttempts.Count} attempts, {timeline.Count}/{allTimeline.Count} timeline events, and {related.Count}/{allRelated.Count} related deliveries."));
        }

        if (gaps.Count > 0)
        {
            notes.Add(new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.HistoryIncomplete,
                "Retained activity history is incomplete or bounded; earlier attempts or related redrives may be missing."));
            notes.Add(new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.CauseNotInferredFromCount,
                "Missing delivery attempts or settlement causes are never inferred from delivery count or dead-letter reason alone."));
        }

        if (origin == DeadLetterDeliveryOrigin.Redrive ||
            related.Any(item => item.Relationship is DeadLetterRelatedKind.OriginalDelivery
                or DeadLetterRelatedKind.PriorRedrive or DeadLetterRelatedKind.LaterRedrive))
        {
            notes.Add(new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.RedriveDistinguished,
                "Original delivery attempts and redriven delivery attempts are tracked as separate message instances and never merged."));
        }

        if (related.Any(item => item.Relationship == DeadLetterRelatedKind.SeparateSendSameMessageId))
        {
            notes.Add(new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.SeparateSendDistinguished,
                "Separate sends to the same entity sharing MessageId are listed separately and are not merged into this dead-lettered message's delivery attempts."));
        }

        DeadLetterHistoryStatus status = gaps.Count > 0
            ? DeadLetterHistoryStatus.Partial
            : DeadLetterHistoryStatus.Complete;

        var sample = new DeadLetterSampleSummary(
            EntityPath: mainPath,
            DeadLetterEntityPath: dlqPath,
            SequenceNumber: query.SequenceNumber,
            OriginalSequenceNumber: targetGroup.MainSequenceNumber,
            EnqueuedAtUtc: liveRow?.EnqueuedTime,
            DeadLetteredAtUtc: targetGroup.DeadLetteredAtUtc,
            ExistsInDeadLetterQueue: liveRow is not null,
            DeadLetterDeliveryCount: liveRow?.DeliveryCount,
            ObservedDeliveryAttempts: allAttempts.Count,
            DeadLetterReason: liveReason,
            DeadLetterReasonOmitted: liveReasonOmitted,
            MessageId: BoundIdentifier(liveRow?.MessageId ?? targetGroup.MessageId),
            CorrelationId: BoundIdentifier(liveRow?.CorrelationId ?? targetGroup.CorrelationId),
            Subject: BoundIdentifier(liveRow?.Subject ?? targetGroup.Subject),
            InstanceId: targetGroup.InstanceId,
            ParentInstanceId: targetGroup.ParentInstanceId,
            RootInstanceId: targetGroup.RootInstanceId,
            Origin: origin);

        return new DeadLetterDeliveryHistory(
            snapshot.BrokerInstanceId,
            status,
            snapshot.Enabled,
            snapshot.Latest,
            snapshot.MissingThrough,
            sample,
            attempts,
            timeline,
            related,
            gaps,
            notes,
            AttemptsTruncated: attemptsTruncated,
            TimelineTruncated: timelineTruncated,
            RelatedTruncated: relatedTruncated);
    }

    private MessageSnapshot? TryPeekLiveDeadLetter(string mainPath, long sequenceNumber)
    {
        if (!_registry.TryGet(mainPath, out NativeEntityBinding? binding) ||
            binding.IsDeadLetter ||
            binding.RootQueue.TopicName is not null)
        {
            return null;
        }

        try
        {
            return binding.RootQueue.DeadLetterQueue
                .Inspect(fromSequenceNumber: sequenceNumber, maxMessages: 1, exact: true, includePayload: false)
                .Messages.SingleOrDefault();
        }
        catch (ObjectDisposedException)
        {
            return null;
        }
    }

    private static void ValidateDeadLetterQuery(
        DeadLetterDeliveryQuery? query,
        out string mainPath,
        out string dlqPath)
    {
        if (query is null ||
            string.IsNullOrWhiteSpace(query.EntityPath) ||
            query.SequenceNumber <= 0 ||
            query.MaxAttempts is < 1 or > 100 ||
            query.MaxEvents is < 1 or > 256 ||
            query.MaxRelated is < 1 or > 25)
        {
            throw InvalidDeadLetterHistory();
        }

        string trimmed = query.EntityPath.Trim();
        if (trimmed.EndsWith(DeadLetterSuffix, StringComparison.OrdinalIgnoreCase))
        {
            mainPath = trimmed[..^DeadLetterSuffix.Length];
        }
        else
        {
            mainPath = trimmed;
        }

        if (string.IsNullOrWhiteSpace(mainPath) || mainPath.Length + DeadLetterSuffix.Length > 512)
        {
            throw InvalidDeadLetterHistory();
        }

        dlqPath = mainPath + DeadLetterSuffix;
    }

    private static InstanceGroup? ResolveAndMaterializeTargetInstance(
        IReadOnlyList<DiagnosticEvent> events,
        MessageSnapshot? liveRow,
        string dlqPath,
        long sequenceNumber)
    {
        Guid? targetId = liveRow?.DiagnosticInstanceId;
        if (targetId is null)
        {
            Guid? matchedDeadLettered = null;
            Guid? matchedAnyDlqEvent = null;
            for (int i = 0; i < events.Count; i++)
            {
                DiagnosticEvent item = events[i];
                if (item.Kind == DiagnosticEventKind.FaultInjected ||
                    item.SequenceNumber != sequenceNumber ||
                    !string.Equals(item.EntityPath, dlqPath, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                matchedAnyDlqEvent = item.Message.InstanceId;
                if (item.Kind == DiagnosticEventKind.DeadLettered)
                {
                    matchedDeadLettered = item.Message.InstanceId;
                }
            }

            targetId = matchedDeadLettered ?? matchedAnyDlqEvent;
        }

        if (targetId is not { } chosenId)
        {
            return null;
        }

        InstanceGroup? group = null;
        for (int i = 0; i < events.Count; i++)
        {
            DiagnosticEvent item = events[i];
            if (item.Kind == DiagnosticEventKind.FaultInjected || item.Message.InstanceId != chosenId)
            {
                continue;
            }

            group ??= new InstanceGroup(item.Message);
            group.Add(item);
        }

        return group;
    }

    private static void IndexRelevantInstances(
        IReadOnlyList<DiagnosticEvent> events,
        InstanceGroup targetGroup,
        string mainPath,
        string dlqPath,
        string? messageId,
        out Dictionary<Guid, InstanceGroup> byInstance,
        out Dictionary<Guid, List<Guid>> childrenByParent)
    {
        Guid targetId = targetGroup.InstanceId;
        Guid targetRootId = targetGroup.RootInstanceId;
        bool checkMessageId = !string.IsNullOrEmpty(messageId);

        HashSet<Guid>? relevantOtherIds = null;
        for (int i = 0; i < events.Count; i++)
        {
            DiagnosticEvent item = events[i];
            if (item.Kind == DiagnosticEventKind.FaultInjected)
            {
                continue;
            }

            DiagnosticMessage message = item.Message;
            Guid instanceId = message.InstanceId;
            if (instanceId == targetId)
            {
                continue;
            }

            if (message.RootInstanceId == targetRootId)
            {
                (relevantOtherIds ??= []).Add(instanceId);
                continue;
            }

            if (checkMessageId &&
                string.Equals(message.MessageId, messageId, StringComparison.Ordinal) &&
                (string.Equals(item.EntityPath, mainPath, StringComparison.OrdinalIgnoreCase) ||
                 string.Equals(item.EntityPath, dlqPath, StringComparison.OrdinalIgnoreCase)))
            {
                (relevantOtherIds ??= []).Add(instanceId);
            }
        }

        byInstance = new Dictionary<Guid, InstanceGroup>(1 + (relevantOtherIds?.Count ?? 0))
        {
            [targetId] = targetGroup,
        };
        childrenByParent = [];
        if (targetGroup.ParentInstanceId is { } targetParentId)
        {
            childrenByParent[targetParentId] = [targetId];
        }

        if (relevantOtherIds is null)
        {
            return;
        }

        for (int i = 0; i < events.Count; i++)
        {
            DiagnosticEvent item = events[i];
            if (item.Kind == DiagnosticEventKind.FaultInjected)
            {
                continue;
            }

            Guid instanceId = item.Message.InstanceId;
            if (!relevantOtherIds.Contains(instanceId))
            {
                continue;
            }

            if (!byInstance.TryGetValue(instanceId, out InstanceGroup? group))
            {
                group = new InstanceGroup(item.Message);
                byInstance.Add(instanceId, group);
                if (item.Message.ParentInstanceId is { } parentId)
                {
                    if (!childrenByParent.TryGetValue(parentId, out List<Guid>? children))
                    {
                        children = [];
                        childrenByParent.Add(parentId, children);
                    }

                    children.Add(instanceId);
                }
            }

            group.Add(item);
        }
    }

    private static List<DeadLetterDeliveryAttempt> BuildAttempts(List<DiagnosticEvent> events)
    {
        var builders = new Dictionary<int, AttemptBuilder>();
        bool seenDeadLetter = false;

        foreach (DiagnosticEvent item in events)
        {
            bool isDlq = IsDeadLetterPath(item.EntityPath);

            if (item.Kind == DiagnosticEventKind.DeadLettered)
            {
                seenDeadLetter = true;
                if (item.DeliveryAttempt is int dlAttempt && dlAttempt > 0)
                {
                    AttemptBuilder builder = GetOrCreate(builders, dlAttempt);
                    builder.LedToDeadLetter = true;
                    if (builder.Outcome is null)
                    {
                        builder.Outcome = nameof(DiagnosticEventKind.DeadLettered);
                        builder.SettledAtUtc ??= item.TimestampUtc;
                    }

                    builder.Events.Add(ToTimelineEvent(item));
                }

                continue;
            }

            if (seenDeadLetter || isDlq || item.DeliveryAttempt is not int attempt || attempt <= 0)
            {
                continue;
            }

            AttemptBuilder current = GetOrCreate(builders, attempt);
            current.Events.Add(ToTimelineEvent(item));
            switch (item.Kind)
            {
                case DiagnosticEventKind.Delivered:
                case DiagnosticEventKind.DeferredRetrieved:
                    current.DeliveredAtUtc ??= item.TimestampUtc;
                    break;
                case DiagnosticEventKind.LockRenewed:
                    current.LockRenewalCount++;
                    break;
                case DiagnosticEventKind.Abandoned:
                case DiagnosticEventKind.LockExpired:
                case DiagnosticEventKind.Deferred:
                case DiagnosticEventKind.Completed:
                    current.Outcome = item.Kind.ToString();
                    current.SettledAtUtc = item.TimestampUtc;
                    break;
                case DiagnosticEventKind.ReceivedAndDeleted:
                    current.DeliveredAtUtc ??= item.TimestampUtc;
                    current.Outcome = item.Kind.ToString();
                    current.SettledAtUtc = item.TimestampUtc;
                    break;
                case DiagnosticEventKind.Expired:
                    current.Outcome ??= nameof(DiagnosticEventKind.Expired);
                    current.SettledAtUtc ??= item.TimestampUtc;
                    break;
            }
        }

        var ordered = new List<DeadLetterDeliveryAttempt>(builders.Count);
        foreach (int number in builders.Keys.Order())
        {
            AttemptBuilder builder = builders[number];
            ordered.Add(new DeadLetterDeliveryAttempt(
                AttemptNumber: number,
                DeliveredAtUtc: builder.DeliveredAtUtc,
                SettledAtUtc: builder.SettledAtUtc,
                Outcome: builder.Outcome,
                LockRenewed: builder.LockRenewalCount > 0,
                LockRenewalCount: builder.LockRenewalCount,
                LedToDeadLetter: builder.LedToDeadLetter,
                Events: builder.Events));
        }

        return ordered;

        static AttemptBuilder GetOrCreate(Dictionary<int, AttemptBuilder> map, int number)
        {
            if (!map.TryGetValue(number, out AttemptBuilder? builder))
            {
                builder = new AttemptBuilder();
                map.Add(number, builder);
            }

            return builder;
        }
    }

    private static List<DeadLetterTimelineEvent> BuildTimeline(List<DiagnosticEvent> events)
    {
        var timeline = new List<DeadLetterTimelineEvent>(events.Count);
        foreach (DiagnosticEvent item in events)
        {
            timeline.Add(ToTimelineEvent(item));
        }

        return timeline;
    }

    private static (DeadLetterDeliveryOrigin Origin, List<DeadLetterRelatedDelivery> Related) AnalyzeOriginAndRelated(
        InstanceGroup targetGroup,
        Dictionary<Guid, InstanceGroup> byInstance,
        Dictionary<Guid, List<Guid>> childrenByParent,
        DiagnosticSnapshot snapshot,
        string mainPath,
        string dlqPath,
        string? messageId,
        int maxRelatedAttempts)
    {
        var relatedEntries = new List<(DeadLetterRelatedDelivery Delivery, long FirstPosition)>();
        var lineageIds = new HashSet<Guid> { targetGroup.InstanceId };

        // 1. Walk ancestors to detect whether this message was created by a redrive.
        var priorDeadLetterAncestors = new List<InstanceGroup>();
        bool observedRedriveOrigin = targetGroup.HasRedrivePublishedSource;
        Guid? cursor = targetGroup.ParentInstanceId;
        int depth = 0;
        while (cursor is { } ancestorId && depth++ < MaxLineageDepth && lineageIds.Add(ancestorId))
        {
            if (!byInstance.TryGetValue(ancestorId, out InstanceGroup? ancestor))
            {
                break;
            }

            if (ancestor.HasRedrivenEvent || ancestor.HasRedrivePublishedSource)
            {
                observedRedriveOrigin = true;
            }

            if (ancestor.HasRedrivenEvent || ancestor.DeadLetteredAtUtc.HasValue)
            {
                priorDeadLetterAncestors.Add(ancestor);
            }

            cursor = ancestor.ParentInstanceId;
        }

        priorDeadLetterAncestors.Reverse();
        for (int i = 0; i < priorDeadLetterAncestors.Count; i++)
        {
            InstanceGroup ancestor = priorDeadLetterAncestors[i];
            DeadLetterRelatedKind kind = i == 0 && !ancestor.HasRedrivePublishedSource
                ? DeadLetterRelatedKind.OriginalDelivery
                : DeadLetterRelatedKind.PriorRedrive;
            relatedEntries.Add((BuildRelatedDelivery(ancestor, kind, maxRelatedAttempts),
                ancestor.Events[0].Cursor.Position));
        }

        // 2. Walk descendants to find later broker-observed redrives from this dead-lettered instance.
        if (targetGroup.HasRedrivenEvent || childrenByParent.ContainsKey(targetGroup.InstanceId))
        {
            var queue = new Queue<(Guid Id, int Depth)>();
            if (childrenByParent.TryGetValue(targetGroup.InstanceId, out List<Guid>? directChildren))
            {
                foreach (Guid childId in directChildren)
                {
                    if (lineageIds.Add(childId))
                    {
                        queue.Enqueue((childId, 1));
                    }
                }
            }

            while (queue.Count > 0)
            {
                (Guid currentId, int currentDepth) = queue.Dequeue();
                if (!byInstance.TryGetValue(currentId, out InstanceGroup? descendant))
                {
                    continue;
                }

                bool hasChildren = childrenByParent.TryGetValue(currentId, out List<Guid>? grandChildren) &&
                    grandChildren.Count > 0;
                if (hasChildren && currentDepth < MaxLineageDepth)
                {
                    foreach (Guid grandChild in grandChildren!)
                    {
                        if (lineageIds.Add(grandChild))
                        {
                            queue.Enqueue((grandChild, currentDepth + 1));
                        }
                    }
                }

                // Skip intermediate topic-publish markers that fanned out to subscription deliveries.
                bool isTopicRelay = hasChildren &&
                    descendant.MainSequenceNumber is null &&
                    descendant.DeadLetterSequenceNumber is null &&
                    !descendant.HasDeliveryOrSettlementEvent;
                if (!isTopicRelay)
                {
                    relatedEntries.Add((BuildRelatedDelivery(descendant, DeadLetterRelatedKind.LaterRedrive,
                        maxRelatedAttempts), descendant.Events[0].Cursor.Position));
                }
            }
        }

        // 3. Find separate sends to the same entity sharing the exact MessageId (e.g. copy-redrive).
        if (!string.IsNullOrEmpty(messageId))
        {
            foreach (InstanceGroup other in byInstance.Values)
            {
                if (lineageIds.Contains(other.InstanceId))
                {
                    continue;
                }

                if (!string.Equals(other.MessageId, messageId, StringComparison.Ordinal))
                {
                    continue;
                }

                if (!other.TouchesEntity(mainPath, dlqPath))
                {
                    continue;
                }

                relatedEntries.Add((BuildRelatedDelivery(other, DeadLetterRelatedKind.SeparateSendSameMessageId,
                    maxRelatedAttempts), other.Events[0].Cursor.Position));
            }
        }

        relatedEntries.Sort(static (left, right) =>
        {
            int byTime = left.Delivery.FirstObservedUtc.CompareTo(right.Delivery.FirstObservedUtc);
            return byTime != 0 ? byTime : left.FirstPosition.CompareTo(right.FirstPosition);
        });

        DeadLetterDeliveryOrigin origin;
        if (observedRedriveOrigin)
        {
            origin = DeadLetterDeliveryOrigin.Redrive;
        }
        else if (HasRetainedOrigin(targetGroup, byInstance))
        {
            origin = DeadLetterDeliveryOrigin.Original;
        }
        else if (snapshot.MissingThrough > 0 || !snapshot.Enabled)
        {
            origin = DeadLetterDeliveryOrigin.Unknown;
        }
        else
        {
            origin = DeadLetterDeliveryOrigin.Original;
        }

        var related = new List<DeadLetterRelatedDelivery>(relatedEntries.Count);
        foreach ((DeadLetterRelatedDelivery delivery, _) in relatedEntries)
        {
            related.Add(delivery);
        }

        return (origin, related);
    }

    private static DeadLetterRelatedDelivery BuildRelatedDelivery(
        InstanceGroup group,
        DeadLetterRelatedKind relationship,
        int maxAttempts)
    {
        List<DeadLetterDeliveryAttempt> allAttempts = BuildAttempts(group.Events);
        bool attemptsTruncated = allAttempts.Count > maxAttempts;
        List<DeadLetterDeliveryAttempt> boundedAttempts = attemptsTruncated
            ? allAttempts.GetRange(0, maxAttempts)
            : allAttempts;

        var outcomes = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (DiagnosticEvent item in group.Events)
        {
            string name = item.Kind.ToString();
            if (seen.Add(name))
            {
                outcomes.Add(name);
            }
        }

        return new DeadLetterRelatedDelivery(
            Relationship: relationship,
            InstanceId: group.InstanceId,
            EntityPath: group.PrimaryEntityPath,
            MainSequenceNumber: group.MainSequenceNumber,
            DeadLetterSequenceNumber: group.DeadLetterSequenceNumber,
            FirstObservedUtc: group.FirstObservedUtc,
            LastObservedUtc: group.LastObservedUtc,
            DeadLetteredAtUtc: group.DeadLetteredAtUtc,
            RedrivenAtUtc: group.RedrivenAtUtc,
            Attempts: boundedAttempts,
            Outcomes: outcomes,
            AttemptsTruncated: attemptsTruncated);
    }

    private static bool HasRetainedOrigin(
        InstanceGroup targetGroup,
        Dictionary<Guid, InstanceGroup> byInstance)
    {
        if (targetGroup.Events.Count == 0)
        {
            return false;
        }

        DiagnosticEvent first = targetGroup.Events[0];
        if (first.Kind is DiagnosticEventKind.Published or DiagnosticEventKind.Scheduled)
        {
            return true;
        }

        if (first.Kind is DiagnosticEventKind.Copied or DiagnosticEventKind.Forwarded or DiagnosticEventKind.DeadLetterForwarded)
        {
            Guid? parent = targetGroup.ParentInstanceId;
            int depth = 0;
            var visited = new HashSet<Guid> { targetGroup.InstanceId };
            while (parent is { } parentId && depth++ < MaxLineageDepth && visited.Add(parentId))
            {
                if (!byInstance.TryGetValue(parentId, out InstanceGroup? ancestor))
                {
                    return false;
                }

                if (ancestor.Events.Count > 0 &&
                    ancestor.Events[0].Kind is DiagnosticEventKind.Published or DiagnosticEventKind.Scheduled)
                {
                    return true;
                }

                parent = ancestor.ParentInstanceId;
            }
        }

        return false;
    }

    private static bool HasAttemptNumberGap(List<DeadLetterDeliveryAttempt> attempts)
    {
        for (int i = 1; i < attempts.Count; i++)
        {
            if (attempts[i].AttemptNumber != attempts[i - 1].AttemptNumber + 1)
            {
                return true;
            }
        }

        return false;
    }

    private static DeadLetterTimelineEvent ToTimelineEvent(DiagnosticEvent item) => new(
        Position: item.Cursor.Position,
        TimestampUtc: item.TimestampUtc,
        Outcome: item.Kind.ToString(),
        EntityPath: item.EntityPath,
        SourceEntityPath: item.SourceEntityPath,
        SequenceNumber: item.SequenceNumber,
        DeliveryAttempt: item.DeliveryAttempt,
        RuleName: item.RuleName,
        IsDeadLetterSubqueue: IsDeadLetterPath(item.EntityPath));

    private static bool IsDeadLetterPath(string? path) =>
        path is not null && path.EndsWith(DeadLetterSuffix, StringComparison.OrdinalIgnoreCase);

    private static (string? Reason, bool Omitted) BoundReason(string? reason)
    {
        if (string.IsNullOrWhiteSpace(reason))
        {
            return (null, false);
        }

        return reason.Length > MaxReasonLength ? (null, true) : (reason, false);
    }

    private static string? BoundIdentifier(string? value) =>
        value is { Length: > 0 and <= 128 } ? value : null;

    private static ManagementException InvalidDeadLetterHistory() =>
        new(ManagementError.InvalidRequest, "Invalid dead-letter delivery history query.");

    private sealed class AttemptBuilder
    {
        public DateTimeOffset? DeliveredAtUtc { get; set; }
        public DateTimeOffset? SettledAtUtc { get; set; }
        public string? Outcome { get; set; }
        public int LockRenewalCount { get; set; }
        public bool LedToDeadLetter { get; set; }
        public List<DeadLetterTimelineEvent> Events { get; } = [];
    }

    private sealed class InstanceGroup(DiagnosticMessage message)
    {
        public Guid InstanceId { get; } = message.InstanceId;
        public Guid? ParentInstanceId { get; } = message.ParentInstanceId;
        public Guid RootInstanceId { get; } = message.RootInstanceId;
        public string? MessageId { get; } = message.MessageId;
        public string? CorrelationId { get; } = message.CorrelationId;
        public string? Subject { get; } = message.Subject;
        public List<DiagnosticEvent> Events { get; } = [];
        public DateTimeOffset FirstObservedUtc { get; private set; }
        public DateTimeOffset LastObservedUtc { get; private set; }
        public string? PrimaryEntityPath { get; private set; }
        public long? MainSequenceNumber { get; private set; }
        public long? DeadLetterSequenceNumber { get; private set; }
        public DateTimeOffset? DeadLetteredAtUtc { get; private set; }
        public DateTimeOffset? RedrivenAtUtc { get; private set; }
        public bool HasRedrivenEvent { get; private set; }
        public bool HasRedrivePublishedSource { get; private set; }
        public bool HasDeliveryOrSettlementEvent { get; private set; }

        public void Add(DiagnosticEvent item)
        {
            if (Events.Count == 0)
            {
                FirstObservedUtc = item.TimestampUtc;
            }

            LastObservedUtc = item.TimestampUtc;
            Events.Add(item);

            bool isDlq = IsDeadLetterPath(item.EntityPath);
            if (!isDlq)
            {
                if (PrimaryEntityPath is null && item.EntityPath is { Length: > 0 })
                {
                    PrimaryEntityPath = item.EntityPath;
                }

                if (MainSequenceNumber is null && item.SequenceNumber is > 0)
                {
                    MainSequenceNumber = item.SequenceNumber;
                }
            }
            else if (item.SequenceNumber is > 0)
            {
                DeadLetterSequenceNumber ??= item.SequenceNumber;
            }

            if (item.Kind == DiagnosticEventKind.DeadLettered)
            {
                DeadLetteredAtUtc = item.TimestampUtc;
                if (item.SequenceNumber is > 0)
                {
                    DeadLetterSequenceNumber = item.SequenceNumber;
                }
            }
            else if (item.Kind == DiagnosticEventKind.Redriven)
            {
                HasRedrivenEvent = true;
                RedrivenAtUtc = item.TimestampUtc;
            }
            else if (item.Kind == DiagnosticEventKind.Published && IsDeadLetterPath(item.SourceEntityPath))
            {
                HasRedrivePublishedSource = true;
            }

            if (item.Kind is DiagnosticEventKind.Delivered or DiagnosticEventKind.Abandoned
                or DiagnosticEventKind.LockExpired or DiagnosticEventKind.Deferred
                or DiagnosticEventKind.DeferredRetrieved or DiagnosticEventKind.Completed
                or DiagnosticEventKind.ReceivedAndDeleted or DiagnosticEventKind.DeadLettered)
            {
                HasDeliveryOrSettlementEvent = true;
            }
        }

        public bool TouchesEntity(string mainPath, string dlqPath)
        {
            foreach (DiagnosticEvent item in Events)
            {
                if (string.Equals(item.EntityPath, mainPath, StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(item.EntityPath, dlqPath, StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
            }

            return false;
        }
    }
}
