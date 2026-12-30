using ServiceBusLite.Broker.Diagnostics;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    private readonly record struct RoutedDiagnosticOptions(
        DiagnosticMessage? BatchPublication,
        DiagnosticMessage? RedriveParent,
        string? SourceEntityPath,
        DiagnosticEventKind? MoveKind,
        bool RecordQueueBody,
        bool RecordUnmatched);

    /// <summary>Optional broker-lifetime history shared by related queues and their dead letters.</summary>
    public DiagnosticHistory? History { get; init; }

    /// <summary>Optional broker-lifetime flow tracer shared by related queues and their dead letters.</summary>
    internal MessageFlowTracker? FlowTracker { get; init; }

    internal static void StartFlow(MessageQueue queue, Message message)
    {
        if (queue.FlowTracker is not { } tracker)
        {
            return;
        }

        if (message.FlowId is not { } flowId)
        {
            flowId = MessageFlowTracker.NewFlowId();
            message.FlowId = flowId;
        }

        Guid branchId = message.BranchId ??= flowId;
        if (message.FlowStarted)
        {
            return;
        }

        message.FlowStarted = true;
        tracker.Record(new MessageFlowRecord(
            flowId,
            MessageFlowStepKind.Published,
            message.MessageId,
            message.CorrelationId,
            null,
            queue.TopicName ?? queue.Name,
            queue.TopicName,
            null,
            null,
            null,
            null,
            null,
            null,
            BranchId: branchId,
            Subject: message.Subject));
    }

    internal static DiagnosticMessage CreateDiagnosticMessage(Message message)
    {
        var trace = DiagnosticTraceContext.Extract(message.UserProperties);
        return new DiagnosticMessage(message.MessageId, message.CorrelationId, message.Subject,
            trace?.TraceId, trace?.Source);
    }

    internal static DiagnosticMessage CreateDiagnosticChild(DiagnosticMessage parent, Message message) =>
        parent.CreateCopy(message.MessageId, message.CorrelationId, message.Subject);

    private static DiagnosticMessage CreateDiagnosticIdentity(DiagnosticMessage? parent, Message message) =>
        parent is not null ? CreateDiagnosticChild(parent, message) : CreateDiagnosticMessage(message);

    private static DiagnosticMessage? RecordForwardChain(
        Message message,
        IReadOnlyList<DiagnosticForwardHop> hops,
        DiagnosticMessage? fallbackPublication,
        ref HashSet<Guid>? recorded,
        string? fallbackSourceEntityPath = null)
    {
        var firstHop = hops[0];
        var parent = message.DiagnosticParent ?? fallbackPublication;
        DiagnosticMessage? current = firstHop.StepIdentity;
        if (firstHop.History is { } firstHistory)
        {
            current ??= CreateDiagnosticIdentity(parent, message);
            recorded ??= [];
            if (recorded.Add(current.InstanceId))
            {
                if (firstHop.CopyRule is { } copyRule)
                {
                    firstHistory.Record(Copied, current, firstHop.SourceEntityPath, ruleName: copyRule,
                        body: message.DiagnosticBody);
                }
                else
                {
                    firstHistory.Record(Published, current, firstHop.SourceEntityPath, body: message.DiagnosticBody,
                        sourceEntityPath: fallbackSourceEntityPath);
                }
            }
        }

        for (var i = 0; i < hops.Count - 1; i++)
        {
            var hop = hops[i];
            var nextHop = hops[i + 1];
            if (nextHop.History is { } stepHistory)
            {
                var next = nextHop.StepIdentity ??
                    (current is not null
                        ? CreateDiagnosticChild(current, message)
                        : CreateDiagnosticIdentity(parent, message));
                recorded ??= [];
                if (recorded.Add(next.InstanceId))
                {
                    stepHistory.Record(hop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                        next, hop.TargetEntityPath, body: message.DiagnosticBody,
                        sourceEntityPath: hop.SourceEntityPath);
                }

                current = next;
            }
            else if (nextHop.StepIdentity is { } explicitNext)
            {
                current = explicitNext;
            }
        }

        return current;
    }

    private static DiagnosticMessage? RecordForwardedSourceChain(
        Message message,
        bool isMove,
        DiagnosticMessage? fallbackPublication,
        HashSet<Guid> recorded,
        string? fallbackSourceEntityPath)
    {
        var chain = new List<MessageQueue>();
        for (var hop = message.ForwardedThrough; hop is not null; hop = hop.Previous)
        {
            chain.Add(hop.Queue);
        }

        chain.Reverse();
        DiagnosticMessage? current = null;
        for (var i = 0; i < chain.Count; i++)
        {
            var hopQueue = chain[i];
            if (hopQueue.History is not { } hopHistory)
            {
                continue;
            }

            if (i == 0)
            {
                if (isMove)
                {
                    current = fallbackPublication;
                    continue;
                }

                var parent = message.DiagnosticParent ?? fallbackPublication;
                current = message.DiagnosticIdentity ?? CreateDiagnosticIdentity(parent, message);
                if (recorded.Add(current.InstanceId))
                {
                    if (message.CopyRule is { } copyRule)
                    {
                        hopHistory.Record(Copied, current, hopQueue.Name, ruleName: copyRule,
                            body: message.DiagnosticBody);
                    }
                    else
                    {
                        hopHistory.Record(Published, current, hopQueue.Name, body: message.DiagnosticBody,
                            sourceEntityPath: fallbackSourceEntityPath);
                    }
                }
            }
            else
            {
                current = current is not null
                    ? CreateDiagnosticChild(current, message)
                    : CreateDiagnosticIdentity(message.DiagnosticParent ?? fallbackPublication, message);
                if (recorded.Add(current.InstanceId))
                {
                    hopHistory.Record(Forwarded, current, hopQueue.Name, body: message.DiagnosticBody,
                        sourceEntityPath: chain[i - 1].Name);
                }
            }
        }

        return current;
    }

    private static void RecordRoutedTarget(
        in RoutedDiagnosticOptions options,
        MessageQueue queue,
        Message message,
        DateTimeOffset? due,
        Entry? entry,
        ref DiagnosticMessage? topicPublication,
        ref HashSet<Guid>? recorded)
    {
        var isMove = options.MoveKind.HasValue;
        var chainSource = isMove ? null : options.SourceEntityPath;
        bool isTopicDerived = message.TopicCopy || message.CopyRule is not null ||
            message.ForwardHops is [{ CopyRule: not null }, ..];

        if (message.PublishTopic is { } topic)
        {
            var inheritedTopic = isTopicDerived ? topicPublication : null;
            topicPublication = null;
            var chainFallback = isMove
                ? options.BatchPublication
                : inheritedTopic ?? options.BatchPublication ?? options.RedriveParent;
            var topicHistory = queue.History;

            if (message.ForwardHops.Count > 0)
            {
                var prior = RecordForwardChain(message, message.ForwardHops,
                    chainFallback, ref recorded, chainSource);
                if (topicHistory is not null)
                {
                    var topicIdentity = message.DiagnosticIdentity ??
                        (prior is not null
                            ? CreateDiagnosticChild(prior, message)
                            : CreateDiagnosticIdentity(chainFallback, message));
                    recorded ??= [];
                    if (recorded.Add(topicIdentity.InstanceId))
                    {
                        var lastHop = message.ForwardHops[^1];
                        topicHistory.Record(lastHop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                            topicIdentity, topic, body: message.DiagnosticBody,
                            sourceEntityPath: lastHop.SourceEntityPath);
                    }

                    topicPublication = topicIdentity;
                }
                else
                {
                    topicPublication = prior ?? message.DiagnosticParent ?? chainFallback;
                }
            }
            else
            {
                DiagnosticMessage? forwardedPrior = null;
                if (!isMove && message.ForwardedThrough is not null && FindForwardedHistory(message) is not null)
                {
                    recorded ??= [];
                    forwardedPrior = RecordForwardedSourceChain(message, isMove, chainFallback, recorded, chainSource);
                }

                if (topicHistory is not null)
                {
                    var topicParent = isMove ? options.BatchPublication : options.RedriveParent;
                    var topicIdentity = message.DiagnosticIdentity ??
                        (forwardedPrior is not null
                            ? CreateDiagnosticChild(forwardedPrior, message)
                            : CreateDiagnosticIdentity(topicParent, message));
                    if (recorded is null || recorded.Add(topicIdentity.InstanceId))
                    {
                        topicHistory.Record(
                            options.MoveKind ?? (message.ForwardedThrough is not null ? Forwarded : Published),
                            topicIdentity,
                            topic,
                            body: message.DiagnosticBody,
                            sourceEntityPath: message.ForwardedThrough?.Queue.Name ?? options.SourceEntityPath);
                    }

                    topicPublication = topicIdentity;
                }
                else
                {
                    topicPublication = forwardedPrior ?? message.DiagnosticParent ?? chainFallback;
                }
            }

            if (topicHistory is not null && options.RecordUnmatched && message.DiagnosticUnmatched)
            {
                topicHistory.Record(Unmatched, topicPublication!, topic);
            }

            return;
        }

        if (!isTopicDerived)
        {
            topicPublication = null;
        }

        if (entry is null)
        {
            return;
        }

        var activePublication = (isTopicDerived ? topicPublication : null) ?? options.BatchPublication;
        var targetChainFallback = isMove ? activePublication : activePublication ?? options.RedriveParent;
        var body = options.RecordQueueBody ? message.DiagnosticBody : null;
        if (message.ForwardHops.Count > 0)
        {
            var prior = RecordForwardChain(message, message.ForwardHops,
                targetChainFallback, ref recorded, chainSource);

            if (queue.History is not null)
            {
                entry.Identity = prior is not null
                    ? CreateDiagnosticChild(prior, entry.Message)
                    : CreateDiagnosticIdentity(message.DiagnosticParent ?? targetChainFallback, entry.Message);
                var lastHop = message.ForwardHops[^1];
                queue.Record(entry, lastHop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                    body: body, recordFlow: false, sourceEntityPath: lastHop.SourceEntityPath);
            }
        }
        else
        {
            DiagnosticMessage? forwardedPrior = null;
            if (message.ForwardedThrough is not null && FindForwardedHistory(message) is not null)
            {
                recorded ??= [];
                forwardedPrior = RecordForwardedSourceChain(message, isMove, targetChainFallback, recorded, chainSource);
            }

            if (queue.History is not null)
            {
                if (message.ForwardedThrough is null && message.CopyRule is { } rule &&
                    (message.DiagnosticParent ?? activePublication) is { } copyParent)
                {
                    entry.Identity = CreateDiagnosticChild(copyParent, entry.Message);
                    queue.Record(entry, Copied, rule, body: body, recordFlow: false);
                }
                else
                {
                    entry.Identity = forwardedPrior is not null
                        ? CreateDiagnosticChild(forwardedPrior, entry.Message)
                        : isMove
                            ? CreateDiagnosticIdentity(message.DiagnosticParent ?? activePublication, entry.Message)
                            : entry.Identity ?? message.DiagnosticIdentity ??
                              CreateDiagnosticIdentity(options.RedriveParent, entry.Message);
                    var kind = options.MoveKind ??
                        (message.ForwardedThrough is not null ? Forwarded : (due.HasValue ? Scheduled : Published));
                    queue.Record(entry, kind, body: body, recordFlow: false,
                        sourceEntityPath: message.ForwardedThrough?.Queue.Name ?? options.SourceEntityPath);
                }
            }
        }
    }

    private static void RecordRoutedTargetFlow(MessageQueue queue, Message message, Entry? entry)
    {
        if (entry is null || queue.FlowTracker is null)
        {
            return;
        }

        var rule = message.ForwardedThrough is null && message.ForwardHops.Count == 0 ? message.CopyRule : null;
        queue.RecordFlow(entry, rule is not null ? Copied : Published, rule);
    }

    private static DiagnosticHistory? FindForwardedHistory(Message message)
    {
        for (var index = 0; index < message.ForwardHops.Count; index++)
        {
            if (message.ForwardHops[index].History is { } hopHistory)
            {
                return hopHistory;
            }
        }

        DiagnosticHistory? earliest = null;
        for (var hop = message.ForwardedThrough; hop is not null; hop = hop.Previous)
        {
            if (hop.Queue.History is { } queueHistory)
            {
                earliest = queueHistory;
            }
        }

        return earliest;
    }

    private static bool HasForwardedFlowTracker(Message message)
    {
        for (var hop = message.ForwardedThrough; hop is not null; hop = hop.Previous)
        {
            if (hop.Queue.FlowTracker is not null)
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasHistory(MessageQueue first, in RoutedPlan plan)
    {
        if (first.History is not null)
        {
            return true;
        }

        for (var index = 0; index < plan.Targets.Count; index++)
        {
            var (queue, message, _) = plan.Targets[index];
            if (queue.History is not null || FindForwardedHistory(message) is not null)
            {
                return true;
            }
        }

        if (plan.Probes is not null)
        {
            for (var index = 0; index < plan.Probes.Count; index++)
            {
                if (plan.Probes[index].Context.DiagnosticHistory is not null)
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static bool HasDiagnostics(MessageQueue first, in RoutedPlan plan)
    {
        if (first.History is not null || first.FlowTracker is not null)
        {
            return true;
        }

        for (var index = 0; index < plan.Targets.Count; index++)
        {
            var (queue, message, _) = plan.Targets[index];
            if (queue.History is not null || queue.FlowTracker is not null ||
                FindForwardedHistory(message) is not null || HasForwardedFlowTracker(message))
            {
                return true;
            }
        }

        if (plan.Probes is not null)
        {
            for (var index = 0; index < plan.Probes.Count; index++)
            {
                if (plan.Probes[index].Context.DiagnosticHistory is not null)
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static bool HasTargetFlowTracker(in RoutedPlan plan)
    {
        for (var index = 0; index < plan.Targets.Count; index++)
        {
            if (plan.Targets[index].Queue.FlowTracker is not null)
            {
                return true;
            }
        }

        return false;
    }

    private static Guid? FindTargetFlowId(in RoutedPlan plan)
    {
        for (var index = 0; index < plan.Targets.Count; index++)
        {
            if (plan.Targets[index].Message.FlowId is { } targetFlowId)
            {
                return targetFlowId;
            }
        }

        return null;
    }

    private void Record(Entry entry, DiagnosticEventKind kind, string? rule = null, bool nextAttempt = false,
        long? sequence = null, byte[]? body = null, string? reason = null, string? detail = null, bool recordFlow = true,
        string? sourceEntityPath = null)
    {
        if (History is { } history)
        {
            if (entry.Identity is null)
            {
                if (_activeCheckpoints is not null)
                {
                    RecordEntryMutation(entry);
                }

                entry.Identity = CreateDiagnosticMessage(entry.Message);
            }

            var attempt = entry.PriorAttempts + entry.DeliveryCount + (nextAttempt ? 1 : 0);
            history.Record(kind, entry.Identity, TopicName ?? Name, sequence ?? entry.SequenceNumber,
                attempt == 0 ? null : attempt, rule, body, sourceEntityPath: sourceEntityPath);
        }

        if (recordFlow && FlowTracker is not null)
        {
            RecordFlow(entry, kind, rule, sequence, reason, detail);
        }
    }

    private void RecordFlow(Entry entry, DiagnosticEventKind kind, string? rule = null, long? sequence = null,
        string? reason = null, string? detail = null)
    {
        if (FlowTracker is not { } tracker || MapFlowKind(kind, entry.State) is not { } flowKind)
        {
            return;
        }

        Message message = entry.Message;
        if (message.FlowId is not { } flowId)
        {
            if (_activeCheckpoints is not null)
            {
                RecordEntryMutation(entry);
            }

            flowId = MessageFlowTracker.NewFlowId();
            message.FlowId = flowId;
            message.FlowStarted = true;
        }

        if (message.BranchId is null && _activeCheckpoints is not null)
        {
            RecordEntryMutation(entry);
        }

        Guid branchId = message.BranchId ??= flowId;
        tracker.Record(new MessageFlowRecord(
            flowId,
            flowKind,
            message.MessageId,
            message.CorrelationId,
            IsDeadLetterQueue ? RootQueue.Name : null,
            TopicName ?? Name,
            TopicName,
            null,
            kind is DiagnosticEventKind.Copied ? rule : null,
            null,
            sequence ?? entry.SequenceNumber,
            reason ?? message.DeadLetterReason,
            detail ?? message.DeadLetterDescription,
            BranchId: branchId,
            Subject: message.Subject));
    }

    private static MessageFlowStepKind? MapFlowKind(DiagnosticEventKind kind, MessageState state) => kind switch
    {
        Published or Copied or Forwarded or DeadLetterForwarded =>
            state == MessageState.Scheduled ? MessageFlowStepKind.Scheduled : MessageFlowStepKind.Enqueued,
        Scheduled => MessageFlowStepKind.Scheduled,
        Activated => MessageFlowStepKind.Activated,
        Cancelled => MessageFlowStepKind.Cancelled,
        Delivered => MessageFlowStepKind.Received,
        LockRenewed => MessageFlowStepKind.LockRenewed,
        Abandoned => MessageFlowStepKind.Abandoned,
        LockExpired => MessageFlowStepKind.LockExpired,
        Deferred => MessageFlowStepKind.Deferred,
        DeferredRetrieved => MessageFlowStepKind.DeferredRetrieved,
        Completed => MessageFlowStepKind.Completed,
        ReceivedAndDeleted => MessageFlowStepKind.ReceivedAndDeleted,
        Expired => MessageFlowStepKind.Expired,
        DeadLettered => MessageFlowStepKind.DeadLettered,
        Removed => MessageFlowStepKind.Removed,
        _ => null,
    };

    private void RecordRemovals()
    {
        if (History is null && FlowTracker is null)
        {
            return;
        }

        foreach (var entry in _orderedMessages)
        {
            Record(entry, Removed);
        }

        _deadLetterQueue?.RecordRemovals();
    }

    private static void RecordBatchDiagnostics(
        MessageQueue first,
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> batch,
        in RoutedPlan plan,
        bool[] accepted,
        bool[] dropped,
        Entry? consumed)
    {
        if (!HasDiagnostics(first, plan))
        {
            return;
        }

        var sourceHistory = first.History;
        DiagnosticMessage? publication = null;
        DiagnosticMessage? redriveParent = null;
        string? redriveSource = null;
        HashSet<Guid>? recorded = null;
        if (consumed is { State: MessageState.Scheduled })
        {
            first.Record(consumed, Activated);
            if (sourceHistory is not null)
            {
                publication = consumed.Identity;
                if (batch.Count == 0 && first.TopicName is not null)
                {
                    first.Record(consumed, Unmatched);
                }

                if (publication is not null)
                {
                    (recorded ??= []).Add(publication.InstanceId);
                }
            }
        }
        else if (consumed is not null)
        {
            first.Record(consumed, Redriven);
            if (sourceHistory is not null)
            {
                redriveParent = consumed.Identity;
                redriveSource = first.Name;
                if (redriveParent is not null)
                {
                    (recorded ??= []).Add(redriveParent.InstanceId);
                }
            }
        }

        if (HasHistory(first, plan))
        {
            DiagnosticMessage? topicPublication = null;
            var routingOptions = new RoutedDiagnosticOptions(
                BatchPublication: publication,
                redriveParent,
                redriveSource,
                MoveKind: null,
                RecordQueueBody: true,
                RecordUnmatched: true);
            HashSet<int>? recordedSuppressions = null;
            for (var index = 0; index < plan.Targets.Count; index++)
            {
                if (dropped.Length > 0 && dropped[index])
                {
                    int probe = plan.ItemProbes![index]!.Value;
                    while (plan.Probes![probe].Probe.DependsOn is { } dependency && !accepted[dependency])
                    {
                        probe = dependency;
                    }

                    if ((recordedSuppressions ??= []).Add(probe) &&
                        plan.Probes[probe].Context.DiagnosticHistory is { } suppressedHistory)
                    {
                        var droppedMessage = plan.Targets[index].Message;
                        var identity = droppedMessage.DiagnosticIdentity ??
                            CreateDiagnosticIdentity(droppedMessage.DiagnosticParent, droppedMessage);
                        suppressedHistory.Record(DuplicateSuppressed, identity, plan.Probes[probe].Context.Key);
                    }

                    continue;
                }

                var (queue, message, due) = plan.Targets[index];
                var entry = plan.Entries[index];
                RecordRoutedTarget(routingOptions, queue, message, due, entry, ref topicPublication, ref recorded);
                RecordRoutedTargetFlow(queue, message, entry);
            }

            return;
        }

        for (var index = 0; index < plan.Targets.Count; index++)
        {
            if (dropped.Length > 0 && dropped[index])
            {
                continue;
            }

            var (queue, message, _) = plan.Targets[index];
            RecordRoutedTargetFlow(queue, message, plan.Entries[index]);
        }
    }

    private void RecordMoveSourceDiagnostics(
        Entry sourceEntry,
        long sourceSequence,
        in RoutedPlan plan,
        string? reason,
        string? description,
        DiagnosticEventKind? release,
        bool expired,
        bool deadLetter,
        out Guid? flowId,
        out Guid? sourceBranchId)
    {
        flowId = null;
        sourceBranchId = null;
        if (FlowTracker is not null || HasTargetFlowTracker(plan))
        {
            if (_activeCheckpoints is not null)
            {
                RecordEntryMutation(sourceEntry);
            }

            flowId = sourceEntry.Message.FlowId ??= FindTargetFlowId(plan) ?? MessageFlowTracker.NewFlowId();
            sourceBranchId = sourceEntry.Message.BranchId ??= flowId.Value;
            sourceEntry.Message.FlowStarted = true;
            if (deadLetter && FlowTracker is { } tracker)
            {
                tracker.Record(new MessageFlowRecord(
                    flowId.Value,
                    MessageFlowStepKind.DeadLettered,
                    sourceEntry.Message.MessageId,
                    sourceEntry.Message.CorrelationId,
                    null,
                    Name,
                    TopicName,
                    null,
                    null,
                    null,
                    sourceSequence,
                    reason,
                    description,
                    BranchId: sourceBranchId,
                    Subject: sourceEntry.Message.Subject));
            }
        }

        if (History is not null)
        {
            sourceEntry.Identity ??= CreateDiagnosticMessage(sourceEntry.Message);
        }

        if (deadLetter)
        {
            Record(sourceEntry, DeadLettered, sequence: sourceSequence, reason: reason, detail: description,
                recordFlow: false);
            if (release.HasValue)
            {
                Record(sourceEntry, release.Value, sequence: sourceSequence);
            }

            if (expired)
            {
                Record(sourceEntry, Expired, sequence: sourceSequence);
            }
        }
        else
        {
            Record(sourceEntry, Removed, sequence: sourceSequence);
        }
    }

    private void RecordDeadLetterForwardedFlow(
        MessageQueue queue,
        Entry entry,
        Guid forwardedFlowId,
        Guid? sourceBranchId,
        string? reason,
        string? description)
    {
        if ((queue.FlowTracker ?? FlowTracker) is not { } targetTracker)
        {
            return;
        }

        Guid targetBranchId = entry.Message.BranchId ?? sourceBranchId ?? forwardedFlowId;
        Guid? parentBranchId = targetBranchId == sourceBranchId ? null : sourceBranchId;
        targetTracker.Record(new MessageFlowRecord(
            forwardedFlowId,
            MessageFlowStepKind.DeadLetterForwarded,
            entry.Message.MessageId,
            entry.Message.CorrelationId,
            Name,
            queue.Name,
            queue.TopicName,
            null,
            null,
            null,
            entry.SequenceNumber,
            reason,
            description,
            BranchId: targetBranchId,
            ParentBranchId: parentBranchId,
            Subject: entry.Message.Subject));
    }

    private void RecordMoveTargetDiagnostics(
        Entry sourceEntry,
        in RoutedPlan plan,
        bool[] dropped,
        bool deadLetter)
    {
        if (HasHistory(this, plan))
        {
            HashSet<Guid>? recorded = null;
            if (sourceEntry.Identity is { } srcId)
            {
                recorded = [srcId.InstanceId];
            }

            DiagnosticMessage? topicPublication = null;
            var routingOptions = new RoutedDiagnosticOptions(
                BatchPublication: sourceEntry.Identity,
                RedriveParent: null,
                SourceEntityPath: Name,
                MoveKind: deadLetter ? DeadLetterForwarded : Forwarded,
                RecordQueueBody: false,
                RecordUnmatched: false);
            for (var index = 0; index < plan.Targets.Count; index++)
            {
                if (dropped.Length > 0 && dropped[index])
                {
                    continue;
                }

                var (queue, message, due) = plan.Targets[index];
                var entry = plan.Entries[index];
                RecordRoutedTarget(routingOptions, queue, message, due, entry, ref topicPublication, ref recorded);
                RecordRoutedTargetFlow(queue, message, entry);
            }

            return;
        }

        for (var index = 0; index < plan.Targets.Count; index++)
        {
            if (dropped.Length > 0 && dropped[index])
            {
                continue;
            }

            var (queue, message, _) = plan.Targets[index];
            RecordRoutedTargetFlow(queue, message, plan.Entries[index]);
        }
    }
}
