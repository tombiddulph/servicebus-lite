using ServiceBusLite.Broker.Diagnostics;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    private readonly record struct RoutedDiagnosticOptions(
        DiagnosticHistory History,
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

    private static DiagnosticMessage RecordForwardChain(
        DiagnosticHistory history,
        Message message,
        IReadOnlyList<DiagnosticForwardHop> hops,
        DiagnosticMessage? fallbackPublication,
        HashSet<Guid> recorded,
        string? fallbackSourceEntityPath = null)
    {
        var firstHop = hops[0];
        var parent = message.DiagnosticParent ?? fallbackPublication;
        var current = firstHop.StepIdentity ?? CreateDiagnosticIdentity(parent, message);
        if (recorded.Add(current.InstanceId))
        {
            if (firstHop.CopyRule is { } copyRule)
            {
                history.Record(Copied, current, firstHop.SourceEntityPath, ruleName: copyRule,
                    body: message.DiagnosticBody);
            }
            else
            {
                history.Record(Published, current, firstHop.SourceEntityPath, body: message.DiagnosticBody,
                    sourceEntityPath: fallbackSourceEntityPath);
            }
        }

        for (var i = 0; i < hops.Count - 1; i++)
        {
            var hop = hops[i];
            var next = hops[i + 1].StepIdentity ?? CreateDiagnosticChild(current, message);
            if (recorded.Add(next.InstanceId))
            {
                history.Record(hop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                    next, hop.TargetEntityPath, body: message.DiagnosticBody,
                    sourceEntityPath: hop.SourceEntityPath);
            }

            current = next;
        }

        return current;
    }

    private static void RecordRoutedTarget(
        in RoutedDiagnosticOptions options,
        MessageQueue queue,
        Message message,
        DateTimeOffset? due,
        Entry? entry,
        ref DiagnosticMessage? publication,
        ref HashSet<Guid>? recorded)
    {
        var history = options.History;
        var isMove = options.MoveKind.HasValue;
        var chainFallback = isMove ? publication : publication ?? options.RedriveParent;
        var chainSource = isMove ? null : options.SourceEntityPath;

        if (message.PublishTopic is { } topic)
        {
            if (message.ForwardHops.Count > 0)
            {
                recorded ??= [];
                var prior = RecordForwardChain(history, message, message.ForwardHops,
                    chainFallback, recorded, chainSource);
                var topicIdentity = message.DiagnosticIdentity ?? CreateDiagnosticChild(prior, message);
                if (recorded.Add(topicIdentity.InstanceId))
                {
                    var lastHop = message.ForwardHops[^1];
                    history.Record(lastHop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                        topicIdentity, topic, body: message.DiagnosticBody,
                        sourceEntityPath: lastHop.SourceEntityPath);
                }

                publication = topicIdentity;
            }
            else
            {
                var topicParent = isMove ? publication : options.RedriveParent;
                var topicIdentity = message.DiagnosticIdentity ??
                    CreateDiagnosticIdentity(topicParent, message);
                if (recorded is null || recorded.Add(topicIdentity.InstanceId))
                {
                    history.Record(options.MoveKind ?? Published, topicIdentity, topic,
                        body: message.DiagnosticBody, sourceEntityPath: options.SourceEntityPath);
                }

                publication = topicIdentity;
            }

            if (options.RecordUnmatched && message.DiagnosticUnmatched)
            {
                history.Record(Unmatched, publication, topic);
            }

            return;
        }

        if (entry is null)
        {
            return;
        }

        var body = options.RecordQueueBody ? message.DiagnosticBody : null;
        if (message.ForwardHops.Count > 0)
        {
            recorded ??= [];
            var prior = RecordForwardChain(history, message, message.ForwardHops,
                chainFallback, recorded, chainSource);
            entry.Identity = CreateDiagnosticChild(prior, entry.Message);
            var lastHop = message.ForwardHops[^1];
            queue.Record(entry, lastHop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                body: body, sourceEntityPath: lastHop.SourceEntityPath);
        }
        else if (message.CopyRule is { } rule && (message.DiagnosticParent ?? publication) is { } copyParent)
        {
            entry.Identity = CreateDiagnosticChild(copyParent, entry.Message);
            queue.Record(entry, Copied, rule, body: body);
        }
        else
        {
            entry.Identity = isMove
                ? CreateDiagnosticIdentity(message.DiagnosticParent ?? publication, entry.Message)
                : entry.Identity ?? message.DiagnosticIdentity ??
                  CreateDiagnosticIdentity(options.RedriveParent, entry.Message);
            queue.Record(entry, options.MoveKind ?? (due.HasValue ? Scheduled : Published),
                body: body, sourceEntityPath: options.SourceEntityPath);
        }
    }

    private void Record(Entry entry, DiagnosticEventKind kind, string? rule = null, bool nextAttempt = false,
        long? sequence = null, byte[]? body = null, string? reason = null, string? detail = null, bool recordFlow = true,
        string? sourceEntityPath = null)
    {
        if (History is null && FlowTracker is null)
        {
            return;
        }

        entry.Identity ??= CreateDiagnosticMessage(entry.Message);
        if (History is { } history)
        {
            var attempt = entry.PriorAttempts + entry.DeliveryCount + (nextAttempt ? 1 : 0);
            history.Record(kind, entry.Identity, TopicName ?? Name, sequence ?? entry.SequenceNumber,
                attempt == 0 ? null : attempt, rule, body, sourceEntityPath: sourceEntityPath);
        }

        if (recordFlow)
        {
            RecordFlow(entry, kind, rule, sequence, reason, detail);
        }
    }

    private void RecordFlow(Entry entry, DiagnosticEventKind kind, string? rule, long? sequence,
        string? reason, string? detail)
    {
        if (FlowTracker is not { } tracker || MapFlowKind(kind) is not { } flowKind)
        {
            return;
        }

        Message message = entry.Message;
        if (message.FlowId is not { } flowId)
        {
            flowId = MessageFlowTracker.NewFlowId();
            message.FlowId = flowId;
            message.FlowStarted = true;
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

    private static MessageFlowStepKind? MapFlowKind(DiagnosticEventKind kind) => kind switch
    {
        Published => MessageFlowStepKind.Enqueued,
        Copied => MessageFlowStepKind.Enqueued,
        Forwarded => MessageFlowStepKind.Enqueued,
        DeadLetterForwarded => MessageFlowStepKind.Enqueued,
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
        if (History is null)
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
        DiagnosticHistory history,
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> batch,
        in RoutedPlan plan,
        bool[] accepted,
        bool[] dropped,
        Entry? consumed)
    {
        DiagnosticMessage? publication = null;
        DiagnosticMessage? redriveParent = null;
        string? redriveSource = null;
        HashSet<Guid>? recorded = null;
        if (consumed is { State: MessageState.Scheduled })
        {
            first.Record(consumed, Activated);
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
        else if (consumed is not null)
        {
            first.Record(consumed, Redriven);
            redriveParent = consumed.Identity;
            redriveSource = first.Name;
            if (redriveParent is not null)
            {
                (recorded ??= []).Add(redriveParent.InstanceId);
            }
        }

        var routingOptions = new RoutedDiagnosticOptions(
            history,
            redriveParent,
            redriveSource,
            MoveKind: null,
            RecordQueueBody: true,
            RecordUnmatched: true);
        var recordedSuppressions = new HashSet<int>();
        for (var index = 0; index < plan.Targets.Count; index++)
        {
            if (dropped[index])
            {
                int probe = plan.ItemProbes[index]!.Value;
                while (plan.Probes[probe].Probe.DependsOn is { } dependency && !accepted[dependency])
                {
                    probe = dependency;
                }
                if (recordedSuppressions.Add(probe))
                {
                    var droppedMessage = plan.Targets[index].Message;
                    var identity = droppedMessage.DiagnosticIdentity ??
                        CreateDiagnosticIdentity(droppedMessage.DiagnosticParent, droppedMessage);
                    history.Record(DuplicateSuppressed, identity, plan.Probes[probe].Context.Key);
                }
                continue;
            }

            var (queue, message, due) = plan.Targets[index];
            RecordRoutedTarget(routingOptions, queue, message, due, plan.Entries[index], ref publication, ref recorded);
        }
    }

    private void RecordMoveSourceDiagnostics(
        Entry sourceEntry,
        long sourceSequence,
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
        if (FlowTracker is { } tracker)
        {
            flowId = sourceEntry.Message.FlowId ??= MessageFlowTracker.NewFlowId();
            sourceBranchId = sourceEntry.Message.BranchId ??= flowId.Value;
            sourceEntry.Message.FlowStarted = true;
            if (deadLetter)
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
        var history = History;
        if (history is not null)
        {
            HashSet<Guid>? recorded = [];
            if (sourceEntry.Identity is { } srcId)
            {
                recorded.Add(srcId.InstanceId);
            }

            DiagnosticMessage? publication = sourceEntry.Identity;
            var routingOptions = new RoutedDiagnosticOptions(
                history,
                RedriveParent: null,
                SourceEntityPath: Name,
                MoveKind: deadLetter ? DeadLetterForwarded : Forwarded,
                RecordQueueBody: false,
                RecordUnmatched: false);
            for (var index = 0; index < plan.Targets.Count; index++)
            {
                if (dropped[index])
                {
                    continue;
                }

                var (queue, message, due) = plan.Targets[index];
                RecordRoutedTarget(routingOptions, queue, message, due, plan.Entries[index], ref publication, ref recorded);
            }
        }
        else if (FlowTracker is not null)
        {
            for (var index = 0; index < plan.Targets.Count; index++)
            {
                if (dropped[index] || plan.Entries[index] is not { } entry)
                {
                    continue;
                }

                plan.Targets[index].Queue.Record(entry, entry.State == MessageState.Scheduled ? Scheduled : Published);
            }
        }
    }
}
