using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker.Diagnostics;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;
using RoutedTarget = (ServiceBusLite.Broker.MessageQueue Queue, ServiceBusLite.Broker.Message Message, System.DateTimeOffset? ScheduledFor);

namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    private const int RoutingTransactionChunkSize = 256;

    private readonly record struct RoutedPlan(
        IReadOnlyList<RoutedTarget> Targets, Entry?[] Entries, int?[]? ItemProbes,
        List<(DuplicateDetectionContext Context, DuplicateProbe Probe)>? Probes,
        List<StoreBatchInsert>? Persisted, int?[]? InsertRows, int EntryCount);

    private readonly record struct RoutedCommitResult(bool Committed, bool[] Accepted, long[]? StoreSequences);

    internal static long[] EnqueueBatch(IReadOnlyList<RoutedTarget> batch) => EnqueueBatch(batch, null, null);

    /// <summary>
    /// Resolve forwarding chains for an already-routed batch using immutable queue options
    /// and topology snapshots. The returned list contains only terminal destinations or
    /// topic markers; callers lock every returned queue before applying the batch.
    /// </summary>
    internal static List<RoutedTarget> ExpandForwarding(IReadOnlyList<RoutedTarget> batch)
    {
        var expanded = new List<RoutedTarget>(batch.Count);
        foreach (var item in batch)
        {
            if (item.Message.PublishTopic is null && item.Message.CopyRule is null)
            {
                StartFlow(item.Queue, item.Message);
            }
        }

        HashSet<string>? path = null;
        foreach (var item in batch)
        {
            if (item.Message.PublishTopic is not null)
            {
                expanded.Add(item);
                continue;
            }

            var message = item.Queue.AppendDuplicateCheck(item.Message);
            if (string.IsNullOrEmpty(item.Queue.Options.ForwardTo))
            {
                expanded.Add((item.Queue, message, item.ScheduledFor));
                continue;
            }

            if (item.Queue.Forwarder is not { } forwarder)
            {
                throw new InvalidOperationException($"Queue '{item.Queue.Name}' has forwarding enabled but no local router is available.");
            }

            if (path is null)
            {
                path = [with(StringComparer.OrdinalIgnoreCase)];
            }
            else
            {
                path.Clear();
            }

            path.Add(item.Queue.LockKey);
            foreach (var target in forwarder(item.Queue, message, item.ScheduledFor, path))
            {
                if (target.Queue._store != item.Queue._store)
                {
                    throw new InvalidOperationException("A forwarded batch must share one store.");
                }

                if (item.Message.FlowId is null && target.Message.FlowId is { } mintedFlowId)
                {
                    item.Message.FlowId = mintedFlowId;
                    item.Message.BranchId ??= mintedFlowId;
                    item.Message.FlowStarted = true;
                }

                expanded.Add(target);
            }
        }

        return expanded;
    }

    private static bool CanLockWithoutForwarding(IReadOnlyList<RoutedTarget> batch)
    {
        for (var index = 0; index < batch.Count; index++)
        {
            var item = batch[index];
            if (item.Message.ForwardedThrough is not null)
            {
                return false;
            }

            if (item.Message.PublishTopic is null && !string.IsNullOrEmpty(item.Queue.Options.ForwardTo))
            {
                return false;
            }
        }

        return true;
    }

    private static (QueueLockScope Scope, IReadOnlyList<RoutedTarget> Expanded) LockAndExpand(
        IReadOnlyList<RoutedTarget> batch, IEnumerable<MessageQueue>? extra = null)
    {
        if (extra is null && CanLockWithoutForwarding(batch))
        {
            var directQueues = new MessageQueue[batch.Count];
            for (var index = 0; index < batch.Count; index++)
            {
                directQueues[index] = batch[index].Queue;
            }

            var directScope = AcquireLocks(directQueues);
            try
            {
                if (CanLockWithoutForwarding(batch))
                {
                    List<RoutedTarget>? directExpanded = null;
                    for (var index = 0; index < batch.Count; index++)
                    {
                        var item = batch[index];
                        if (item.Message.PublishTopic is not null)
                        {
                            directExpanded?.Add(item);
                            continue;
                        }

                        if (item.Message.CopyRule is null)
                        {
                            StartFlow(item.Queue, item.Message);
                        }

                        Message checkedMsg = item.Queue.AppendDuplicateCheck(item.Message);
                        if (directExpanded is null && !ReferenceEquals(checkedMsg, item.Message))
                        {
                            directExpanded = [with(batch.Count)];
                            for (var prev = 0; prev < index; prev++)
                            {
                                directExpanded.Add(batch[prev]);
                            }
                        }

                        directExpanded?.Add((item.Queue, checkedMsg, item.ScheduledFor));
                    }

                    return (directScope, directExpanded ?? batch);
                }
            }
            catch
            {
                directScope.Dispose();
                throw;
            }

            directScope.Dispose();
        }

        var initialFlow = new (Guid? FlowId, Guid? BranchId, bool FlowStarted)[batch.Count];
        for (var index = 0; index < batch.Count; index++)
        {
            var message = batch[index].Message;
            initialFlow[index] = (message.FlowId, message.BranchId, message.FlowStarted);
        }

        void RestoreFlow()
        {
            for (var index = 0; index < batch.Count; index++)
            {
                var message = batch[index].Message;
                (message.FlowId, message.BranchId, message.FlowStarted) = initialFlow[index];
            }
        }

        while (true)
        {
            RoutingVersion? sharedVersion = null;
            long sharedVersionBefore = 0;
            List<(RoutingVersion Version, long Value)>? multiVersions = null;
            var canSkipVerify = true;
            for (var index = 0; index < batch.Count; index++)
            {
                var queue = batch[index].Queue;
                if (!string.IsNullOrEmpty(queue.Options.ForwardTo) && !queue.UsesVersionedForwarding)
                {
                    canSkipVerify = false;
                }

                var version = queue._routingVersion;
                if (sharedVersion is null)
                {
                    sharedVersion = version;
                    sharedVersionBefore = version.Value;
                }
                else if (!ReferenceEquals(sharedVersion, version))
                {
                    multiVersions ??= [(sharedVersion, sharedVersionBefore)];
                    var seen = false;
                    for (var v = 0; v < multiVersions.Count; v++)
                    {
                        if (ReferenceEquals(multiVersions[v].Version, version))
                        {
                            seen = true;
                            break;
                        }
                    }

                    if (!seen)
                    {
                        multiVersions.Add((version, version.Value));
                    }
                }
            }

            List<RoutedTarget> preview = null!;
            DiagnosticBatch previewCaptured;
            try
            {
                previewCaptured = DiagnosticBatch.Capture(() => preview = ExpandForwarding(batch));
            }
            catch
            {
                RestoreFlow();
                throw;
            }

            var queues = new List<MessageQueue>(batch.Count + preview.Count + 8);
            for (var index = 0; index < batch.Count; index++)
            {
                queues.Add(batch[index].Queue);
            }

            for (var index = 0; index < preview.Count; index++)
            {
                var item = preview[index];
                queues.Add(item.Queue);
                for (var hop = item.Message.ForwardedThrough; hop is not null; hop = hop.Previous)
                {
                    queues.Add(hop.Queue);
                    if (!hop.Queue.UsesVersionedForwarding ||
                        !IsVersionTracked(hop.Queue._routingVersion, sharedVersion, multiVersions))
                    {
                        canSkipVerify = false;
                    }
                }
            }

            if (extra is not null)
            {
                queues.AddRange(extra);
            }

            QueueLockScope scope;
            try
            {
                scope = AcquireLocks(queues);
            }
            catch
            {
                RestoreFlow();
                throw;
            }

            try
            {
                if (canSkipVerify &&
                    VersionsUnchanged(sharedVersion, sharedVersionBefore, multiVersions) &&
                    AllInScope(scope, preview) &&
                    UntrackedTerminalsStable(preview, sharedVersion, multiVersions))
                {
                    var hasOuterBatch = DiagnosticBatch.Current is not null;
                    previewCaptured.Publish();
                    if (!hasOuterBatch)
                    {
                        previewCaptured.NotifyObservers();
                    }

                    return (scope, preview);
                }

                RestoreFlow();

                // A route may have changed after the preview (or an unversioned
                // custom forwarder was invoked). Re-verify under the acquired locks.
                List<RoutedTarget> expanded = null!;
                var captured = DiagnosticBatch.Capture(() => expanded = ExpandForwarding(batch));
                if (AllInScope(scope, expanded))
                {
                    var hasOuterBatch = DiagnosticBatch.Current is not null;
                    captured.Publish();
                    if (!hasOuterBatch)
                    {
                        captured.NotifyObservers();
                    }

                    return (scope, expanded);
                }

                RestoreFlow();
            }
            catch
            {
                RestoreFlow();
                scope.Dispose();
                throw;
            }

            scope.Dispose();
        }

        static bool AllInScope(QueueLockScope scope, List<RoutedTarget> items)
        {
            for (var index = 0; index < items.Count; index++)
            {
                var item = items[index];
                if (!scope.Contains(item.Queue) || !ContainsPath(scope, item.Message))
                {
                    return false;
                }
            }

            return true;
        }

        static bool ContainsPath(QueueLockScope scope, Message message)
        {
            for (var hop = message.ForwardedThrough; hop is not null; hop = hop.Previous)
            {
                if (!scope.Contains(hop.Queue))
                {
                    return false;
                }
            }

            return true;
        }

        static bool IsVersionTracked(
            RoutingVersion version,
            RoutingVersion? sharedVersion,
            List<(RoutingVersion Version, long Value)>? multiVersions)
        {
            if (multiVersions is null)
            {
                return ReferenceEquals(version, sharedVersion);
            }

            for (var index = 0; index < multiVersions.Count; index++)
            {
                if (ReferenceEquals(multiVersions[index].Version, version))
                {
                    return true;
                }
            }

            return false;
        }

        static bool VersionsUnchanged(
            RoutingVersion? sharedVersion,
            long sharedVersionBefore,
            List<(RoutingVersion Version, long Value)>? multiVersions)
        {
            if (multiVersions is null)
            {
                return sharedVersion is null || sharedVersion.Value == sharedVersionBefore;
            }

            for (var index = 0; index < multiVersions.Count; index++)
            {
                var (version, before) = multiVersions[index];
                if (version.Value != before)
                {
                    return false;
                }
            }

            return true;
        }

        static bool UntrackedTerminalsStable(
            List<RoutedTarget> items,
            RoutingVersion? sharedVersion,
            List<(RoutingVersion Version, long Value)>? multiVersions)
        {
            for (var index = 0; index < items.Count; index++)
            {
                var item = items[index];
                if (item.Message.PublishTopic is not null)
                {
                    continue;
                }

                if (!IsVersionTracked(item.Queue._routingVersion, sharedVersion, multiVersions) &&
                    !string.IsNullOrEmpty(item.Queue.Options.ForwardTo))
                {
                    return false;
                }
            }

            return true;
        }
    }

    private static (QueueLockScope Scope, List<RoutedTarget>[] Expanded) LockAndExpandMany(
        IReadOnlyList<IReadOnlyList<RoutedTarget>> batches, IEnumerable<MessageQueue>? extra = null)
    {
        var initialFlows = new (Guid? FlowId, Guid? BranchId, bool FlowStarted)[batches.Count][];
        for (var b = 0; b < batches.Count; b++)
        {
            var batch = batches[b];
            var flow = new (Guid? FlowId, Guid? BranchId, bool FlowStarted)[batch.Count];
            for (var index = 0; index < batch.Count; index++)
            {
                var message = batch[index].Message;
                flow[index] = (message.FlowId, message.BranchId, message.FlowStarted);
            }

            initialFlows[b] = flow;
        }

        void RestoreFlow()
        {
            for (var b = 0; b < batches.Count; b++)
            {
                var batch = batches[b];
                var flow = initialFlows[b];
                for (var index = 0; index < batch.Count; index++)
                {
                    var message = batch[index].Message;
                    (message.FlowId, message.BranchId, message.FlowStarted) = flow[index];
                }
            }
        }

        while (true)
        {
            var previews = new List<RoutedTarget>[batches.Count];
            try
            {
                DiagnosticBatch.Capture(() =>
                {
                    for (var b = 0; b < batches.Count; b++)
                    {
                        previews[b] = ExpandForwarding(batches[b]);
                    }
                });
            }
            finally
            {
                RestoreFlow();
            }

            var queues = new List<MessageQueue>(batches.Count * 2 + 8);
            for (var b = 0; b < batches.Count; b++)
            {
                foreach (var item in batches[b])
                {
                    queues.Add(item.Queue);
                }

                foreach (var item in previews[b])
                {
                    queues.Add(item.Queue);
                    for (var hop = item.Message.ForwardedThrough; hop is not null; hop = hop.Previous)
                    {
                        queues.Add(hop.Queue);
                    }
                }
            }

            if (extra is not null)
            {
                queues.AddRange(extra);
            }

            var scope = AcquireLocks(queues);
            try
            {
                var expanded = new List<RoutedTarget>[batches.Count];
                var captured = DiagnosticBatch.Capture(() =>
                {
                    for (var b = 0; b < batches.Count; b++)
                    {
                        expanded[b] = ExpandForwarding(batches[b]);
                    }
                });

                var allCovered = true;
                for (var b = 0; b < expanded.Length && allCovered; b++)
                {
                    foreach (var item in expanded[b])
                    {
                        if (!scope.Contains(item.Queue) || !ContainsPath(scope, item.Message))
                        {
                            allCovered = false;
                            break;
                        }
                    }
                }

                if (allCovered)
                {
                    var hasOuterBatch = DiagnosticBatch.Current is not null;
                    captured.Publish();
                    if (!hasOuterBatch)
                    {
                        captured.NotifyObservers();
                    }

                    return (scope, expanded);
                }

                RestoreFlow();
            }
            catch
            {
                RestoreFlow();
                scope.Dispose();
                throw;
            }

            scope.Dispose();
        }

        static bool ContainsPath(QueueLockScope scope, Message message)
        {
            for (var hop = message.ForwardedThrough; hop is not null; hop = hop.Previous)
            {
                if (!scope.Contains(hop.Queue))
                {
                    return false;
                }
            }

            return true;
        }
    }

    private static long[] EnqueueBatch(IReadOnlyList<RoutedTarget> batch, MessageQueue? source, Entry? consumed)
    {
        if (batch.Count == 0 && source is null)
        {
            return [];
        }

        // Common single-queue send: no source/consumed hand-off, no topic markers,
        // no forwarding on the queue family, and no forwarding on the target queue.
        // Keep duplicate checks and custom forwarding delegates on the normal path.
        if (source is null && consumed is null && batch.Count > 0 &&
            batch[0].Message.PublishTopic is null && batch[0].Message.ForwardedThrough is null &&
            !batch[0].Queue.RequiresForwardingClosure)
        {
            var fastQueue = batch[0].Queue;
            var sameQueue = true;
            for (var index = 1; index < batch.Count; index++)
            {
                if (!ReferenceEquals(batch[index].Queue, fastQueue) ||
                    batch[index].Message.PublishTopic is not null || batch[index].Message.ForwardedThrough is not null)
                {
                    sameQueue = false;
                    break;
                }
            }

            if (sameQueue)
            {
                fastQueue._sync.Enter();
                try
                {
                    if (!fastQueue.RequiresForwardingClosure)
                    {
                        // ExpandForwarding still appends duplicate checks; with forwarding
                        // disabled it cannot invoke Forwarder/DeadLetterForwarder delegates.
                        return EnqueueBatchLocked(batch, ExpandForwarding(batch), null, null);
                    }
                }
                finally
                {
                    fastQueue._sync.Exit();
                }
            }
        }

        var (scope, expanded) = LockAndExpand(batch, source is null ? null : [source]);
        using (scope)
        {
            return expanded.Count == 0 && consumed is null ? [] : EnqueueBatchLocked(batch, expanded, source, consumed);
        }
    }

    private static long[] EnqueueBatchLocked(IReadOnlyList<RoutedTarget> batch, IReadOnlyList<RoutedTarget> expanded,
        MessageQueue? source, Entry? consumed)
    {
        var first = source ?? batch[0].Queue;
        // Redrive and queue activation are internal moves; topic scheduled activation
        // still checks duplicate-enabled entities reached through forwarding.
        var checkDuplicates = consumed is null || source?.TopicName is not null;
        TryPrepareRoutedPlan(first, expanded, checkDuplicates, isMove: false,
            deadLetter: false, reason: null, description: null, out var plan);

        var commit = CommitRoutedPlan(first, plan, source, consumed, batch, keepConsumedWhenNoMessages: false);
        return ApplyEnqueueBatchInMemory(first, batch, expanded, plan, commit, consumed);
    }

    private static long[] ApplyEnqueueBatchInMemory(MessageQueue first, IReadOnlyList<RoutedTarget> batch,
        IReadOnlyList<RoutedTarget> expanded, in RoutedPlan plan, in RoutedCommitResult commit, Entry? consumed)
    {
        var dropped = ApplyAcceptedEntries(first, plan, commit);

        RecordVolatilePath(expanded);
        if (consumed is not null)
        {
            first.RecordVolatileActivity();
        }

        for (var index = 0; index < batch.Count; index++)
        {
            batch[index].Queue.RecordVolatileActivity();
        }

        if (consumed is not null)
        {
            first.TrackRemove(consumed.SequenceNumber);
        }

        var sequences = new long[plan.EntryCount];
        var row = 0;
        for (var index = 0; index < expanded.Count; index++)
        {
            if (plan.Entries[index] is { } entry)
            {
                sequences[row++] = dropped.Length > 0 && dropped[index] ? 0 : entry.SequenceNumber;
            }
        }

        RecordBatchDiagnostics(first, batch, plan, commit.Accepted, dropped, consumed);

        return sequences;
    }

    private static bool HasSequenceCollision(in RoutedPlan plan, in RoutedCommitResult commit)
    {
        if (commit.StoreSequences is null || plan.InsertRows is null)
        {
            return false;
        }

        for (var index = 0; index < plan.Targets.Count; index++)
        {
            if (plan.ItemProbes?[index] is { } probe && !commit.Accepted[probe])
            {
                continue;
            }

            if (plan.Entries[index] is null)
            {
                continue;
            }

            var queue = plan.Targets[index].Queue;
            var sequence = commit.StoreSequences[plan.InsertRows[index]!.Value];
            if (queue._messages.ContainsKey(sequence))
            {
                return true;
            }
        }

        return false;
    }

    internal void PublishDue(Func<Message, List<RoutedTarget>> route)
    {
        List<Entry> due;
        lock (_sync)
        {
            ThrowIfDisposed();
            if (_messages.Count == 0)
            {
                RefreshScheduledSnapshotLocked();
                return;
            }

            var now = _time.GetUtcNow();
            if (!_scheduledDeadlines.TryPeek(out _, out var nextDue) || nextDue > now)
            {
                return;
            }

            List<(Entry Entry, DateTimeOffset ScheduledFor)>? pending = null;
            while (_scheduledDeadlines.TryPeek(out var sequence, out var scheduledFor) && scheduledFor <= now)
            {
                _scheduledDeadlines.Dequeue();
                if (_messages.TryGetValue(sequence, out var entry) && entry.ScheduledFor == scheduledFor)
                {
                    (pending ??= []).Add((entry, scheduledFor));
                }
            }
            if (pending is null)
            {
                RefreshScheduledSnapshotLocked();
                return;
            }

            due = [.. pending.OrderBy(item => item.ScheduledFor)
                .ThenBy(item => item.Entry.SequenceNumber)
                .Select(item => item.Entry)];
        }

        try
        {
            if (_store is null || due.Count == 1)
            {
                foreach (var entry in due)
                {
                    var batch = route(PrepareRoutedInput(entry));
                    var (scope, expanded) = LockAndExpand(batch, [this]);
                    using (scope)
                    {
                        lock (_sync)
                        {
                            ThrowIfDisposed();
                            var currentNow = _time.GetUtcNow();
                            if (!IsLiveEntry(entry) || entry.State != MessageState.Scheduled ||
                                entry.ScheduledFor is not { } scheduledFor || scheduledFor > currentNow)
                            {
                                continue;
                            }

                            EnqueueBatchLocked(batch, expanded, this, entry);
                        }
                    }
                }
            }
            else
            {
                var checkDuplicates = TopicName is not null;
                for (var offset = 0; offset < due.Count; offset += RoutingTransactionChunkSize)
                {
                    var chunkCount = Math.Min(RoutingTransactionChunkSize, due.Count - offset);
                    var chunkEntries = new Entry[chunkCount];
                    var chunkBatches = new List<RoutedTarget>[chunkCount];
                    for (var i = 0; i < chunkCount; i++)
                    {
                        var entry = due[offset + i];
                        chunkEntries[i] = entry;
                        chunkBatches[i] = route(PrepareRoutedInput(entry));
                    }

                    var (scope, expandedBatches) = LockAndExpandMany(chunkBatches, [this]);
                    using (scope)
                    {
                        lock (_sync)
                        {
                            ThrowIfDisposed();
                            var currentNow = _time.GetUtcNow();
                            var committed = new List<(Entry Entry, List<RoutedTarget> Batch, List<RoutedTarget> Expanded, RoutedPlan Plan, RoutedCommitResult Commit)>(chunkCount);
                            _store.RunInTransaction(() =>
                            {
                                for (var i = 0; i < chunkCount; i++)
                                {
                                    var entry = chunkEntries[i];
                                    if (!IsLiveEntry(entry) || entry.State != MessageState.Scheduled ||
                                        entry.ScheduledFor is not { } scheduledFor || scheduledFor > currentNow)
                                    {
                                        continue;
                                    }

                                    var batch = chunkBatches[i];
                                    var expanded = expandedBatches[i];
                                    TryPrepareRoutedPlan(this, expanded, checkDuplicates, isMove: false,
                                        deadLetter: false, reason: null, description: null, out var plan);
                                    var commit = CommitRoutedPlan(this, plan, this, entry, batch,
                                        keepConsumedWhenNoMessages: false);
                                    committed.Add((entry, batch, expanded, plan, commit));
                                }
                            });

                            foreach (var item in committed)
                            {
                                ApplyEnqueueBatchInMemory(this, item.Batch, item.Expanded, item.Plan, item.Commit, item.Entry);
                            }
                        }
                    }
                }
            }
        }
        catch
        {
            lock (_sync)
            {
                RebuildDeadlines();
            }
            throw;
        }

        lock (_sync)
        {
            RefreshScheduledSnapshotLocked();
        }
    }

    private void TransferToDeadLetter(Entry entry, string reason, string? description,
        DiagnosticEventKind? release = null, bool expired = false, Message? updatedMessage = null)
    {
        Message message = updatedMessage ?? entry.Message;
        if (DeadLetterForwarder is { } forwarder && !string.IsNullOrEmpty(Options.ForwardDeadLetteredMessagesTo))
        {
            var path = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "queue:" + Name };
            var targets = forwarder(this, PrepareRoutedInput(entry, message), reason, description, path);
            if (targets.Count > 0 &&
                TransferToForwardedDeadLetter(entry, targets, reason, description, release, expired))
            {
                return;
            }
        }

        var dlq = DeadLetterQueue;

        // Persist the move (remove + re-sequence insert) atomically before touching the live entry.
        var sequence = _store is null
            ? ++dlq._sequence
            : _store.MoveToDeadLetter(_storageKey, entry.SequenceNumber, dlq._storageKey,
                PersistedMessageCodec.ToDeadLetterPersisted(entry, message, reason, description),
                ActivityWriter is null ? null : PrepareActivity(_time.GetUtcNow().UtcTicks));
        RecordVolatileActivity();

        ApplyDeadLetterInMemory(dlq, entry, message, reason, description, sequence, release, expired);
    }

    private void ApplyDeadLetterInMemory(MessageQueue dlq, Entry entry, Message message,
        string reason, string? description, long sequence, DiagnosticEventKind? release, bool expired)
    {
        var sourceSequence = entry.SequenceNumber;
        TrackRemove(sourceSequence);
        message.DeadLetterReason = reason;
        message.DeadLetterDescription = description;
        var dlqEntry = new Entry
        {
            Message = message,
            Identity = entry.Identity,
            PriorAttempts = entry.PriorAttempts + entry.DeliveryCount,
            SequenceNumber = sequence,
            EnqueuedTime = entry.EnqueuedTime,
            ExpiresAt = null, // DLQ messages never expire
            ScheduledFor = entry.ScheduledFor,
            State = MessageState.Active,
            DeliveryCount = 0,
            LockToken = null,
            LockedUntil = null,
        };
        dlq.TrackAdd(dlqEntry);
        if (_store is not null)
        {
            dlq._sequence = Math.Max(dlq._sequence, sequence);
        }

        if (release.HasValue)
        {
            Record(dlqEntry, release.Value, sequence: sourceSequence);
        }

        if (expired)
        {
            Record(dlqEntry, Expired, sequence: sourceSequence);
        }

        dlq.Record(dlqEntry, DeadLettered, reason: reason, detail: description);
    }

    private bool TransferToForwardedDeadLetter(Entry sourceEntry, IReadOnlyList<RoutedTarget> targets,
        string reason, string? description, DiagnosticEventKind? release, bool expired) =>
        MoveEntryToTargets(sourceEntry, targets, reason, description, release, expired, deadLetter: true);

    /// <summary>
    /// Moves messages already stored in this entity to its configured ForwardTo target.
    /// Returns the number moved. Stops at the first unavailable target so later messages
    /// cannot overtake earlier ones; remaining messages stay in the source.
    /// </summary>
    internal int DrainForwarding()
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            if (IsDeadLetterQueue || string.IsNullOrEmpty(Options.ForwardTo) || Forwarder is null)
            {
                return 0;
            }

            var snapshot = _orderedMessages.ToArray();
            if (snapshot.Length == 0)
            {
                return 0;
            }

            var moved = 0;
            if (_store is null || snapshot.Length == 1)
            {
                foreach (var entry in snapshot)
                {
                    if (!_messages.ContainsKey(entry.SequenceNumber))
                    {
                        continue;
                    }

                    EnsureForwardFlow(entry);
                    if (!TryResolveForwardTargets(entry, out var targets) ||
                        !MoveEntryToTargets(entry, targets, null, null, null, false, deadLetter: false))
                    {
                        break;
                    }

                    moved++;
                }

                return moved;
            }

            var stopped = false;
            var committed = new List<(Entry Entry, IReadOnlyList<RoutedTarget> Targets, RoutedPlan Plan, RoutedCommitResult Commit)>(
                Math.Min(snapshot.Length, RoutingTransactionChunkSize));
            for (var offset = 0; offset < snapshot.Length && !stopped; offset += RoutingTransactionChunkSize)
            {
                var limit = Math.Min(offset + RoutingTransactionChunkSize, snapshot.Length);
                committed.Clear();
                _store.RunInTransaction(() =>
                {
                    for (var i = offset; i < limit; i++)
                    {
                        var entry = snapshot[i];
                        if (!_messages.ContainsKey(entry.SequenceNumber))
                        {
                            continue;
                        }

                        EnsureForwardFlow(entry);
                        if (!TryResolveForwardTargets(entry, out var targets) ||
                            !TryPrepareRoutedPlan(this, targets, checkDuplicates: true, isMove: true,
                                deadLetter: false, reason: null, description: null, out var plan))
                        {
                            stopped = true;
                            break;
                        }

                        var commit = CommitRoutedPlan(this, plan, source: this, consumed: entry,
                            batch: null, keepConsumedWhenNoMessages: true);
                        if (!commit.Committed)
                        {
                            stopped = true;
                            break;
                        }

                        committed.Add((entry, targets, plan, commit));
                    }
                });

                foreach (var item in committed)
                {
                    ApplyMovedEntryInMemory(item.Entry, item.Targets, item.Plan, item.Commit,
                        reason: null, description: null, release: null, expired: false, deadLetter: false);
                    moved++;
                }
            }

            return moved;
        }
    }

    private void EnsureForwardFlow(Entry entry)
    {
        if (FlowTracker is not null && entry.Message.FlowId is null)
        {
            if (_activeCheckpoints is not null)
            {
                RecordEntryMutation(entry);
            }

            Guid flowId = MessageFlowTracker.NewFlowId();
            entry.Message.FlowId = flowId;
            entry.Message.BranchId ??= flowId;
            entry.Message.FlowStarted = true;
        }
    }

    private bool TryResolveForwardTargets(Entry entry, out IReadOnlyList<RoutedTarget> targets)
    {
        try
        {
            var path = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "queue:" + Name };
            targets = Forwarder!(this, PrepareRoutedInput(entry),
                entry.State == MessageState.Scheduled ? entry.ScheduledFor : null, path);
            return targets.Count > 0;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            targets = [];
            return false;
        }
    }

    private bool MoveEntryToTargets(Entry sourceEntry, IReadOnlyList<RoutedTarget> targets,
        string? reason, string? description, DiagnosticEventKind? release, bool expired, bool deadLetter)
    {
        if (!TryPrepareRoutedPlan(this, targets, checkDuplicates: true, isMove: true,
            deadLetter, reason, description, out var plan))
        {
            return false;
        }

        var commit = CommitRoutedPlan(this, plan, source: this, consumed: sourceEntry,
            batch: null, keepConsumedWhenNoMessages: true);
        if (!commit.Committed)
        {
            return false;
        }

        ApplyMovedEntryInMemory(sourceEntry, targets, plan, commit, reason, description, release, expired, deadLetter);
        return true;
    }

    private void ApplyMovedEntryInMemory(Entry sourceEntry, IReadOnlyList<RoutedTarget> targets,
        in RoutedPlan plan, in RoutedCommitResult commit,
        string? reason, string? description, DiagnosticEventKind? release, bool expired, bool deadLetter)
    {
        var sourceSequence = sourceEntry.SequenceNumber;
        RecordVolatileActivity();
        RecordVolatilePath(targets);
        TrackRemove(sourceSequence);

        RecordMoveSourceDiagnostics(sourceEntry, sourceSequence, plan, reason, description,
            release, expired, deadLetter, out var flowId, out var sourceBranchId);

        var dropped = ApplyAcceptedEntries(this, plan, commit, flowId, sourceBranchId,
            deadLetter && flowId is { } forwardedFlowId
                ? (queue, entry) => RecordDeadLetterForwardedFlow(
                    queue, entry, forwardedFlowId, sourceBranchId, reason, description)
                : null);

        RecordMoveTargetDiagnostics(sourceEntry, plan, dropped, deadLetter);
    }

    private Message PrepareRoutedInput(Entry entry, Message? message = null)
    {
        if (History is not null && entry.Identity is null)
        {
            if (_activeCheckpoints is not null)
            {
                RecordEntryMutation(entry);
            }

            entry.Identity = CreateDiagnosticMessage(entry.Message);
        }

        var input = message ?? entry.Message;
        return entry.Identity is { } identity ? input.WithDiagnosticIdentity(identity) : input;
    }

    private static bool TryPrepareRoutedPlan(MessageQueue first, IReadOnlyList<RoutedTarget> targets,
        bool checkDuplicates, bool isMove, bool deadLetter, string? reason, string? description,
        out RoutedPlan plan)
    {
        plan = default;
        DateTimeOffset? moveNow = isMove ? first._time.GetUtcNow() : null;
        var entries = new Entry?[targets.Count];
        List<(DuplicateDetectionContext Context, DuplicateProbe Probe)>? probes = null;
        Dictionary<DuplicateCheck, int>? probeByCheck = null;
        int?[]? itemProbes = null;
        var persisted = isMove && first._store is not null ? new List<StoreBatchInsert>(targets.Count) : null;
        var insertRows = first._store is null ? null : new int?[targets.Count];
        var entryCount = 0;

        for (var index = 0; index < targets.Count; index++)
        {
            var (queue, message, scheduledFor) = targets[index];
            if (isMove)
            {
                if (message.PublishTopic is not null)
                {
                    continue;
                }

                if (queue.IsDeadLetterQueue || queue._store != first._store)
                {
                    return false;
                }
            }
            else if (queue._store != first._store)
            {
                throw new InvalidOperationException("A durable batch must share one store.");
            }

            queue.ThrowIfDisposed();

            Entry? entry = null;
            if (message.PublishTopic is null)
            {
                entry = CreateRoutedEntry(queue, message, scheduledFor, moveNow ?? queue._time.GetUtcNow(),
                    deadLetter, reason, description);
                entries[index] = entry;
                entryCount++;
            }

            int? lastProbe = checkDuplicates && message.MessageId is not null && message.DuplicateChecks.Count > 0
                ? AppendDuplicateProbes(queue, message, ref probes, ref probeByCheck)
                : null;
            if (lastProbe.HasValue)
            {
                itemProbes ??= new int?[targets.Count];
                itemProbes[index] = lastProbe;
            }

            if (isMove && entry is not null && persisted is not null)
            {
                insertRows![index] = persisted.Count;
                persisted.Add(new StoreBatchInsert(queue._storageKey, PersistedMessageCodec.ToPersisted(entry), lastProbe));
            }
        }

        if (isMove && entryCount == 0)
        {
            return false;
        }

        if (!isMove && first._store is not null)
        {
            persisted = [with(entryCount)];
            for (var index = 0; index < targets.Count; index++)
            {
                if (entries[index] is { } entry)
                {
                    insertRows![index] = persisted.Count;
                    persisted.Add(new StoreBatchInsert(targets[index].Queue._storageKey,
                        PersistedMessageCodec.ToPersisted(entry), itemProbes?[index]));
                }
            }
        }

        plan = new RoutedPlan(targets, entries, itemProbes, probes, persisted, insertRows, entryCount);
        return true;
    }

    private static Entry CreateRoutedEntry(MessageQueue queue, Message message, DateTimeOffset? scheduledFor,
        DateTimeOffset now, bool deadLetter, string? reason, string? description)
    {
        var entry = queue.NewEntry(message, EffectiveSchedule(scheduledFor, now) ?? now,
            scheduledFor, clonePayload: false);
        entry.State = scheduledFor.HasValue ? MessageState.Scheduled : MessageState.Active;
        if (deadLetter)
        {
            entry.Message.DeadLetterReason = reason;
            entry.Message.DeadLetterDescription = description;
        }

        return entry;
    }

    private static int? AppendDuplicateProbes(MessageQueue queue, Message message,
        ref List<(DuplicateDetectionContext Context, DuplicateProbe Probe)>? probes,
        ref Dictionary<DuplicateCheck, int>? probeByCheck)
    {
        if (message.MessageId is not { } messageId || message.DuplicateChecks.Count == 0)
        {
            return null;
        }

        probes ??= [];
        probeByCheck ??= [with(ReferenceEqualityComparer.Instance)];
        int? previous = null;
        foreach (var check in message.DuplicateChecks)
        {
            if (!probeByCheck.TryGetValue(check, out var probeIndex))
            {
                var context = check.Context;
                var probeNow = queue._time.GetUtcNow();
                probeIndex = probes.Count;
                probeByCheck.Add(check, probeIndex);
                probes.Add((context, new DuplicateProbe(context.Key, messageId, probeNow,
                    AddDuration(probeNow, context.Window), previous)));
            }

            previous = probeIndex;
        }

        return previous;
    }

    private static RoutedCommitResult CommitRoutedPlan(MessageQueue first, in RoutedPlan plan,
        MessageQueue? source, Entry? consumed, IReadOnlyList<RoutedTarget>? batch, bool keepConsumedWhenNoMessages)
    {
        var activity = first._store is null
            ? null
            : keepConsumedWhenNoMessages
                ? first.PrepareBatchActivity(plan.Targets, source)
                : first.PrepareBatchActivity(plan.Targets, source, batch);

        if (first._store is null)
        {
            int probeCount = plan.Probes?.Count ?? 0;
            if (probeCount == 0)
            {
                bool committedNoProbes = !keepConsumedWhenNoMessages || plan.EntryCount > 0;
                return new RoutedCommitResult(committedNoProbes, [], StoreSequences: null);
            }

            var accepted = new bool[probeCount];
            var rollback = keepConsumedWhenNoMessages
                ? new List<(DuplicateHistory History, string Key, string MessageId, DateTimeOffset ExpiresAt, DateTimeOffset? Previous)>()
                : null;
            for (var index = 0; index < probeCount; index++)
            {
                var (context, probe) = plan.Probes![index];
                if (probe.DependsOn is { } dependency && !accepted[dependency])
                {
                    continue;
                }
                accepted[index] = context.History.TryAccept(context.Key, probe.MessageId, probe.Now, probe.ExpiresAt,
                    out var previous);
                if (accepted[index])
                {
                    rollback?.Add((context.History, context.Key, probe.MessageId, probe.ExpiresAt, previous));
                }
            }

            var committed = !keepConsumedWhenNoMessages || HasAcceptedEntry(plan, accepted);
            if (!committed)
            {
                for (var index = rollback!.Count - 1; index >= 0; index--)
                {
                    var item = rollback[index];
                    item.History.Revert(item.Key, item.MessageId, item.ExpiresAt, item.Previous);
                }
            }
            return new RoutedCommitResult(committed, accepted, StoreSequences: null);
        }

        StoreBatchResult? write = null;
        int storeProbeCount = plan.Probes?.Count ?? 0;
        if (plan.Persisted!.Count > 0 || storeProbeCount > 0 || consumed is not null || activity is not null)
        {
            DuplicateProbe[] storeProbes = storeProbeCount == 0
                ? []
                : [.. plan.Probes!.Select(item => item.Probe)];
            write = first._store.InsertBatch(storeProbes, plan.Persisted!,
                consumed is null ? null : (first._storageKey, consumed.SequenceNumber),
                keepConsumedWhenNoMessages, activity);
            if (keepConsumedWhenNoMessages && !write.ConsumedRemoved)
            {
                return new RoutedCommitResult(Committed: false, write.Accepted, write.Sequences);
            }
        }

        return new RoutedCommitResult(Committed: true, write is not null ? write.Accepted : [], write?.Sequences);
    }

    private static bool HasAcceptedEntry(in RoutedPlan plan, bool[] accepted)
    {
        for (var index = 0; index < plan.Entries.Length; index++)
        {
            if (plan.Entries[index] is not null && (plan.ItemProbes?[index] is not { } probe || accepted[probe]))
            {
                return true;
            }
        }

        return false;
    }

    private static bool[] ApplyAcceptedEntries(MessageQueue first, in RoutedPlan plan, in RoutedCommitResult commit,
        Guid? flowId = null, Guid? sourceBranchId = null, Action<MessageQueue, Entry>? onEntryAdded = null)
    {
        bool[] dropped = plan.ItemProbes is null ? [] : new bool[plan.Targets.Count];
        for (var index = 0; index < plan.Targets.Count; index++)
        {
            if (plan.ItemProbes is not null && plan.ItemProbes[index] is { } probe && !commit.Accepted[probe])
            {
                dropped[index] = true;
                continue;
            }

            if (plan.Entries[index] is not { } entry)
            {
                continue;
            }

            var queue = plan.Targets[index].Queue;
            var sequence = first._store is null
                ? ++queue._sequence
                : commit.StoreSequences![plan.InsertRows![index]!.Value];
            entry.SequenceNumber = sequence;
            if (flowId is { } movedFlowId)
            {
                entry.Message.FlowId ??= movedFlowId;
                entry.Message.BranchId ??= sourceBranchId ?? movedFlowId;
                entry.Message.FlowStarted = true;
            }

            queue.TrackAdd(entry);
            queue._sequence = Math.Max(queue._sequence, sequence);
            onEntryAdded?.Invoke(queue, entry);
        }

        return dropped;
    }
}
