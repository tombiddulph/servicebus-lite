using ServiceBusLite.Broker.Diagnostics;

namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    private List<TransactionCheckpoint>? _activeCheckpoints;

    internal sealed class TransactionCheckpoint : IDisposable
    {
        internal sealed record EntryState(
            Entry Entry,
            Message Message,
            MessageState State,
            int DeliveryCount,
            string? LockToken,
            DateTimeOffset? LockedUntil,
            DateTimeOffset? ExpiresAt,
            long SequenceNumber,
            int PriorAttempts,
            DiagnosticMessage? Identity,
            string? DeadLetterReason,
            string? DeadLetterDescription,
            Guid? FlowId,
            Guid? BranchId,
            bool FlowStarted);

        internal MessageQueue Queue { get; }
        internal long Sequence { get; }
        internal MessageQueue? DeadLetterQueue { get; }
        internal DuplicateHistory.Checkpoint DuplicateCheckpoint { get; }
        internal HashSet<Entry>? AddedEntries { get; set; }
        internal Dictionary<Entry, EntryState>? PreImages { get; set; }
        internal HashSet<Entry>? RemovedPreExisting { get; set; }

        internal TransactionCheckpoint(
            MessageQueue queue,
            long sequence,
            MessageQueue? deadLetterQueue,
            DuplicateHistory.Checkpoint duplicateCheckpoint)
        {
            Queue = queue;
            Sequence = sequence;
            DeadLetterQueue = deadLetterQueue;
            DuplicateCheckpoint = duplicateCheckpoint;
        }

        public void Dispose() => Queue.ReleaseTransactionCheckpoint(this);
    }

    /// <summary>Processes due work before validating a transaction without adding new work.</summary>
    internal void PrepareTransaction()
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            ProcessDue();
        }
    }

    /// <summary>Checks that a lock token still owns a locked message. Does not settle it.</summary>
    internal bool HasLockedMessage(string lockToken)
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            ProcessDue();
            return _lockedByToken.TryGetValue(lockToken, out var entry) &&
                entry.State == MessageState.Locked && entry.LockToken == lockToken;
        }
    }

    /// <summary>Adds this queue and related queues that a settlement may touch to the snapshot set.</summary>
    internal void CollectTransactionTargets(HashSet<MessageQueue> targets)
    {
        lock (_sync)
        {
            if (!targets.Add(this))
            {
                return;
            }

            _parent?.CollectTransactionTargets(targets);
            _deadLetterQueue?.CollectTransactionTargets(targets);
        }
    }

    internal TransactionCheckpoint CaptureTransactionCheckpoint()
    {
        lock (_sync)
        {
            var checkpoint = new TransactionCheckpoint(
                this,
                _sequence,
                _deadLetterQueue,
                _duplicateHistory.BeginCheckpoint());
            (_activeCheckpoints ??= [with(1)]).Add(checkpoint);
            return checkpoint;
        }
    }

    internal void ReleaseTransactionCheckpoint(TransactionCheckpoint checkpoint)
    {
        lock (_sync)
        {
            DetachCheckpointLocked(checkpoint);
            _duplicateHistory.ReleaseCheckpoint(checkpoint.DuplicateCheckpoint);
        }
    }

    internal void RestoreTransactionCheckpoint(TransactionCheckpoint checkpoint)
    {
        lock (_sync)
        {
            DetachCheckpointLocked(checkpoint);

            if (checkpoint.AddedEntries is { } addedEntries)
            {
                foreach (var added in addedEntries)
                {
                    if (IsLiveEntry(added))
                    {
                        UnindexLiveEntry(added);
                    }
                }
            }

            if (checkpoint.PreImages is { } preImages)
            {
                foreach (var entry in preImages.Keys)
                {
                    if (IsLiveEntry(entry))
                    {
                        UnindexLiveEntry(entry);
                    }
                }

                foreach (var state in preImages.Values)
                {
                    var entry = state.Entry;
                    entry.Message = state.Message;
                    entry.State = state.State;
                    entry.DeliveryCount = state.DeliveryCount;
                    entry.LockToken = state.LockToken;
                    entry.LockedUntil = state.LockedUntil;
                    entry.ExpiresAt = state.ExpiresAt;
                    entry.SequenceNumber = state.SequenceNumber;
                    entry.PriorAttempts = state.PriorAttempts;
                    entry.Identity = state.Identity;
                    entry.Message.DeadLetterReason = state.DeadLetterReason;
                    entry.Message.DeadLetterDescription = state.DeadLetterDescription;
                    entry.Message.FlowId = state.FlowId;
                    entry.Message.BranchId = state.BranchId;
                    entry.Message.FlowStarted = state.FlowStarted;
                    IndexEntryCore(entry);
                    EnqueueDeadlines(entry);
                }
            }

            _sequence = checkpoint.Sequence;
            _deadLetterQueue = checkpoint.DeadLetterQueue;
            _duplicateHistory.RestoreCheckpoint(checkpoint.DuplicateCheckpoint);
            CompactDeadlines();
            RefreshScheduledSnapshotLocked();
            Pulse();
        }
    }

    private void DetachCheckpointLocked(TransactionCheckpoint checkpoint)
    {
        if (_activeCheckpoints is null)
        {
            return;
        }

        _activeCheckpoints.Remove(checkpoint);
        if (_activeCheckpoints.Count == 0)
        {
            _activeCheckpoints = null;
        }
    }

    private void RecordEntryAdded(Entry entry)
    {
        var checkpoints = _activeCheckpoints!;
        for (int i = 0; i < checkpoints.Count; i++)
        {
            var cp = checkpoints[i];
            if (cp.RemovedPreExisting?.Remove(entry) == true)
            {
                continue;
            }

            if (cp.PreImages?.ContainsKey(entry) == true)
            {
                continue;
            }

            (cp.AddedEntries ??= [with(ReferenceEqualityComparer.Instance)]).Add(entry);
        }
    }

    private void RecordEntryRemoved(Entry entry)
    {
        var checkpoints = _activeCheckpoints!;
        for (int i = 0; i < checkpoints.Count; i++)
        {
            var cp = checkpoints[i];
            if (cp.AddedEntries?.Remove(entry) == true)
            {
                continue;
            }

            (cp.PreImages ??= [with(ReferenceEqualityComparer.Instance)])
                .TryAdd(entry, CaptureEntryState(entry));
            (cp.RemovedPreExisting ??= [with(ReferenceEqualityComparer.Instance)]).Add(entry);
        }
    }

    private void RecordEntryMutation(Entry entry)
    {
        if (!IsLiveEntry(entry))
        {
            return;
        }

        var checkpoints = _activeCheckpoints!;
        for (int i = 0; i < checkpoints.Count; i++)
        {
            var cp = checkpoints[i];
            if (cp.AddedEntries?.Contains(entry) == true)
            {
                continue;
            }

            (cp.PreImages ??= [with(ReferenceEqualityComparer.Instance)])
                .TryAdd(entry, CaptureEntryState(entry));
        }
    }

    private static TransactionCheckpoint.EntryState CaptureEntryState(Entry entry) => new(
        entry,
        entry.Message,
        entry.State,
        entry.DeliveryCount,
        entry.LockToken,
        entry.LockedUntil,
        entry.ExpiresAt,
        entry.SequenceNumber,
        entry.PriorAttempts,
        entry.Identity,
        entry.Message.DeadLetterReason,
        entry.Message.DeadLetterDescription,
        entry.Message.FlowId,
        entry.Message.BranchId,
        entry.Message.FlowStarted);
}
