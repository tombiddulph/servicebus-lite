using ServiceBusLite.Broker.Diagnostics;

namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    internal sealed class TransactionCheckpoint
    {
        internal sealed record EntryState(
            Entry Entry,
            MessageState State,
            int DeliveryCount,
            string? LockToken,
            DateTimeOffset? LockedUntil,
            DateTimeOffset? ExpiresAt,
            long SequenceNumber,
            int PriorAttempts,
            DiagnosticMessage? Identity,
            string? DeadLetterReason,
            string? DeadLetterDescription);

        internal MessageQueue Queue { get; }
        internal EntryState[] Entries { get; }
        internal long Sequence { get; }
        internal int[] StateCounts { get; }
        internal DateTimeOffset NextDue { get; }
        internal MessageQueue? DeadLetterQueue { get; }
        internal DuplicateHistory.Snapshot DuplicateHistory { get; }

        internal TransactionCheckpoint(MessageQueue queue, EntryState[] entries, long sequence,
            int[] stateCounts, DateTimeOffset nextDue, MessageQueue? deadLetterQueue,
            DuplicateHistory.Snapshot duplicateHistory)
        {
            Queue = queue;
            Entries = entries;
            Sequence = sequence;
            StateCounts = stateCounts;
            NextDue = nextDue;
            DeadLetterQueue = deadLetterQueue;
            DuplicateHistory = duplicateHistory;
        }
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
            return _messages.Values.Any(entry => entry.State == MessageState.Locked && entry.LockToken == lockToken);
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
            var entries = _messages.Values.Select(entry => new TransactionCheckpoint.EntryState(
                entry,
                entry.State,
                entry.DeliveryCount,
                entry.LockToken,
                entry.LockedUntil,
                entry.ExpiresAt,
                entry.SequenceNumber,
                entry.PriorAttempts,
                entry.Identity,
                entry.Message.DeadLetterReason,
                entry.Message.DeadLetterDescription)).ToArray();
            return new TransactionCheckpoint(this, entries, _sequence, (int[])_stateCounts.Clone(),
                _nextDue, _deadLetterQueue, _duplicateHistory.Capture());
        }
    }

    internal void RestoreTransactionCheckpoint(TransactionCheckpoint checkpoint)
    {
        lock (_sync)
        {
            _messages.Clear();
            Array.Clear(_stateCounts);
            foreach (var state in checkpoint.Entries)
            {
                var entry = state.Entry;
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
                _messages.Add(entry.SequenceNumber, entry);
                _stateCounts[(int)entry.State]++;
            }
            _sequence = checkpoint.Sequence;
            Array.Copy(checkpoint.StateCounts, _stateCounts, _stateCounts.Length);
            _nextDue = checkpoint.NextDue;
            _deadLetterQueue = checkpoint.DeadLetterQueue;
            _duplicateHistory.Restore(checkpoint.DuplicateHistory);
            Pulse();
        }
    }
}
