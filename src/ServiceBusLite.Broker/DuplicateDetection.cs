using ServiceBusLite.Broker.Diagnostics;

namespace ServiceBusLite.Broker;

/// <summary>Process-local duplicate history used by in-memory queues and standalone topics.</summary>
internal sealed class DuplicateHistory
{
    // Drain faster than we insert, but bound lock hold time after a burst expires together.
    private const int ExpiryBudget = 16;
    private readonly Lock _sync = new();
    private readonly Dictionary<(string Key, string MessageId), DateTimeOffset> _entries = [];
    private readonly PriorityQueue<(string Key, string MessageId), DateTimeOffset> _expiries = new();
    private List<Checkpoint>? _activeCheckpoints;

    public bool TryAccept(string key, string messageId, DateTimeOffset now, DateTimeOffset expiresAt)
        => TryAccept(key, messageId, now, expiresAt, out _);

    internal bool TryAccept(string key, string messageId, DateTimeOffset now, DateTimeOffset expiresAt,
        out DateTimeOffset? previousExpiresAt)
    {
        lock (_sync)
        {
            previousExpiresAt = null;
            for (int i = 0; i < ExpiryBudget && _expiries.TryPeek(out var expired, out var due) && due <= now; i++)
            {
                _expiries.Dequeue();
                if (_entries.TryGetValue(expired, out var current) && current == due)
                {
                    if (_activeCheckpoints is not null)
                    {
                        RecordBeforeMutationLocked(expired, existed: true, current);
                    }

                    _entries.Remove(expired);
                }
            }

            var entryKey = (key, messageId);
            if (_entries.TryAdd(entryKey, expiresAt))
            {
                if (_activeCheckpoints is not null)
                {
                    RecordBeforeMutationLocked(entryKey, existed: false, default);
                }
            }
            else
            {
                // This key may be beyond the current eviction budget. Its old heap record
                // cannot remove the replacement because eviction checks the exact deadline.
                DateTimeOffset existing = _entries[entryKey];
                if (existing > now)
                {
                    return false;
                }

                if (_activeCheckpoints is not null)
                {
                    RecordBeforeMutationLocked(entryKey, existed: true, existing);
                }

                previousExpiresAt = existing;
                _entries[entryKey] = expiresAt;
            }

            _expiries.Enqueue(entryKey, expiresAt);
            return true;
        }
    }

    internal void Revert(string key, string messageId, DateTimeOffset acceptedExpiresAt,
        DateTimeOffset? previousExpiresAt)
    {
        lock (_sync)
        {
            var entryKey = (key, messageId);
            if (_entries.TryGetValue(entryKey, out var current) && current == acceptedExpiresAt)
            {
                if (_activeCheckpoints is not null)
                {
                    RecordBeforeMutationLocked(entryKey, existed: true, current);
                }

                if (previousExpiresAt is { } previous)
                {
                    _entries[entryKey] = previous;
                    _expiries.Enqueue(entryKey, previous);
                }
                else
                {
                    _entries.Remove(entryKey);
                }
            }
        }
    }

    public void Clear()
    {
        lock (_sync)
        {
            if (_activeCheckpoints is not null)
            {
                foreach (var pair in _entries)
                {
                    RecordBeforeMutationLocked(pair.Key, existed: true, pair.Value);
                }
            }

            _entries.Clear();
            _expiries.Clear();
        }
    }

    internal sealed record Snapshot(Dictionary<(string Key, string MessageId), DateTimeOffset> Entries);

    internal sealed class Checkpoint
    {
        internal Dictionary<(string Key, string MessageId), (bool Existed, DateTimeOffset ExpiresAt)>? OriginalEntries { get; set; }
    }

    internal Checkpoint BeginCheckpoint()
    {
        lock (_sync)
        {
            var checkpoint = new Checkpoint();
            (_activeCheckpoints ??= [with(1)]).Add(checkpoint);
            return checkpoint;
        }
    }

    internal void ReleaseCheckpoint(Checkpoint checkpoint)
    {
        lock (_sync)
        {
            DetachCheckpointLocked(checkpoint);
        }
    }

    internal void RestoreCheckpoint(Checkpoint checkpoint)
    {
        lock (_sync)
        {
            DetachCheckpointLocked(checkpoint);
            if (checkpoint.OriginalEntries is not { } originalEntries)
            {
                return;
            }

            foreach (var (key, orig) in originalEntries)
            {
                if (_activeCheckpoints is not null)
                {
                    if (_entries.TryGetValue(key, out var current))
                    {
                        RecordBeforeMutationLocked(key, existed: true, current);
                    }
                    else
                    {
                        RecordBeforeMutationLocked(key, existed: false, default);
                    }
                }

                if (orig.Existed)
                {
                    _entries[key] = orig.ExpiresAt;
                    _expiries.Enqueue(key, orig.ExpiresAt);
                }
                else
                {
                    _entries.Remove(key);
                }
            }
        }
    }

    internal Snapshot Capture()
    {
        lock (_sync)
        {
            var entries = new Dictionary<(string Key, string MessageId), DateTimeOffset>(_entries.Count);
            foreach (var pair in _entries)
            {
                entries.Add(pair.Key, pair.Value);
            }
            return new(entries);
        }
    }

    internal void Restore(Snapshot snapshot)
    {
        lock (_sync)
        {
            if (_activeCheckpoints is not null)
            {
                foreach (var pair in _entries)
                {
                    RecordBeforeMutationLocked(pair.Key, existed: true, pair.Value);
                }

                foreach (var pair in snapshot.Entries)
                {
                    if (!_entries.ContainsKey(pair.Key))
                    {
                        RecordBeforeMutationLocked(pair.Key, existed: false, default);
                    }
                }
            }

            _entries.Clear();
            _expiries.Clear();
            foreach (var pair in snapshot.Entries)
            {
                _entries.Add(pair.Key, pair.Value);
                _expiries.Enqueue(pair.Key, pair.Value);
            }
        }
    }

    private void RecordBeforeMutationLocked((string Key, string MessageId) key, bool existed, DateTimeOffset expiresAt)
    {
        var checkpoints = _activeCheckpoints!;
        for (int i = 0; i < checkpoints.Count; i++)
        {
            var cp = checkpoints[i];
            (cp.OriginalEntries ??= []).TryAdd(key, (existed, expiresAt));
        }
    }

    private void DetachCheckpointLocked(Checkpoint checkpoint)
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
}

/// <summary>Settings and in-memory history shared by a batch of related sends.</summary>
internal sealed record DuplicateDetectionContext(
    DuplicateHistory History,
    string Key,
    TimeSpan Window,
    DiagnosticHistory? DiagnosticHistory = null);

/// <summary>One entity-level check shared by all copies of a publication; reference identity groups copies.</summary>
internal sealed class DuplicateCheck(DuplicateDetectionContext context)
{
    public DuplicateDetectionContext Context { get; } = context;
}

/// <summary>One atomic duplicate-history probe evaluated inside a storage transaction.</summary>
internal sealed record DuplicateProbe(string Key, string MessageId, DateTimeOffset Now, DateTimeOffset ExpiresAt,
    int? DependsOn = null);

/// <summary>A message row gated by an earlier probe in the same batch.</summary>
internal sealed record StoreBatchInsert(string Queue, PersistedMessage Message, int? ProbeIndex);

/// <summary>Per-insert sequence numbers (zero when a probe rejected the row) and probe outcomes.</summary>
internal sealed record StoreBatchResult(long[] Sequences, bool[] Accepted, bool ConsumedRemoved = true);
