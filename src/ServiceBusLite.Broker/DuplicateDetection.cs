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
                    _entries.Remove(expired);
                }
            }

            var entryKey = (key, messageId);
            if (!_entries.TryAdd(entryKey, expiresAt))
            {
                // This key may be beyond the current eviction budget. Its old heap record
                // cannot remove the replacement because eviction checks the exact deadline.
                if (_entries[entryKey] > now)
                {
                    return false;
                }
                previousExpiresAt = _entries[entryKey];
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
            _entries.Clear();
            _expiries.Clear();
        }
    }

    internal sealed record Snapshot(Dictionary<(string Key, string MessageId), DateTimeOffset> Entries);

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
            _entries.Clear();
            _expiries.Clear();
            foreach (var pair in snapshot.Entries)
            {
                _entries.Add(pair.Key, pair.Value);
                _expiries.Enqueue(pair.Key, pair.Value);
            }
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
