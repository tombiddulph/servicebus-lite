namespace ServiceBusLite.Broker;

/// <summary>Process-local duplicate history used by in-memory queues and standalone topics.</summary>
internal sealed class DuplicateHistory
{
    private readonly Lock _sync = new();
    private readonly Dictionary<(string Key, string MessageId), DateTimeOffset> _entries = [];
    private int _writes;

    public bool TryAccept(string key, string messageId, DateTimeOffset now, DateTimeOffset expiresAt)
    {
        lock (_sync)
        {
            var entryKey = (key, messageId);
            if (_entries.TryGetValue(entryKey, out var existing) && existing > now)
            {
                return false;
            }

            _entries[entryKey] = expiresAt;
            if (_entries.Count > 1024 && (++_writes & 63) == 0)
            {
                foreach (var expired in _entries.Where(pair => pair.Value <= now).Select(pair => pair.Key).ToArray())
                {
                    _entries.Remove(expired);
                }
            }
            return true;
        }
    }

    public void Clear()
    {
        lock (_sync)
        {
            _entries.Clear();
        }
    }

    internal sealed record Snapshot(Dictionary<(string Key, string MessageId), DateTimeOffset> Entries, int Writes);

    internal Snapshot Capture()
    {
        lock (_sync)
        {
            var entries = new Dictionary<(string Key, string MessageId), DateTimeOffset>(_entries.Count);
            foreach (var pair in _entries)
            {
                entries.Add(pair.Key, pair.Value);
            }
            return new(entries, _writes);
        }
    }

    internal void Restore(Snapshot snapshot)
    {
        lock (_sync)
        {
            _entries.Clear();
            foreach (var pair in snapshot.Entries)
            {
                _entries.Add(pair.Key, pair.Value);
            }

            _writes = snapshot.Writes;
        }
    }
}

/// <summary>Settings and in-memory history shared by a batch of related sends.</summary>
internal sealed record DuplicateDetectionContext(DuplicateHistory History, string Key, TimeSpan Window);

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
