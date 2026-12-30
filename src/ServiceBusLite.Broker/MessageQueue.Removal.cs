using ServiceBusLite.Broker.Diagnostics;

namespace ServiceBusLite.Broker;

/// <summary>One exact selection for one live queue or dead-letter queue. Keep this object on the server.</summary>
public sealed class RemovalPreview
{
    // Match the original message even if a sequence is reused, without keeping its payload alive.
    internal readonly record struct Candidate(long Sequence, int DeliveryCount, DateTimeOffset EnqueuedAt,
        WeakReference<Message> Identity);

    internal RemovalPreview(Guid instanceId, List<Candidate> candidates, List<long> skipped, List<long> stale)
    {
        InstanceId = instanceId;
        Candidates = candidates.AsReadOnly();
        Eligible = candidates.ConvertAll(item => item.Sequence).AsReadOnly();
        Skipped = skipped.AsReadOnly();
        Stale = stale.AsReadOnly();
    }

    internal Guid InstanceId { get; }
    internal IReadOnlyList<Candidate> Candidates { get; }
    public IReadOnlyList<long> Eligible { get; }
    public IReadOnlyList<long> Skipped { get; }
    public IReadOnlyList<long> Stale { get; }
}

/// <summary>Skipped sequences were unavailable or changed delivery; stale sequences or targets no longer match.</summary>
public sealed record RemovalResult(IReadOnlyList<long> Removed, IReadOnlyList<long> Skipped, IReadOnlyList<long> Stale);

public sealed partial class MessageQueue
{
    public const int MaxRemovalBatchSize = 100;

    /// <summary>
    /// Deletes up to <paramref name="maxMessages"/> active messages enqueued before
    /// <paramref name="beforeEnqueueTime"/> in sequence order. Locked, deferred, and
    /// scheduled messages are skipped. Commits atomically when durable.
    /// </summary>
    public int DeleteMessages(int maxMessages, DateTimeOffset beforeEnqueueTime)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxMessages);
        lock (_sync)
        {
            ThrowIfDisposed();
            if (RequiresSession)
            {
                throw new InvalidOperationException("SessionId is required for session-enabled entities.");
            }

            ProcessDue();
            return DeleteActiveBeforeLocked(_activeMessages, maxMessages, beforeEnqueueTime, sessionId: null);
        }
    }

    /// <summary>
    /// Deletes up to <paramref name="maxMessages"/> active messages for one owned session
    /// enqueued before <paramref name="beforeEnqueueTime"/> in sequence order. Returns
    /// <c>false</c> when the session lock is not held.
    /// </summary>
    public bool TryDeleteSessionMessages(string sessionId, string owner, int maxMessages,
        DateTimeOffset beforeEnqueueTime, out int deletedCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxMessages);
        lock (_sync)
        {
            ThrowIfDisposed();
            ProcessDue();
            if (!HasSessionLock(sessionId, owner))
            {
                deletedCount = 0;
                return false;
            }

            if (!_activeBySession.TryGetValue(sessionId, out var sessionEntries))
            {
                deletedCount = 0;
                return true;
            }

            deletedCount = DeleteActiveBeforeLocked(sessionEntries, maxMessages, beforeEnqueueTime, sessionId);
            if (deletedCount > 0)
            {
                CleanupSession(sessionId);
            }

            return true;
        }
    }

    private int DeleteActiveBeforeLocked(SortedSet<Entry> source, int maxMessages, DateTimeOffset beforeEnqueueTime,
        string? sessionId)
    {
        List<long> selected;
        if (sessionId is null)
        {
            if (_activeByEnqueuedTime.Min is not { } earliest || earliest.EnqueuedTime >= beforeEnqueueTime)
            {
                return 0;
            }

            var byTime = new List<long>(Math.Min(maxMessages, _activeByEnqueuedTime.Count));
            var moreThanMax = false;
            foreach (var entry in _activeByEnqueuedTime)
            {
                if (entry.EnqueuedTime >= beforeEnqueueTime)
                {
                    break;
                }

                if (byTime.Count == maxMessages)
                {
                    moreThanMax = true;
                    break;
                }

                byTime.Add(entry.SequenceNumber);
            }

            if (!moreThanMax)
            {
                byTime.Sort();
                selected = byTime;
            }
            else
            {
                selected = [with(Math.Min(maxMessages, source.Count))];
                foreach (var entry in source)
                {
                    if (entry.EnqueuedTime >= beforeEnqueueTime)
                    {
                        continue;
                    }

                    selected.Add(entry.SequenceNumber);
                    if (selected.Count == maxMessages)
                    {
                        break;
                    }
                }
            }
        }
        else
        {
            selected = [with(Math.Min(maxMessages, source.Count))];
            foreach (var entry in source)
            {
                if (entry.EnqueuedTime >= beforeEnqueueTime)
                {
                    continue;
                }

                if (entry.Message.SessionId != sessionId)
                {
                    continue;
                }

                selected.Add(entry.SequenceNumber);
                if (selected.Count == maxMessages)
                {
                    break;
                }
            }
        }

        if (selected.Count == 0)
        {
            return 0;
        }

        var removed = _store is null
            ? selected
            : _store.DeleteActiveBefore(_storageKey, selected, beforeEnqueueTime);
        foreach (var sequence in removed)
        {
            RemoveCommitted(sequence);
        }

        if (removed.Count > 0)
        {
            PulseSession(sessionId);
        }

        return removed.Count;
    }

    /// <summary>
    /// Freeze up to 100 distinct sequence numbers from this queue. Only currently active, unexpired
    /// messages qualify. Neither preview nor removal processes unrelated due work or activates schedules.
    /// </summary>
    public RemovalPreview PreviewRemoval(IReadOnlyList<long> sequenceNumbers)
    {
        ArgumentNullException.ThrowIfNull(sequenceNumbers);
        var selection = sequenceNumbers.Take(MaxRemovalBatchSize + 1).ToArray();
        if (selection.Length is < 1 or > MaxRemovalBatchSize)
        {
            throw new ArgumentOutOfRangeException(nameof(sequenceNumbers));
        }

        if (selection.Any(id => id <= 0) || selection.Distinct().Count() != selection.Length)
        {
            throw new ArgumentException("Sequence numbers must be positive and unique.", nameof(sequenceNumbers));
        }

        lock (_sync)
        {
            ThrowIfDisposed();
            var now = _time.GetUtcNow();
            var candidates = new List<RemovalPreview.Candidate>();
            var skipped = new List<long>();
            var stale = new List<long>();
            foreach (var id in selection)
            {
                if (!_messages.TryGetValue(id, out var entry))
                {
                    stale.Add(id);
                }
                else if (entry.State != MessageState.Active || entry.ExpiresAt <= now)
                {
                    skipped.Add(id);
                }
                else
                {
                    candidates.Add(new(id, entry.DeliveryCount, entry.EnqueuedTime, new(entry.Message)));
                }
            }
            return new(InstanceId, candidates, skipped, stale);
        }
    }

    /// <summary>
    /// Commit one confirmed batch atomically. Cancellation is observed before starting the write;
    /// after that the batch finishes and reports its result. For larger selections, confirm each
    /// batch separately and retain its result as progress. Earlier commits survive cancellation.
    /// </summary>
    public RemovalResult RemoveAvailable(RemovalPreview preview, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(preview);
        cancellationToken.ThrowIfCancellationRequested();
        lock (_sync)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_disposed || _parent?._disposed == true || InstanceId != preview.InstanceId)
            {
                return new([], [], [.. preview.Eligible, .. preview.Skipped, .. preview.Stale]);
            }

            var now = _time.GetUtcNow();
            var confirmed = new List<RemovalPreview.Candidate>();
            var skipped = new List<long>(preview.Skipped);
            var stale = new List<long>(preview.Stale);
            foreach (var item in preview.Candidates)
            {
                if (!_messages.TryGetValue(item.Sequence, out var entry) ||
                    !item.Identity.TryGetTarget(out var original) || original != entry.Message)
                {
                    stale.Add(item.Sequence);
                }
                else if (entry.State != MessageState.Active || entry.ExpiresAt <= now || entry.DeliveryCount != item.DeliveryCount)
                {
                    skipped.Add(item.Sequence);
                }
                else
                {
                    confirmed.Add(item);
                }
            }

            cancellationToken.ThrowIfCancellationRequested();
            var removed = confirmed.ConvertAll(item => item.Sequence);
            if (_store is not null && confirmed.Count != 0)
            {
                var committed = _store.DeleteAvailable(_storageKey, confirmed);
                stale.AddRange(removed.Except(committed));
                removed = committed;
            }
            foreach (var id in removed)
            {
                RemoveCommitted(id);
            }

            return new(removed, skipped, stale);
        }
    }
}
