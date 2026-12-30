using ServiceBusLite.Broker.Diagnostics;

namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    internal sealed class Entry
    {
        public required Message Message { get; set; }
        public DiagnosticMessage? Identity { get; set; }
        public int PriorAttempts { get; set; }
        public long SequenceNumber { get; set; }
        public required DateTimeOffset EnqueuedTime { get; init; }
        public DateTimeOffset? ExpiresAt { get; set; }
        public DateTimeOffset? ScheduledFor { get; init; }

        public MessageState State { get; set; } = MessageState.Active;
        public int DeliveryCount { get; set; }
        public string? LockToken { get; set; }
        public DateTimeOffset? LockedUntil { get; set; }
    }

    private sealed class SessionEntry
    {
        public required string SessionId { get; init; }
        public byte[]? State { get; set; }
        public DateTimeOffset? StateUpdatedAt { get; set; }
        public string? LockOwner { get; set; }
        public DateTimeOffset? LockedUntil { get; set; }
        public long ChangeVersion { get; set; }
    }

    private enum DeadlineKind
    {
        MessageExpiry,
        MessageLock,
        SessionLock,
    }

    private readonly record struct Deadline(DeadlineKind Kind, long Sequence, SessionEntry? Session)
    {
        public static Deadline ForEntry(DeadlineKind kind, long sequence) => new(kind, sequence, null);
        public static Deadline ForSession(SessionEntry session) => new(DeadlineKind.SessionLock, 0, session);
    }

    private readonly record struct SessionPosition(long FirstSequence, string SessionId);

    private sealed class EntrySequenceComparer : IComparer<Entry>
    {
        public static readonly EntrySequenceComparer Instance = new();

        public int Compare(Entry? x, Entry? y)
        {
            if (ReferenceEquals(x, y))
            {
                return 0;
            }

            if (x is null)
            {
                return -1;
            }

            if (y is null)
            {
                return 1;
            }

            return x.SequenceNumber.CompareTo(y.SequenceNumber);
        }
    }

    private sealed class EntryEnqueuedTimeComparer : IComparer<Entry>
    {
        public static readonly EntryEnqueuedTimeComparer Instance = new();

        public int Compare(Entry? x, Entry? y)
        {
            if (ReferenceEquals(x, y))
            {
                return 0;
            }

            if (x is null)
            {
                return -1;
            }

            if (y is null)
            {
                return 1;
            }

            var time = x.EnqueuedTime.CompareTo(y.EnqueuedTime);
            return time != 0 ? time : x.SequenceNumber.CompareTo(y.SequenceNumber);
        }
    }

    private sealed class SessionPositionComparer : IComparer<SessionPosition>
    {
        public static readonly SessionPositionComparer Instance = new();

        public int Compare(SessionPosition x, SessionPosition y)
        {
            var sequence = x.FirstSequence.CompareTo(y.FirstSequence);
            return sequence != 0 ? sequence : string.CompareOrdinal(x.SessionId, y.SessionId);
        }
    }

    private readonly Dictionary<long, Entry> _messages = [];
    private readonly SortedSet<Entry> _orderedMessages = [with(EntrySequenceComparer.Instance)];
    private readonly SortedSet<Entry> _activeMessages = [with(EntrySequenceComparer.Instance)];
    private readonly SortedSet<Entry> _lockedMessages = [with(EntrySequenceComparer.Instance)];
    private readonly SortedSet<Entry> _deferredMessages = [with(EntrySequenceComparer.Instance)];
    private readonly SortedSet<Entry> _scheduledMessages = [with(EntrySequenceComparer.Instance)];
    private readonly SortedSet<Entry> _activeByEnqueuedTime = [with(EntryEnqueuedTimeComparer.Instance)];
    private readonly Dictionary<string, SortedSet<Entry>> _messagesBySession = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, SortedSet<Entry>> _activeBySession = [with(StringComparer.Ordinal)];
    private readonly SortedSet<SessionPosition> _unlockedSessionPositions = [with(SessionPositionComparer.Instance)];
    private readonly Dictionary<string, int> _sessionMessageCounts = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, Entry> _lockedByToken = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, SortedSet<Entry>> _lockedBySession = [with(StringComparer.Ordinal)];
    private readonly PriorityQueue<Deadline, DateTimeOffset> _deadlines = new();
    private readonly PriorityQueue<long, DateTimeOffset> _scheduledDeadlines = new();
    private readonly Dictionary<string, SessionEntry> _sessions = [with(StringComparer.Ordinal)];
    private readonly int[] _stateCounts = new int[4];
    // Valid DateTimeOffset UTC ticks are always non-negative, so -1 represents "no scheduled message"
    // without colliding with any valid timestamp, including DateTimeOffset.MaxValue.
    private const long NoScheduledSnapshot = -1;
    private long _scheduledSnapshot = NoScheduledSnapshot;

    // Allow 64 records of slack for small queues. Above that, rebuild only when
    // at least half the heap is stale, amortizing the walk over previous changes.
    private const int DeadlineSlack = 64;

    internal (int General, int Scheduled) DeadlineCounts
    {
        get
        {
            lock (_sync)
            {
                return (_deadlines.Count, _scheduledDeadlines.Count);
            }
        }
    }

    private QueueCounts Counts() =>
        new(_stateCounts[(int)MessageState.Active], _stateCounts[(int)MessageState.Locked],
            _stateCounts[(int)MessageState.Deferred], _stateCounts[(int)MessageState.Scheduled]);

    private void TrackRestoredMessage(Entry entry)
    {
        // Session state survives restart, but the exclusive lease never does. Invalidate
        // its tokens before indexing and let ProcessDue persist the normal lock-expiry
        // transition before acquisition, renewal or settlement (with forwarding configured).
        if (RequiresSession && entry.State == MessageState.Locked &&
            !string.IsNullOrWhiteSpace(entry.Message.SessionId))
        {
            entry.LockToken = null;
            entry.LockedUntil = DateTimeOffset.MinValue;
        }

        TrackAdd(entry);
    }

    private void IndexEntryCore(Entry entry)
    {
        _messages.Add(entry.SequenceNumber, entry);
        _orderedMessages.Add(entry);
        AddSessionMessage(entry);
        _stateCounts[(int)entry.State]++;
        AddStateIndex(entry);
        IncrementSessionCount(entry);
        if (_activeCheckpoints is not null)
        {
            RecordEntryAdded(entry);
        }
    }

    private void UnindexLiveEntry(Entry entry)
    {
        if (_activeCheckpoints is not null)
        {
            RecordEntryRemoved(entry);
        }

        _messages.Remove(entry.SequenceNumber);
        _orderedMessages.Remove(entry);
        RemoveSessionMessage(entry);
        RemoveStateIndex(entry);
        _stateCounts[(int)entry.State]--;
        DecrementSessionCount(entry);
    }

    private void TrackAdd(Entry entry)
    {
        IndexEntryCore(entry);
        EnqueueDeadlines(entry);
        if (entry.State == MessageState.Scheduled)
        {
            RefreshScheduledSnapshotLocked();
        }
        PulseSession(entry.Message.SessionId);
    }

    private Entry? TrackRemove(long sequenceNumber)
    {
        if (!_messages.Remove(sequenceNumber, out var entry))
        {
            return null;
        }

        if (_activeCheckpoints is not null)
        {
            RecordEntryRemoved(entry);
        }

        var wasScheduled = entry.State == MessageState.Scheduled;
        _orderedMessages.Remove(entry);
        RemoveSessionMessage(entry);
        RemoveStateIndex(entry);
        _stateCounts[(int)entry.State]--;
        DecrementSessionCount(entry);
        CompactDeadlines();
        if (wasScheduled)
        {
            RefreshScheduledSnapshotLocked();
            PulseSession(entry.Message.SessionId);
        }
        return entry;
    }

    private void Transition(Entry entry, MessageState state, int deliveryCount, string? lockToken, DateTimeOffset? lockedUntil)
    {
        if (_activeCheckpoints is not null)
        {
            RecordEntryMutation(entry);
        }

        var wasScheduled = entry.State == MessageState.Scheduled;
        RemoveStateIndex(entry);
        if (entry.State != state)
        {
            _stateCounts[(int)entry.State]--;
            _stateCounts[(int)state]++;
            entry.State = state;
        }
        entry.DeliveryCount = deliveryCount;
        entry.LockToken = lockToken;
        entry.LockedUntil = lockedUntil;
        AddStateIndex(entry);
        if (lockToken is not null && lockedUntil is { } lockDeadline)
        {
            _deadlines.Enqueue(Deadline.ForEntry(DeadlineKind.MessageLock, entry.SequenceNumber), lockDeadline);
        }
        if (state != MessageState.Locked && entry.ExpiresAt is { } expiresAt)
        {
            _deadlines.Enqueue(Deadline.ForEntry(DeadlineKind.MessageExpiry, entry.SequenceNumber), expiresAt);
        }
        CompactDeadlines();
        NotifyDeadLetterWaiters();
        if (wasScheduled || state == MessageState.Scheduled)
        {
            RefreshScheduledSnapshotLocked();
        }
        if (state == MessageState.Active)
        {
            PulseSession(entry.Message.SessionId);
        }
    }

    private void AddStateIndex(Entry entry)
    {
        switch (entry.State)
        {
            case MessageState.Active:
                _activeMessages.Add(entry);
                _activeByEnqueuedTime.Add(entry);
                AddSessionActive(entry);
                break;
            case MessageState.Locked:
                _lockedMessages.Add(entry);
                AddLockedIndex(entry);
                break;
            case MessageState.Deferred:
                _deferredMessages.Add(entry);
                break;
            case MessageState.Scheduled:
                _scheduledMessages.Add(entry);
                break;
            default:
                break;
        }
    }

    private void RemoveStateIndex(Entry entry)
    {
        switch (entry.State)
        {
            case MessageState.Active:
                _activeMessages.Remove(entry);
                _activeByEnqueuedTime.Remove(entry);
                RemoveSessionActive(entry);
                break;
            case MessageState.Locked:
                _lockedMessages.Remove(entry);
                RemoveLockedIndex(entry);
                break;
            case MessageState.Deferred:
                _deferredMessages.Remove(entry);
                break;
            case MessageState.Scheduled:
                _scheduledMessages.Remove(entry);
                break;
            default:
                break;
        }
    }

    private void AddSessionMessage(Entry entry)
    {
        if (entry.Message.SessionId is not { } sessionId || string.IsNullOrWhiteSpace(sessionId))
        {
            return;
        }

        if (!_messagesBySession.TryGetValue(sessionId, out var entries))
        {
            entries = [with(EntrySequenceComparer.Instance)];
            _messagesBySession.Add(sessionId, entries);
        }

        entries.Add(entry);
    }

    private void RemoveSessionMessage(Entry entry)
    {
        if (entry.Message.SessionId is not { } sessionId || string.IsNullOrWhiteSpace(sessionId) ||
            !_messagesBySession.TryGetValue(sessionId, out var entries))
        {
            return;
        }

        entries.Remove(entry);
        if (entries.Count == 0)
        {
            _messagesBySession.Remove(sessionId);
        }
    }

    private bool IsSessionLocked(string sessionId) =>
        _sessions.TryGetValue(sessionId, out var session) && session.LockOwner is not null;

    private void RemoveUnlockedSessionPosition(string sessionId)
    {
        if (_activeBySession.TryGetValue(sessionId, out var entries) && entries.Min is { } first)
        {
            _unlockedSessionPositions.Remove(new SessionPosition(first.SequenceNumber, sessionId));
        }
    }

    private void UpdateUnlockedSessionPosition(string sessionId)
    {
        if (!IsSessionLocked(sessionId) &&
            _activeBySession.TryGetValue(sessionId, out var entries) &&
            entries.Min is { } first)
        {
            _unlockedSessionPositions.Add(new SessionPosition(first.SequenceNumber, sessionId));
        }
    }

    private void AddSessionActive(Entry entry)
    {
        if (entry.Message.SessionId is not { } sessionId || string.IsNullOrWhiteSpace(sessionId))
        {
            return;
        }

        if (!_activeBySession.TryGetValue(sessionId, out var entries))
        {
            entries = [with(EntrySequenceComparer.Instance)];
            _activeBySession.Add(sessionId, entries);
            entries.Add(entry);
            if (!IsSessionLocked(sessionId))
            {
                _unlockedSessionPositions.Add(new SessionPosition(entry.SequenceNumber, sessionId));
            }
            return;
        }

        var previousFirst = entries.Min;
        entries.Add(entry);
        var nextFirst = entries.Min!;
        if (!IsSessionLocked(sessionId) && (previousFirst is null || nextFirst.SequenceNumber != previousFirst.SequenceNumber))
        {
            if (previousFirst is not null)
            {
                _unlockedSessionPositions.Remove(new SessionPosition(previousFirst.SequenceNumber, sessionId));
            }
            _unlockedSessionPositions.Add(new SessionPosition(nextFirst.SequenceNumber, sessionId));
        }
    }

    private void RemoveSessionActive(Entry entry)
    {
        if (entry.Message.SessionId is not { } sessionId || string.IsNullOrWhiteSpace(sessionId) ||
            !_activeBySession.TryGetValue(sessionId, out var entries))
        {
            return;
        }

        var previousFirst = entries.Min;
        entries.Remove(entry);
        var locked = IsSessionLocked(sessionId);
        if (entries.Count == 0)
        {
            _activeBySession.Remove(sessionId);
            if (!locked && previousFirst is not null)
            {
                _unlockedSessionPositions.Remove(new SessionPosition(previousFirst.SequenceNumber, sessionId));
            }
        }
        else if (entries.Min is { } nextFirst && !locked &&
                 (previousFirst is null || nextFirst.SequenceNumber != previousFirst.SequenceNumber))
        {
            if (previousFirst is not null)
            {
                _unlockedSessionPositions.Remove(new SessionPosition(previousFirst.SequenceNumber, sessionId));
            }
            _unlockedSessionPositions.Add(new SessionPosition(nextFirst.SequenceNumber, sessionId));
        }
    }

    private void AddLockedIndex(Entry entry)
    {
        if (entry.LockToken is { } token)
        {
            _lockedByToken[token] = entry;
        }

        if (entry.Message.SessionId is not { } sessionId || string.IsNullOrWhiteSpace(sessionId))
        {
            return;
        }

        if (!_lockedBySession.TryGetValue(sessionId, out var entries))
        {
            entries = [with(EntrySequenceComparer.Instance)];
            _lockedBySession.Add(sessionId, entries);
        }
        entries.Add(entry);
    }

    private void RemoveLockedIndex(Entry entry)
    {
        if (entry.LockToken is { } token &&
            _lockedByToken.TryGetValue(token, out var current) &&
            ReferenceEquals(current, entry))
        {
            _lockedByToken.Remove(token);
        }

        if (entry.Message.SessionId is not { } sessionId || string.IsNullOrWhiteSpace(sessionId) ||
            !_lockedBySession.TryGetValue(sessionId, out var entries))
        {
            return;
        }

        entries.Remove(entry);
        if (entries.Count == 0)
        {
            _lockedBySession.Remove(sessionId);
        }
    }

    private void IncrementSessionCount(Entry entry)
    {
        if (entry.Message.SessionId is { } sessionId)
        {
            _sessionMessageCounts[sessionId] = _sessionMessageCounts.TryGetValue(sessionId, out var count) ? count + 1 : 1;
        }
    }

    private void DecrementSessionCount(Entry entry)
    {
        if (entry.Message.SessionId is not { } sessionId ||
            !_sessionMessageCounts.TryGetValue(sessionId, out var count))
        {
            return;
        }

        if (count <= 1)
        {
            _sessionMessageCounts.Remove(sessionId);
            CleanupSession(sessionId);
        }
        else
        {
            _sessionMessageCounts[sessionId] = count - 1;
        }
    }

    private void CleanupSession(string sessionId)
    {
        if (!_sessions.TryGetValue(sessionId, out var session) ||
            session.LockOwner is not null || session.State is not null)
        {
            return;
        }

        if (_sessionMessageCounts.TryGetValue(sessionId, out var count) && count > 0)
        {
            return;
        }

        _sessions.Remove(sessionId);
        // Deadline rebuilds enumerate session slots, including holes left by removals.
        // Shrink geometrically on removal so repeated renewals only scan O(live sessions + 256).
        if (_sessions.Capacity > 256 && _sessions.Count < _sessions.Capacity / 4)
        {
            _sessions.TrimExcess();
        }
    }

    private void EnqueueDeadlines(Entry entry, bool includeScheduled = true)
    {
        var hasDeadline = false;
        if (entry.ExpiresAt is { } expiresAt)
        {
            _deadlines.Enqueue(Deadline.ForEntry(DeadlineKind.MessageExpiry, entry.SequenceNumber), expiresAt);
            hasDeadline = true;
        }
        if (entry.LockedUntil is { } lockedUntil)
        {
            _deadlines.Enqueue(Deadline.ForEntry(DeadlineKind.MessageLock, entry.SequenceNumber), lockedUntil);
            hasDeadline = true;
        }
        if (includeScheduled && entry.State == MessageState.Scheduled && entry.ScheduledFor is { } scheduledFor)
        {
            _scheduledDeadlines.Enqueue(entry.SequenceNumber, scheduledFor);
            hasDeadline = true;
        }
        if (hasDeadline)
        {
            NotifyDeadLetterWaiters();
        }
    }

    private void RebuildDeadlines(bool includeScheduled = true)
    {
        _deadlines.Clear();
        if (includeScheduled)
        {
            _scheduledDeadlines.Clear();
        }
        foreach (var entry in _orderedMessages)
        {
            EnqueueDeadlines(entry, includeScheduled);
        }
        foreach (var session in _sessions.Values)
        {
            if (session.LockOwner is not null && session.LockedUntil is { } until)
            {
                _deadlines.Enqueue(Deadline.ForSession(session), until);
            }
        }
        if (includeScheduled)
        {
            RefreshScheduledSnapshotLocked();
        }
    }

    private void CompactDeadlines()
    {
        // At most one expiry per message, one lock per locked message and one lease per session.
        long bound = (long)_messages.Count + _lockedByToken.Count + _sessions.Count;
        if (bound == 0)
        {
            _deadlines.Clear();
        }
        else if (_deadlines.Count > 2 * bound + DeadlineSlack)
        {
            RebuildDeadlines(includeScheduled: false);
        }
    }

    private void CompactScheduledDeadlines()
    {
        int scheduled = _stateCounts[(int)MessageState.Scheduled];
        if (scheduled == 0)
        {
            _scheduledDeadlines.Clear();
        }
        else if (_scheduledDeadlines.Count > 2L * scheduled + DeadlineSlack)
        {
            // PublishDue may already have claimed a batch outside the lock.
            // Only retain outstanding records; rebuilding from messages would reissue that batch.
            var live = new List<(long, DateTimeOffset)>(scheduled);
            foreach (var (sequence, due) in _scheduledDeadlines.UnorderedItems)
            {
                if (
                    _messages.TryGetValue(sequence, out var entry)
                    && entry.State == MessageState.Scheduled
                    && entry.ScheduledFor == due
                )
                {
                    live.Add((sequence, due));
                }
            }
            _scheduledDeadlines.Clear();
            _scheduledDeadlines.EnqueueRange(live);
        }
    }

    /// <summary>Returns whether scheduled messages exist and the earliest pending scheduled deadline without taking a lock.</summary>
    internal (bool HasScheduled, DateTimeOffset NextDue) GetScheduledState()
    {
        var snapshot = Volatile.Read(ref _scheduledSnapshot);
        return snapshot == NoScheduledSnapshot
            ? (false, new DateTimeOffset(DateTimeOffset.MaxValue.UtcTicks, TimeSpan.Zero))
            : (true, new DateTimeOffset(snapshot, TimeSpan.Zero));
    }

    private void RefreshScheduledSnapshotLocked()
    {
        CompactScheduledDeadlines();
        while (_scheduledDeadlines.TryPeek(out var sequence, out var scheduledFor) &&
               (!_messages.TryGetValue(sequence, out var entry) ||
                entry.State != MessageState.Scheduled ||
                entry.ScheduledFor != scheduledFor))
        {
            _scheduledDeadlines.Dequeue();
        }

        var snapshot = _stateCounts[(int)MessageState.Scheduled] > 0
            ? _scheduledDeadlines.TryPeek(out _, out var due) ? due.UtcTicks : DateTimeOffset.MaxValue.UtcTicks
            : NoScheduledSnapshot;
        if (Volatile.Read(ref _scheduledSnapshot) != snapshot)
        {
            Volatile.Write(ref _scheduledSnapshot, snapshot);
        }
    }

    private DateTimeOffset GetNextDueLocked()
    {
        var nextDue = DateTimeOffset.MaxValue;
        if (_scheduledDeadlines.TryPeek(out _, out var scheduled) && scheduled < nextDue)
        {
            nextDue = scheduled;
        }
        if (_deadlines.TryPeek(out _, out var deadline) && deadline < nextDue)
        {
            nextDue = deadline;
        }
        if (_parent is { } parent)
        {
            var parentDue = parent.GetNextDueLocked();
            if (parentDue < nextDue)
            {
                nextDue = parentDue;
            }
        }
        return nextDue;
    }

    internal (
        DateTimeOffset? Lock,
        DateTimeOffset? Scheduled,
        DateTimeOffset? Expiry
    ) GetDebugDeadlines()
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            DateTimeOffset? nextLock = null,
                scheduled = null,
                expiry = null;
            static DateTimeOffset? Earlier(DateTimeOffset? a, DateTimeOffset? b) =>
                b is not null && (a is null || b < a) ? b : a;
            foreach (var entry in _messages.Values)
            {
                if (entry.State == MessageState.Locked)
                {
                    nextLock = Earlier(nextLock, entry.LockedUntil);
                }
                if (entry.State == MessageState.Scheduled)
                {
                    scheduled = Earlier(scheduled, entry.ScheduledFor);
                }
                // A lock postpones expiry until the lock is released.
                if (entry.ExpiresAt is { } expires)
                {
                    expiry = Earlier(
                        expiry,
                        entry.State == MessageState.Locked && entry.LockedUntil > expires
                            ? entry.LockedUntil
                            : expires
                    );
                }
            }
            foreach (var session in _sessions.Values)
            {
                if (session.LockOwner is not null)
                {
                    nextLock = Earlier(nextLock, session.LockedUntil);
                }
            }
            return (nextLock, scheduled, expiry);
        }
    }

    private bool IsLiveEntry(Entry entry) =>
        _messages.TryGetValue(entry.SequenceNumber, out var current) && ReferenceEquals(current, entry);

    private static Entry SequenceBound(long sequence) => new()
    {
        Message = new Message(),
        EnqueuedTime = DateTimeOffset.MinValue,
        SequenceNumber = sequence,
    };

    private void ClearContents()
    {
        if (_activeCheckpoints is not null)
        {
            foreach (var entry in _orderedMessages)
            {
                RecordEntryRemoved(entry);
            }
        }

        _messages.Clear();
        _orderedMessages.Clear();
        _activeMessages.Clear();
        _lockedMessages.Clear();
        _deferredMessages.Clear();
        _scheduledMessages.Clear();
        _activeByEnqueuedTime.Clear();
        _messagesBySession.Clear();
        _activeBySession.Clear();
        _unlockedSessionPositions.Clear();
        _sessionMessageCounts.Clear();
        _lockedByToken.Clear();
        _lockedBySession.Clear();
        _deadlines.Clear();
        _scheduledDeadlines.Clear();
        Volatile.Write(ref _scheduledSnapshot, NoScheduledSnapshot);
    }
}
