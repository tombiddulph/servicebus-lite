using ServiceBusLite.Broker.Diagnostics;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    /// <summary>
    /// Acquires a named session for exclusive ordered delivery until the lease expires.
    /// Returns <c>null</c> when another active receiver holds the session.
    /// </summary>
    public SessionAcquisition? TryAcquireSession(string sessionId, string owner)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(owner);
        lock (_sync)
        {
            ThrowIfDisposed();
            if (!RequiresSession)
            {
                throw new InvalidOperationException("The entity is not session-enabled.");
            }

            ProcessDue();
            var now = _time.GetUtcNow();
            RecordActivity(now);
            if (_sessions.TryGetValue(sessionId, out var existing) &&
                existing.LockOwner is not null && existing.LockedUntil > now)
            {
                return null;
            }

            var session = existing ?? (_sessions[sessionId] = new SessionEntry { SessionId = sessionId, ChangeVersion = ++_changeVersion });
            if (session.LockOwner is null)
            {
                RemoveUnlockedSessionPosition(sessionId);
            }

            var until = AddDuration(now, Options.LockDuration);
            session.LockOwner = owner;
            session.LockedUntil = until;
            _deadlines.Enqueue(Deadline.ForSession(session), until);
            NotifyDeadLetterWaiters();
            return new SessionAcquisition(sessionId, until);
        }
    }

    /// <summary>Acquires the earliest unlocked session with an active message, if any.</summary>
    public SessionAcquisition? AcquireNextSession(string owner)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(owner);
        lock (_sync)
        {
            ThrowIfDisposed();
            if (!RequiresSession)
            {
                throw new InvalidOperationException("The entity is not session-enabled.");
            }

            ProcessDue();
            var now = _time.GetUtcNow();
            RecordActivity(now);
            while (_unlockedSessionPositions.Count > 0)
            {
                var position = _unlockedSessionPositions.Min;
                var sessionId = position.SessionId;
                _unlockedSessionPositions.Remove(position);
                if (_sessions.TryGetValue(sessionId, out var existing) &&
                    existing.LockOwner is not null && existing.LockedUntil > now)
                {
                    continue;
                }

                var session = existing ?? (_sessions[sessionId] = new SessionEntry { SessionId = sessionId, ChangeVersion = ++_changeVersion });
                var until = AddDuration(now, Options.LockDuration);
                session.LockOwner = owner;
                session.LockedUntil = until;
                _deadlines.Enqueue(Deadline.ForSession(session), until);
                NotifyDeadLetterWaiters();
                return new SessionAcquisition(sessionId, until);
            }
            return null;
        }
    }

    public bool ValidateSessionLock(string sessionId, string owner)
    {
        lock (_sync)
        {
            ProcessDue();
            return HasSessionLock(sessionId, owner);
        }
    }

    /// <summary>Releases an owned session lease and returns its locked messages for redelivery.</summary>
    public bool ReleaseSessionLock(string sessionId, string owner)
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            ProcessDue();
            if (!HasSessionLock(sessionId, owner))
            {
                return false;
            }

            var session = _sessions[sessionId];
            session.LockOwner = null;
            session.LockedUntil = null;
            UpdateUnlockedSessionPosition(sessionId);
            ReleaseSessionMessages(sessionId, abandoned: true);
            CleanupSession(sessionId);
            CompactDeadlines();
            PulseSession(sessionId);
            // Detach has already removed the registration. An idle write failure
            // must not leave a lease behind that no link can release.
            RecordActivity();
            return true;
        }
    }

    /// <summary>Extends an owned session lease and all messages currently locked in that session.</summary>
    public DateTimeOffset? RenewSessionLock(string sessionId, string owner)
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            ProcessDue();
            if (!HasSessionLock(sessionId, owner))
            {
                return null;
            }

            var session = _sessions[sessionId];
            var until = AddDuration(_time.GetUtcNow(), Options.LockDuration);
            RecordActivity();
            Entry[] locked = _lockedBySession.TryGetValue(sessionId, out var lockedSet) ? [.. lockedSet] : [];
            if (_store is not null && locked.Length > 0)
            {
                _store.UpdateLifecycleBatch(_storageKey, [.. locked.Select(entry =>
                    new LifecycleUpdate(entry.SequenceNumber, MessageState.Locked, entry.DeliveryCount, entry.LockToken, until))]);
            }
            session.LockedUntil = until;
            _deadlines.Enqueue(Deadline.ForSession(session), until);
            foreach (var entry in locked)
            {
                if (_activeCheckpoints is not null)
                {
                    RecordEntryMutation(entry);
                }

                entry.LockedUntil = until;
                _deadlines.Enqueue(Deadline.ForEntry(DeadlineKind.MessageLock, entry.SequenceNumber), until);
                Record(entry, LockRenewed);
            }
            CompactDeadlines();
            NotifyDeadLetterWaiters();
            return until;
        }
    }

    public bool TryGetSessionState(string sessionId, string owner, out byte[]? state)
    {
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            state = null;
            if (!HasSessionLock(sessionId, owner))
            {
                return false;
            }

            state = _sessions[sessionId].State is { } bytes ? [.. bytes] : null;
            return true;
        }
    }

    public bool TrySetSessionState(string sessionId, string owner, byte[]? state)
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            ProcessDue();
            RecordActivity();
            if (!HasSessionLock(sessionId, owner))
            {
                return false;
            }

            var session = _sessions[sessionId];
            var normalized = state is { Length: > 0 } ? state.ToArray() : null;
            var updated = normalized is null ? (DateTimeOffset?)null : _time.GetUtcNow();
            if (_store is not null)
            {
                if (normalized is null)
                {
                    _store.DeleteSession(_storageKey, sessionId);
                }
                else
                {
                    _store.SaveSession(_storageKey, sessionId, normalized, updated!.Value);
                }
            }
            session.State = normalized;
            session.StateUpdatedAt = updated;
            if (normalized is null)
            {
                CleanupSession(sessionId);
            }
            PulseSession(sessionId);

            return true;
        }
    }

    /// <summary>Lists session IDs with active messages or stored state, paged for the management API.</summary>
    public IReadOnlyList<string> GetMessageSessions(DateTimeOffset lastUpdatedTime, int skip, int top)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(skip);
        ArgumentOutOfRangeException.ThrowIfNegative(top);
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            var ids = new HashSet<string>(StringComparer.Ordinal);
            if (lastUpdatedTime >= DateTimeOffset.MaxValue.AddDays(-1))
            {
                foreach (var sessionId in _activeBySession.Keys)
                {
                    ids.Add(sessionId);
                }

                foreach (var session in _sessions.Values)
                {
                    if (session.State is not null)
                    {
                        ids.Add(session.SessionId);
                    }
                }
            }
            else
            {
                foreach (var session in _sessions.Values)
                {
                    if (session.State is not null && session.StateUpdatedAt >= lastUpdatedTime)
                    {
                        ids.Add(session.SessionId);
                    }
                }
            }
            return [.. ids.Order(StringComparer.Ordinal).Skip(skip).Take(top)];
        }
    }

    /// <summary>
    /// Receives the next active message in one owned session in sequence order.
    /// Returns false when the session lock is no longer held.
    /// </summary>
    public bool TryReceiveSession(string sessionId, string owner, ReceiveMode mode, out ReceivedMessage? received) =>
        TryReceiveSessionCore(sessionId, owner, mode, clonePayload: true, out received);

    internal bool TryReceiveSessionForDelivery(string sessionId, string owner, ReceiveMode mode,
        out ReceivedMessage? received) =>
        TryReceiveSessionCore(sessionId, owner, mode, clonePayload: false, out received);

    private bool TryReceiveSessionCore(string sessionId, string owner, ReceiveMode mode, bool clonePayload,
        out ReceivedMessage? received)
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            ProcessDue();
            RecordActivity();
            received = null;
            if (!HasSessionLock(sessionId, owner))
            {
                return false;
            }

            while (_activeBySession.TryGetValue(sessionId, out var sessionEntries) &&
                   sessionEntries.Min is { } entry)
            {
                received = Deliver(entry, mode, clonePayload, _sessions[sessionId].LockedUntil);
                if (received is not null)
                {
                    return true;
                }
            }
            return true;
        }
    }

    /// <summary>
    /// Atomically retrieves deferred messages for one owned session. Returns <c>null</c>
    /// when the session lock is lost, or an empty list when any sequence is unavailable
    /// or belongs to another session.
    /// </summary>
    public IReadOnlyList<ReceivedMessage>? RetrieveDeferredSession(string sessionId, string owner,
        IReadOnlyList<long> sequenceNumbers, ReceiveMode mode) =>
        RetrieveDeferredSessionCore(sessionId, owner, sequenceNumbers, mode, clonePayload: true);

    internal IReadOnlyList<ReceivedMessage>? RetrieveDeferredSessionForDelivery(string sessionId, string owner,
        IReadOnlyList<long> sequenceNumbers, ReceiveMode mode) =>
        RetrieveDeferredSessionCore(sessionId, owner, sequenceNumbers, mode, clonePayload: false);

    private List<ReceivedMessage>? RetrieveDeferredSessionCore(string sessionId, string owner,
        IReadOnlyList<long> sequenceNumbers, ReceiveMode mode, bool clonePayload)
    {
        if (sequenceNumbers.Distinct().Count() != sequenceNumbers.Count)
        {
            throw new ArgumentException("Deferred sequence numbers must be unique.", nameof(sequenceNumbers));
        }

        lock (_sync)
        {
            ThrowIfDisposed();
            ProcessDue();
            RecordActivity();
            if (!HasSessionLock(sessionId, owner))
            {
                return null;
            }

            return RetrieveDeferredLocked(sequenceNumbers, mode, clonePayload, sessionId, _sessions[sessionId].LockedUntil);
        }
    }

    /// <summary>Validates an owned session lock and that a token belongs to a locked message in that session.</summary>
    public bool ValidateSessionMessageToken(string sessionId, string owner, string lockToken)
    {
        lock (_sync)
        {
            ProcessDue();
            return HasSessionLock(sessionId, owner) &&
                _lockedByToken.TryGetValue(lockToken, out var entry) &&
                entry.State == MessageState.Locked &&
                entry.LockToken == lockToken &&
                entry.Message.SessionId == sessionId;
        }
    }

    private bool HasSessionLock(string sessionId, string owner) =>
        _sessions.TryGetValue(sessionId, out var session) &&
        session.LockOwner == owner &&
        session.LockedUntil is { } until && until > _time.GetUtcNow();

    private void ReleaseSessionMessages(string sessionId, bool abandoned)
    {
        if (!_lockedBySession.TryGetValue(sessionId, out var locked))
        {
            return;
        }

        var now = _time.GetUtcNow();
        List<(Entry Entry, DiagnosticEventKind Kind)>? toActivate = null;
        List<(Entry Entry, DiagnosticEventKind? Release)>? toDelete = null;
        List<(Entry Entry, string Reason, string Description, DiagnosticEventKind? Release, bool Expired)>? toDeadLetter = null;
        foreach (var entry in locked.ToArray())
        {
            if (entry.State != MessageState.Locked)
            {
                continue;
            }

            ClassifyReleasedLocked(entry, now, abandoned, ref toActivate, ref toDelete, ref toDeadLetter);
        }

        CommitBulkTransitions(toActivate, toDelete, toDeadLetter, recordActivity: false);
    }
}
