using System.Security.Cryptography;
using ServiceBusLite.Broker.Diagnostics;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    /// <summary>Removes a not-yet-activated scheduled message. Returns false if it was already due.</summary>
    public bool CancelScheduled(long sequenceNumber)
    {
        lock (_sync)
        {
            if (IsTopicScheduleQueue)
            {
                ThrowIfDisposed();
                return TryCancelScheduledLocked([sequenceNumber], requireFutureDeadline: true, recordActivityOnSuccess: true);
            }

            ProcessDue();
            RecordActivity();
            return TryCancelScheduledLocked([sequenceNumber], requireFutureDeadline: false, recordActivityOnSuccess: false);
        }
    }

    /// <summary>
    /// Cancels every distinct requested scheduled message if all of them exist and are not yet due.
    /// Returns <c>false</c> without changing anything when any sequence is missing or no longer scheduled.
    /// </summary>
    internal bool TryCancelScheduledBatch(IReadOnlyList<long> sequenceNumbers)
    {
        ArgumentNullException.ThrowIfNull(sequenceNumbers);
        lock (_sync)
        {
            ThrowIfDisposed();
            return TryCancelScheduledLocked(sequenceNumbers, requireFutureDeadline: true, recordActivityOnSuccess: true);
        }
    }

    private bool TryCancelScheduledLocked(IReadOnlyList<long> sequenceNumbers, bool requireFutureDeadline,
        bool recordActivityOnSuccess)
    {
        var now = requireFutureDeadline || recordActivityOnSuccess ? _time.GetUtcNow() : default;
        var seen = new HashSet<long>();
        var pending = new List<long>(sequenceNumbers.Count);
        foreach (long sequence in sequenceNumbers)
        {
            if (!seen.Add(sequence))
            {
                continue;
            }

            if (!_messages.TryGetValue(sequence, out Entry? entry) || entry.State != MessageState.Scheduled ||
                (requireFutureDeadline && entry.ScheduledFor <= now))
            {
                return false;
            }

            pending.Add(sequence);
        }

        if (recordActivityOnSuccess)
        {
            RecordActivity(now);
        }

        if (pending.Count == 0)
        {
            return true;
        }

        _store?.DeleteBatch(_storageKey, pending);
        foreach (long sequence in pending)
        {
            RemoveCommitted(sequence, DiagnosticEventKind.Cancelled);
        }

        return true;
    }

    /// <summary>Receives the next available message, or <c>null</c> when none is deliverable.</summary>
    public ReceivedMessage? Receive(ReceiveMode mode)
    {
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            return RequiresSession ? null : ReceiveNext(mode, clonePayload: true);
        }
    }

    /// <summary>Broker-internal receive that shares the immutable stored payload with the caller.</summary>
    internal ReceivedMessage? ReceiveForDelivery(ReceiveMode mode)
    {
        lock (_sync)
        {
            ProcessDue();
            if (RequiresSession || _activeMessages.Count == 0)
            {
                return null;
            }

            // A failed activity write must leave the delivery available, especially
            // for ReceiveAndDelete where there is no subsequent settlement.
            RecordActivity();
            return ReceiveNext(mode, clonePayload: false);
        }
    }

    public SettlementResult Complete(string lockToken)
    {
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            return TryFindLocked(lockToken, out var entry) switch
            {
                true => RemoveLocked(entry),
                false => SettlementResult.LockLost,
            };
        }
    }

    public SettlementResult Abandon(string lockToken, Message? updatedMessage = null) =>
        AbandonCore(lockToken, updatedMessage, recordSettlement: true);

    internal SettlementResult ReleaseLock(string lockToken) =>
        AbandonCore(lockToken, updatedMessage: null, recordSettlement: false);

    private SettlementResult AbandonCore(string lockToken, Message? updatedMessage, bool recordSettlement)
    {
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            if (!TryFindLocked(lockToken, out var entry))
            {
                return SettlementResult.LockLost;
            }

            if (!ExpireReleased(entry, abandoned: true, updatedMessage: updatedMessage))
            {
                CommitUpdate(entry, MessageState.Active, entry.DeliveryCount, null, null, updatedMessage);
                Record(entry, Abandoned);
            }

            if (recordSettlement)
            {
                RecordSettlement();
            }

            return SettlementResult.Success;
        }
    }

    /// <summary>Extends the lock. Returns the new deadline, or <c>null</c> when the lock is lost.</summary>
    public DateTimeOffset? RenewLock(string lockToken)
    {
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            if (!TryFindLocked(lockToken, out var entry))
            {
                return null;
            }

            var lockedUntil = AddDuration(_time.GetUtcNow(), Options.LockDuration);
            CommitUpdate(entry, MessageState.Locked, entry.DeliveryCount, entry.LockToken, lockedUntil);
            Record(entry, LockRenewed);
            return lockedUntil;
        }
    }

    /// <summary>Hides the message from ordinary receives until retrieved by sequence number.</summary>
    public SettlementResult Defer(string lockToken, Message? updatedMessage = null)
    {
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            if (!TryFindLocked(lockToken, out var entry))
            {
                return SettlementResult.LockLost;
            }

            if (!ExpireReleased(entry, updatedMessage: updatedMessage))
            {
                CommitUpdate(entry, MessageState.Deferred, entry.DeliveryCount, null, null, updatedMessage);
                Record(entry, Deferred);
            }
            RecordSettlement();
            return SettlementResult.Success;
        }
    }

    /// <summary>Locks or removes a deferred message by sequence number, per the receive mode.</summary>
    public ReceivedMessage? RetrieveDeferred(long sequenceNumber, ReceiveMode mode)
    {
        var results = RetrieveDeferred([sequenceNumber], mode);
        return results.Count > 0 ? results[0] : null;
    }

    /// <summary>Atomically retrieves deferred messages, or none if any requested sequence is unavailable.</summary>
    public IReadOnlyList<ReceivedMessage> RetrieveDeferred(IReadOnlyList<long> sequenceNumbers, ReceiveMode mode) =>
        RetrieveDeferredCore(sequenceNumbers, mode, clonePayload: true);

    internal IReadOnlyList<ReceivedMessage> RetrieveDeferredForDelivery(IReadOnlyList<long> sequenceNumbers,
        ReceiveMode mode) =>
        RetrieveDeferredCore(sequenceNumbers, mode, clonePayload: false);

    private List<ReceivedMessage> RetrieveDeferredCore(IReadOnlyList<long> sequenceNumbers, ReceiveMode mode,
        bool clonePayload)
    {
        if (sequenceNumbers.Distinct().Count() != sequenceNumbers.Count)
        {
            throw new ArgumentException("Deferred sequence numbers must be unique.", nameof(sequenceNumbers));
        }

        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            return RetrieveDeferredLocked(sequenceNumbers, mode, clonePayload);
        }
    }

    private List<ReceivedMessage> RetrieveDeferredLocked(IReadOnlyList<long> sequenceNumbers, ReceiveMode mode,
        bool clonePayload, string? sessionId = null, DateTimeOffset? sessionLockedUntil = null)
    {
        var entries = sequenceNumbers.Select(sequenceNumber =>
            _messages.TryGetValue(sequenceNumber, out var entry) && entry.State == MessageState.Deferred && (sessionId is null || entry.Message.SessionId == sessionId) ? entry : null).ToArray();
        if (entries.Any(entry => entry is null))
        {
            return [];
        }

        var validEntries = entries.Select(entry => entry!).ToArray();
        if (mode == ReceiveMode.ReceiveAndDelete)
        {
            _store?.DeleteBatch(_storageKey, sequenceNumbers);
            foreach (var entry in validEntries)
            {
                TrackRemove(entry.SequenceNumber);
                Record(entry, DeferredRetrieved, nextAttempt: true);
                Record(entry, ReceivedAndDeleted, nextAttempt: true);
            }
            if (validEntries.Length > 0)
            {
                RecordSettlement();
            }
            return [.. validEntries.Select(entry => ToReceived(entry, MessageState.Active, null, null, clonePayload))];
        }

        if (!IsDeadLetterQueue && validEntries.FirstOrDefault(entry => entry.DeliveryCount >= Options.MaxDeliveryCount) is { } exhausted)
        {
            TransferToDeadLetter(exhausted, "MaxDeliveryCountExceeded",
                $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded.");
            return [];
        }

        var until = sessionLockedUntil ?? AddDuration(_time.GetUtcNow(), Options.LockDuration);
        var deliveries = validEntries.Select(entry =>
            (Entry: entry, Token: NewToken(), Count: entry.DeliveryCount + 1)).ToArray();
        _store?.UpdateLifecycleBatch(_storageKey, [.. deliveries.Select(item =>
            new LifecycleUpdate(item.Entry.SequenceNumber, MessageState.Locked, item.Count, item.Token, until))]);
        foreach (var item in deliveries)
        {
            Transition(item.Entry, MessageState.Locked, item.Count, item.Token, until);
            Record(item.Entry, DeferredRetrieved);
        }
        return [.. deliveries.Select(item => ToReceived(item.Entry, MessageState.Locked, item.Token, until, clonePayload))];
    }

    /// <summary>Moves a locked message to this queue's dead-letter queue with a reason.</summary>
    public SettlementResult DeadLetter(string lockToken, string reason, string? description = null,
        Message? updatedMessage = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(reason);
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            if (IsDeadLetterQueue)
            {
                return SettlementResult.InvalidState;
            }

            if (!TryFindLocked(lockToken, out var entry))
            {
                return SettlementResult.LockLost;
            }

            TransferToDeadLetter(entry, reason, description, updatedMessage: updatedMessage);
            RecordSettlement();
            return SettlementResult.Success;
        }
    }

    private Entry NewEntry(Message message, DateTimeOffset enqueuedAt, DateTimeOffset? scheduledFor, bool clonePayload = true)
    {
        var ttl = IsDeadLetterQueue ? null : message.TimeToLive;
        if (!IsDeadLetterQueue && Options.DefaultTimeToLive is TimeSpan entityTtl &&
            (ttl is null || entityTtl < ttl.Value))
        {
            ttl = entityTtl;
        }

        var entry = new Entry
        {
            Message = CloneMessage(message, clonePayload),
            EnqueuedTime = enqueuedAt,
            ExpiresAt = ttl is TimeSpan t && t > TimeSpan.Zero ? AddDuration(enqueuedAt, t) : null,
            ScheduledFor = scheduledFor,
        };
        return entry;
    }

    internal void ProcessTimeChange()
    {
        lock (_sync)
        {
            ProcessDue();
        }
    }

    /// <summary>Advances time-dependent state: activates schedules and processes expiry.</summary>
    private void ProcessDue()
    {
        ThrowIfDisposed();
        _parent?.ProcessDue();
        var now = _time.GetUtcNow();
        HashSet<Entry>? dueEntries = null;
        List<SessionEntry>? expiredSessions = null;

        void AddDueEntry(Entry entry) => (dueEntries ??= []).Add(entry);

        var scheduledDeadlinesChanged = false;
        if (!IsTopicScheduleQueue && _scheduledDeadlines.TryPeek(out _, out var scheduledNext) && scheduledNext <= now)
        {
            scheduledDeadlinesChanged = true;
            while (_scheduledDeadlines.TryPeek(out var sequence, out var scheduledFor) && scheduledFor <= now)
            {
                _scheduledDeadlines.Dequeue();
                if (_messages.TryGetValue(sequence, out var entry) && entry.ScheduledFor == scheduledFor)
                {
                    AddDueEntry(entry);
                }
            }
        }

        if (_deadlines.TryPeek(out _, out var deadlineNext) && deadlineNext <= now)
        {
            while (_deadlines.TryPeek(out var deadline, out var dueAt) && dueAt <= now)
            {
                _deadlines.Dequeue();
                switch (deadline.Kind)
                {
                    case DeadlineKind.MessageExpiry:
                        if (_messages.TryGetValue(deadline.Sequence, out var expiring) &&
                            expiring.ExpiresAt == dueAt)
                        {
                            AddDueEntry(expiring);
                        }
                        break;
                    case DeadlineKind.MessageLock:
                        if (_messages.TryGetValue(deadline.Sequence, out var locked) &&
                            locked.State == MessageState.Locked &&
                            locked.LockedUntil == dueAt)
                        {
                            AddDueEntry(locked);
                        }
                        break;
                    case DeadlineKind.SessionLock:
                        if (deadline.Session is { } session &&
                            _sessions.TryGetValue(session.SessionId, out var current) &&
                            ReferenceEquals(current, session) &&
                            session.LockOwner is not null &&
                            session.LockedUntil == dueAt)
                        {
                            (expiredSessions ??= []).Add(session);
                        }
                        break;
                }
            }
        }

        if (dueEntries is null && expiredSessions is null)
        {
            if (scheduledDeadlinesChanged)
            {
                RefreshScheduledSnapshotLocked();
            }
            return;
        }

        try
        {
            List<(Entry Entry, string Reason, string Description)>? due = null;
            if (dueEntries is not null)
            {
                foreach (var entry in dueEntries.OrderBy(entry => entry.SequenceNumber))
                {
                    if (!IsLiveEntry(entry))
                    {
                        continue;
                    }

                    var lockExpired = entry.State == MessageState.Locked &&
                                      entry.LockedUntil is not null && entry.LockedUntil <= now;

                    // A live lock owns the message past its TTL; expiry is applied as soon as it is released.
                    if (entry.State == MessageState.Locked && !lockExpired)
                    {
                        continue;
                    }

                    if (entry.ExpiresAt is not null && entry.ExpiresAt <= now)
                    {
                        (due ??= []).Add((entry, "MessageTimeToLiveExpired", "Message TTL elapsed."));
                    }
                    else if (lockExpired && !IsDeadLetterQueue && entry.DeliveryCount >= Options.MaxDeliveryCount)
                    {
                        (due ??= []).Add((entry, "MaxDeliveryCountExceeded",
                            $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded."));
                    }
                    else if (lockExpired || !IsTopicScheduleQueue && entry.State == MessageState.Scheduled && entry.ScheduledFor <= now)
                    {
                        CommitUpdate(entry, MessageState.Active, entry.DeliveryCount, null, null);
                        Record(entry, lockExpired ? LockExpired : Activated);
                    }
                }
            }

            if (expiredSessions is not null)
            {
                foreach (var session in expiredSessions)
                {
                    if (_sessions.TryGetValue(session.SessionId, out var current) && ReferenceEquals(current, session))
                    {
                        session.LockOwner = null;
                        session.LockedUntil = null;
                        UpdateUnlockedSessionPosition(session.SessionId);
                    }
                }
            }

            if (due is not null)
            {
                foreach (var (entry, reason, description) in due)
                {
                    var expired = reason == "MessageTimeToLiveExpired";
                    DiagnosticEventKind? release = entry.State == MessageState.Locked ? LockExpired : null;
                    if (!IsDeadLetterQueue && (!expired || Options.DeadLetterOnExpiration))
                    {
                        TransferToDeadLetter(entry, reason, description, release, expired);
                    }
                    else
                    {
                        DeleteExpired(entry, release);
                    }
                    if (!string.IsNullOrWhiteSpace(entry.Message.SessionId))
                    {
                        PulseSession(entry.Message.SessionId);
                    }
                }
            }
            if (expiredSessions is not null)
            {
                foreach (var session in expiredSessions)
                {
                    if (_sessions.TryGetValue(session.SessionId, out var current) && ReferenceEquals(current, session))
                    {
                        CleanupSession(session.SessionId);
                    }
                    PulseSession(session.SessionId);
                }
                CompactDeadlines();
            }
        }
        catch
        {
            RebuildDeadlines();
            throw;
        }

        if (scheduledDeadlinesChanged)
        {
            RefreshScheduledSnapshotLocked();
        }
        Pulse(broadcastToSessions: false);
    }

    private ReceivedMessage? ReceiveNext(ReceiveMode mode, bool clonePayload)
    {
        while (_activeMessages.Count > 0 && _activeMessages.Min is { } entry)
        {
            if (RequiresSession)
            {
                return null;
            }

            var received = Deliver(entry, mode, clonePayload);
            if (received is not null)
            {
                return received;
            }
        }
        return null;
    }

    private ReceivedMessage? Deliver(Entry entry, ReceiveMode mode, bool clonePayload, DateTimeOffset? sessionLockedUntil = null)
    {
        if (mode == ReceiveMode.ReceiveAndDelete)
        {
            CommitDelete(entry);
            RecordSettlement();
            Record(entry, ReceivedAndDeleted, nextAttempt: true);
            return ToReceived(entry, MessageState.Active, null, null, clonePayload);
        }

        var deliveryCount = entry.DeliveryCount + 1;
        if (!IsDeadLetterQueue && deliveryCount > Options.MaxDeliveryCount)
        {
            TransferToDeadLetter(entry, "MaxDeliveryCountExceeded",
                $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded.");
            return null;
        }

        var lockToken = NewToken();
        var lockedUntil = sessionLockedUntil ?? AddDuration(_time.GetUtcNow(), Options.LockDuration);
        CommitUpdate(entry, MessageState.Locked, deliveryCount, lockToken, lockedUntil);
        Record(entry, Delivered);
        return ToReceived(entry, MessageState.Locked, lockToken, lockedUntil, clonePayload);
    }

    private bool ExpireReleased(Entry entry, bool abandoned = false, Message? updatedMessage = null)
    {
        if (entry.ExpiresAt is DateTimeOffset expiresAt && expiresAt <= _time.GetUtcNow())
        {
            DiagnosticEventKind? release = abandoned ? Abandoned : null;
            if (!IsDeadLetterQueue && Options.DeadLetterOnExpiration)
            {
                TransferToDeadLetter(entry, "MessageTimeToLiveExpired", "Message TTL elapsed.", release, expired: true,
                    updatedMessage: updatedMessage);
            }
            else
            {
                DeleteExpired(entry, release);
            }

            return true;
        }

        if (!abandoned || IsDeadLetterQueue || entry.DeliveryCount < Options.MaxDeliveryCount)
        {
            return false;
        }

        TransferToDeadLetter(entry, "MaxDeliveryCountExceeded",
            $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded.", Abandoned, updatedMessage: updatedMessage);
        return true;
    }

    private SettlementResult RemoveLocked(Entry entry)
    {
        CommitDelete(entry);
        RecordSettlement();
        Record(entry, Completed);
        return SettlementResult.Success;
    }

    private bool TryFindLocked(string lockToken, out Entry entry)
    {
        if (_lockedByToken.TryGetValue(lockToken, out var found) &&
            found.State == MessageState.Locked && found.LockToken == lockToken)
        {
            entry = found;
            return true;
        }

        entry = null!;
        return false;
    }

    internal bool TryGetLockedMessage(string lockToken, out Message? message)
    {
        lock (_sync)
        {
            ProcessDue();
            if (TryFindLocked(lockToken, out var entry))
            {
                message = entry.Message;
                return true;
            }

            message = null;
            return false;
        }
    }

    private void DeleteExpired(Entry entry, DiagnosticEventKind? release)
    {
        CommitDelete(entry);
        if (release.HasValue)
        {
            Record(entry, release.Value);
        }

        Record(entry, Expired);
    }

    private static DateTimeOffset AddDuration(DateTimeOffset start, TimeSpan duration) =>
        duration >= DateTimeOffset.MaxValue - start ? DateTimeOffset.MaxValue : start.ToUniversalTime() + duration;

    /// <summary>Persists an in-place change before mutating the live entry, so a failed write leaves memory untouched.</summary>
    private void CommitUpdate(Entry entry, MessageState state, int deliveryCount, string? lockToken,
        DateTimeOffset? lockedUntil, Message? updatedMessage = null)
    {
        if (updatedMessage is null)
        {
            _store?.UpdateLifecycle(_storageKey, entry.SequenceNumber, state, deliveryCount, lockToken, lockedUntil);
        }
        else
        {
            _store?.UpdateLifecycleAndMessage(_storageKey, entry.SequenceNumber,
                PersistedMessageCodec.ToPersisted(entry, updatedMessage, state, deliveryCount, lockToken, lockedUntil));
            if (_activeCheckpoints is not null)
            {
                RecordEntryMutation(entry);
            }

            entry.Message = updatedMessage;
        }

        // A live lock owns the message past its TTL; releasing it restores the expiry deadline.
        Transition(entry, state, deliveryCount, lockToken, lockedUntil);
    }

    private void CommitDelete(Entry entry)
    {
        _store?.Delete(_storageKey, entry.SequenceNumber);
        TrackRemove(entry.SequenceNumber);
    }

    private void RemoveCommitted(long sequence, DiagnosticEventKind kind = Removed)
    {
        if (TrackRemove(sequence) is { } entry)
        {
            Record(entry, kind);
        }
    }

    private static ReceivedMessage ToReceived(Entry entry, MessageState state, string? lockToken, DateTimeOffset? lockedUntil,
        bool clonePayload) =>
        new(CloneMessage(entry.Message, clonePayload), entry.SequenceNumber, entry.DeliveryCount, entry.EnqueuedTime, entry.ExpiresAt, state, lockToken, lockedUntil);

    private static Message CloneMessage(Message message, bool clonePayload = true) =>
        message.Clone(clonePayload);

    private static string NewToken()
    {
        Span<byte> bytes = stackalloc byte[16];
        RandomNumberGenerator.Fill(bytes);
        return Convert.ToHexString(bytes);
    }
}
