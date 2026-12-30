using System.Security.Cryptography;
using Microsoft.Data.Sqlite;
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

    /// <summary>
    /// Broker-internal batch receive that shares immutable stored payloads with the caller
    /// and commits all lifecycle updates or deletes in a single SQLite transaction.
    /// </summary>
    internal IReadOnlyList<ReceivedMessage> ReceiveBatchForDelivery(ReceiveMode mode, int maxCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        lock (_sync)
        {
            ProcessDue();
            if (RequiresSession || _activeMessages.Count == 0)
            {
                return [];
            }

            if (maxCount == 1)
            {
                RecordActivity();
                var single = ReceiveNext(mode, clonePayload: false);
                return single is null ? [] : [single];
            }

            if (mode == ReceiveMode.ReceiveAndDelete)
            {
                var count = Math.Min(maxCount, _activeMessages.Count);
                var selected = new Entry[count];
                var index = 0;
                foreach (var entry in _activeMessages)
                {
                    selected[index++] = entry;
                    if (index == count)
                    {
                        break;
                    }
                }

                if (_store is not null)
                {
                    var sequences = new long[count];
                    for (var i = 0; i < count; i++)
                    {
                        sequences[i] = selected[i].SequenceNumber;
                    }

                    _store.RunInTransaction(() =>
                    {
                        RecordActivity();
                        _store.DeleteBatch(_storageKey, sequences);
                    });
                }
                else
                {
                    RecordActivity();
                }

                var results = new ReceivedMessage[count];
                for (var i = 0; i < count; i++)
                {
                    var entry = selected[i];
                    TrackRemove(entry.SequenceNumber);
                    Record(entry, ReceivedAndDeleted, nextAttempt: true);
                    results[i] = ToReceived(entry, MessageState.Active, null, null, clonePayload: false);
                }

                RecordSettlement();
                return results;
            }

            var deliveries = new List<(Entry Entry, string Token, int Count)>(Math.Min(maxCount, _activeMessages.Count));
            List<Entry>? toDeadLetter = null;
            foreach (var entry in _activeMessages)
            {
                var deliveryCount = entry.DeliveryCount + 1;
                if (!IsDeadLetterQueue && deliveryCount > Options.MaxDeliveryCount)
                {
                    (toDeadLetter ??= []).Add(entry);
                    continue;
                }

                deliveries.Add((entry, NewToken(), deliveryCount));
                if (deliveries.Count == maxCount)
                {
                    break;
                }
            }

            if (toDeadLetter is not null && HasDeadLetterForwarding)
            {
                RecordActivity();
                var fallback = new List<ReceivedMessage>(deliveries.Count);
                while (fallback.Count < maxCount && ReceiveNext(mode, clonePayload: false) is { } received)
                {
                    fallback.Add(received);
                }

                return fallback;
            }

            var lockedUntil = AddDuration(_time.GetUtcNow(), Options.LockDuration);
            var dlqReason = "MaxDeliveryCountExceeded";
            var dlqDescription = $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded.";
            long[]? dlqSequences = null;
            if (_store is not null)
            {
                var updates = deliveries.Count > 0 ? new LifecycleUpdate[deliveries.Count] : null;
                if (updates is not null)
                {
                    for (var i = 0; i < deliveries.Count; i++)
                    {
                        var item = deliveries[i];
                        updates[i] = new LifecycleUpdate(
                            item.Entry.SequenceNumber, MessageState.Locked, item.Count, item.Token, lockedUntil);
                    }
                }

                (long SourceSequence, PersistedMessage Message)[]? dlqMoves = null;
                if (toDeadLetter is not null)
                {
                    dlqMoves = new (long, PersistedMessage)[toDeadLetter.Count];
                    for (var i = 0; i < toDeadLetter.Count; i++)
                    {
                        var entry = toDeadLetter[i];
                        dlqMoves[i] = (entry.SequenceNumber,
                            PersistedMessageCodec.ToDeadLetterPersisted(entry, entry.Message, dlqReason, dlqDescription));
                    }
                }

                _store.RunInTransaction(() =>
                {
                    RecordActivity();
                    if (dlqMoves is not null)
                    {
                        dlqSequences = _store.MoveToDeadLetterBatch(_storageKey, dlqMoves, DeadLetterQueue._storageKey);
                    }

                    if (updates is not null)
                    {
                        _store.UpdateLifecycleBatch(_storageKey, updates);
                    }
                });
            }
            else
            {
                RecordActivity();
            }

            if (toDeadLetter is not null)
            {
                var dlq = DeadLetterQueue;
                for (var i = 0; i < toDeadLetter.Count; i++)
                {
                    var entry = toDeadLetter[i];
                    var sequence = dlqSequences is not null ? dlqSequences[i] : ++dlq._sequence;
                    ApplyDeadLetterInMemory(dlq, entry, entry.Message, dlqReason, dlqDescription,
                        sequence, release: null, expired: false);
                }
            }

            if (deliveries.Count == 0)
            {
                return [];
            }

            var receivedBatch = new ReceivedMessage[deliveries.Count];
            for (var i = 0; i < deliveries.Count; i++)
            {
                var item = deliveries[i];
                Transition(item.Entry, MessageState.Locked, item.Count, item.Token, lockedUntil);
                Record(item.Entry, Delivered);
                receivedBatch[i] = ToReceived(item.Entry, MessageState.Locked, item.Token, lockedUntil, clonePayload: false);
            }

            return receivedBatch;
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

    internal SettlementResult RollbackUndeliveredLock(string lockToken)
    {
        lock (_sync)
        {
            ProcessDue();
            if (!TryFindLocked(lockToken, out var entry))
            {
                return SettlementResult.LockLost;
            }

            if (!ExpireReleased(entry, abandoned: false))
            {
                int restoredDeliveryCount = Math.Max(0, entry.DeliveryCount - 1);
                CommitUpdate(entry, MessageState.Active, restoredDeliveryCount, null, null);
            }

            return SettlementResult.Success;
        }
    }

    internal void RollbackUndeliveredLocks(IReadOnlyList<string> lockTokens)
    {
        ArgumentNullException.ThrowIfNull(lockTokens);
        if (lockTokens.Count == 0)
        {
            return;
        }

        if (lockTokens.Count == 1)
        {
            RollbackUndeliveredLock(lockTokens[0]);
            return;
        }

        lock (_sync)
        {
            ProcessDue();
            var now = _time.GetUtcNow();
            HashSet<Entry>? seen = null;
            List<(Entry Entry, int RestoredDeliveryCount)>? toActivate = null;
            List<(Entry Entry, DiagnosticEventKind? Release)>? toDelete = null;
            List<(Entry Entry, string Reason, string Description, DiagnosticEventKind? Release, bool Expired)>? toDeadLetter = null;
            for (var i = 0; i < lockTokens.Count; i++)
            {
                if (!TryFindLocked(lockTokens[i], out var entry) || !(seen ??= []).Add(entry))
                {
                    continue;
                }

                if (entry.ExpiresAt is DateTimeOffset expiresAt && expiresAt <= now)
                {
                    if (!IsDeadLetterQueue && Options.DeadLetterOnExpiration)
                    {
                        (toDeadLetter ??= []).Add((entry, "MessageTimeToLiveExpired", "Message TTL elapsed.", null, true));
                    }
                    else
                    {
                        (toDelete ??= []).Add((entry, null));
                    }

                    continue;
                }

                (toActivate ??= []).Add((entry, Math.Max(0, entry.DeliveryCount - 1)));
            }

            var activateCount = toActivate?.Count ?? 0;
            var deleteCount = toDelete?.Count ?? 0;
            var dlqCount = toDeadLetter?.Count ?? 0;
            if (activateCount == 0 && deleteCount == 0 && dlqCount == 0)
            {
                return;
            }

            var batchDlq = dlqCount > 0 && !HasDeadLetterForwarding;
            long[]? dlqSequences = null;

            if (_store is not null)
            {
                LifecycleUpdate[]? updates = null;
                if (activateCount > 0)
                {
                    updates = new LifecycleUpdate[activateCount];
                    for (var i = 0; i < activateCount; i++)
                    {
                        var (entry, restoredDeliveryCount) = toActivate![i];
                        updates[i] = new LifecycleUpdate(
                            entry.SequenceNumber, MessageState.Active, restoredDeliveryCount, null, null);
                    }
                }

                long[]? deletes = null;
                if (deleteCount > 0)
                {
                    deletes = new long[deleteCount];
                    for (var i = 0; i < deleteCount; i++)
                    {
                        deletes[i] = toDelete![i].Entry.SequenceNumber;
                    }
                }

                (long SourceSequence, PersistedMessage Message)[]? dlqMoves = null;
                if (batchDlq)
                {
                    dlqMoves = new (long, PersistedMessage)[dlqCount];
                    for (var i = 0; i < dlqCount; i++)
                    {
                        var item = toDeadLetter![i];
                        dlqMoves[i] = (item.Entry.SequenceNumber,
                            PersistedMessageCodec.ToDeadLetterPersisted(
                                item.Entry, item.Entry.Message, item.Reason, item.Description));
                    }
                }

                _store.RunInTransaction(() =>
                {
                    if (updates is not null)
                    {
                        _store.UpdateLifecycleBatch(_storageKey, updates);
                    }

                    if (deletes is not null)
                    {
                        _store.DeleteBatch(_storageKey, deletes);
                    }

                    if (dlqMoves is not null)
                    {
                        var activity = ActivityWriter is null
                            ? null
                            : PrepareActivity(_time.GetUtcNow().UtcTicks);
                        dlqSequences = _store.MoveToDeadLetterBatch(
                            _storageKey, dlqMoves, DeadLetterQueue._storageKey, activity);
                    }
                });
            }

            if (toActivate is not null)
            {
                foreach (var (entry, restoredDeliveryCount) in toActivate)
                {
                    Transition(entry, MessageState.Active, restoredDeliveryCount, null, null);
                }
            }

            if (toDelete is not null)
            {
                foreach (var (entry, release) in toDelete)
                {
                    TrackRemove(entry.SequenceNumber);
                    if (release.HasValue)
                    {
                        Record(entry, release.Value);
                    }

                    Record(entry, Expired);
                    PulseSession(entry.Message.SessionId);
                }
            }

            if (toDeadLetter is not null)
            {
                if (batchDlq)
                {
                    RecordVolatileActivity();
                    var dlq = DeadLetterQueue;
                    for (var i = 0; i < dlqCount; i++)
                    {
                        var item = toDeadLetter[i];
                        var sequence = dlqSequences is not null ? dlqSequences[i] : ++dlq._sequence;
                        ApplyDeadLetterInMemory(dlq, item.Entry, item.Entry.Message, item.Reason, item.Description,
                            sequence, item.Release, item.Expired);
                        PulseSession(item.Entry.Message.SessionId);
                    }
                }
                else
                {
                    foreach (var item in toDeadLetter)
                    {
                        TransferToDeadLetter(item.Entry, item.Reason, item.Description, item.Release, item.Expired);
                        PulseSession(item.Entry.Message.SessionId);
                    }
                }
            }
        }
    }

    internal void RestoreUndeliveredDeleted(IReadOnlyList<ReceivedMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        lock (_sync)
        {
            ThrowIfDisposed();
            var entries = new List<Entry>(messages.Count);
            HashSet<long>? seen = null;
            for (var i = 0; i < messages.Count; i++)
            {
                var received = messages[i];
                if (_messages.ContainsKey(received.SequenceNumber) ||
                    (messages.Count > 1 && !(seen ??= []).Add(received.SequenceNumber)))
                {
                    continue;
                }

                entries.Add(new Entry
                {
                    Message = CloneMessage(received.Message, clonePayload: false, cloneUserProperties: false),
                    SequenceNumber = received.SequenceNumber,
                    EnqueuedTime = received.EnqueuedTime,
                    ExpiresAt = received.ExpiresAt,
                    ScheduledFor = null,
                    State = MessageState.Active,
                    DeliveryCount = received.DeliveryCount,
                    LockToken = null,
                    LockedUntil = null,
                });
            }

            if (entries.Count == 0)
            {
                return;
            }

            _store?.RunInTransaction(transaction =>
            {
                using var insertRow = transaction.Connection!.CreateCommand();
                insertRow.Transaction = transaction;
                insertRow.CommandText = """
                    INSERT INTO queue_messages (
                        queue_name, sequence_number, payload, message_id, content_type, correlation_id,
                        subject, partition_key, session_id, time_to_live_ticks, user_properties, enqueued_at, expires_at,
                        scheduled_for, state, delivery_count, lock_token, locked_until,
                        dead_letter_reason, dead_letter_description)
                    VALUES (
                        $queue, $sequence, X'', $message_id, $content_type, $correlation_id,
                        $subject, $partition_key, $session_id, $ttl, $user_properties, $enqueued_at, $expires_at,
                        $scheduled_for, $state, $delivery_count, $lock_token, $locked_until,
                        $dl_reason, $dl_description);
                    """;
                var pQueue = insertRow.Parameters.Add("$queue", SqliteType.Text);
                var pSeq = insertRow.Parameters.Add("$sequence", SqliteType.Integer);
                var pMsgId = insertRow.Parameters.Add("$message_id", SqliteType.Text);
                var pContentType = insertRow.Parameters.Add("$content_type", SqliteType.Text);
                var pCorrId = insertRow.Parameters.Add("$correlation_id", SqliteType.Text);
                var pSubject = insertRow.Parameters.Add("$subject", SqliteType.Text);
                var pPartKey = insertRow.Parameters.Add("$partition_key", SqliteType.Text);
                var pSessId = insertRow.Parameters.Add("$session_id", SqliteType.Text);
                var pTtl = insertRow.Parameters.Add("$ttl", SqliteType.Integer);
                var pUserProps = insertRow.Parameters.Add("$user_properties", SqliteType.Text);
                var pEnqueued = insertRow.Parameters.Add("$enqueued_at", SqliteType.Integer);
                var pExpires = insertRow.Parameters.Add("$expires_at", SqliteType.Integer);
                var pScheduled = insertRow.Parameters.Add("$scheduled_for", SqliteType.Integer);
                var pState = insertRow.Parameters.Add("$state", SqliteType.Integer);
                var pDeliveryCount = insertRow.Parameters.Add("$delivery_count", SqliteType.Integer);
                var pLockToken = insertRow.Parameters.Add("$lock_token", SqliteType.Text);
                var pLockedUntil = insertRow.Parameters.Add("$locked_until", SqliteType.Integer);
                var pDlReason = insertRow.Parameters.Add("$dl_reason", SqliteType.Text);
                var pDlDesc = insertRow.Parameters.Add("$dl_description", SqliteType.Text);
                pQueue.Value = _storageKey;

                using var upsertPayload = transaction.Connection.CreateCommand();
                upsertPayload.Transaction = transaction;
                upsertPayload.CommandText = """
                    INSERT INTO queue_message_payloads (queue_name, sequence_number, payload)
                    VALUES ($queue, $sequence, $payload)
                    ON CONFLICT(queue_name, sequence_number) DO UPDATE SET payload = excluded.payload;
                    """;
                var ppQueue = upsertPayload.Parameters.Add("$queue", SqliteType.Text);
                var ppSeq = upsertPayload.Parameters.Add("$sequence", SqliteType.Integer);
                var ppPayload = upsertPayload.Parameters.Add("$payload", SqliteType.Blob);
                ppQueue.Value = _storageKey;

                for (var i = 0; i < entries.Count; i++)
                {
                    var entry = entries[i];
                    var persisted = PersistedMessageCodec.ToPersisted(entry);
                    pSeq.Value = entry.SequenceNumber;
                    pMsgId.Value = (object?)persisted.MessageId ?? DBNull.Value;
                    pContentType.Value = (object?)persisted.ContentType ?? DBNull.Value;
                    pCorrId.Value = (object?)persisted.CorrelationId ?? DBNull.Value;
                    pSubject.Value = (object?)persisted.Subject ?? DBNull.Value;
                    pPartKey.Value = (object?)persisted.PartitionKey ?? DBNull.Value;
                    pSessId.Value = (object?)persisted.SessionId ?? DBNull.Value;
                    pTtl.Value = persisted.TimeToLiveTicks is long ttl ? ttl : DBNull.Value;
                    pUserProps.Value = (object?)persisted.UserPropertiesJson ?? DBNull.Value;
                    pEnqueued.Value = persisted.EnqueuedAt.UtcTicks;
                    pExpires.Value = persisted.ExpiresAt is DateTimeOffset expiresAt ? expiresAt.UtcTicks : DBNull.Value;
                    pScheduled.Value = persisted.ScheduledFor is DateTimeOffset scheduledFor ? scheduledFor.UtcTicks : DBNull.Value;
                    pState.Value = (int)persisted.State;
                    pDeliveryCount.Value = persisted.DeliveryCount;
                    pLockToken.Value = (object?)persisted.LockToken ?? DBNull.Value;
                    pLockedUntil.Value = persisted.LockedUntil is DateTimeOffset lockedUntil ? lockedUntil.UtcTicks : DBNull.Value;
                    pDlReason.Value = (object?)persisted.DeadLetterReason ?? DBNull.Value;
                    pDlDesc.Value = (object?)persisted.DeadLetterDescription ?? DBNull.Value;
                    insertRow.ExecuteNonQuery();

                    if (persisted.Payload.Length > 0)
                    {
                        ppSeq.Value = entry.SequenceNumber;
                        ppPayload.Value = persisted.Payload;
                        upsertPayload.ExecuteNonQuery();
                    }
                }
            });

            for (var i = 0; i < entries.Count; i++)
            {
                var entry = entries[i];
                _sequence = Math.Max(_sequence, entry.SequenceNumber);
                IndexEntryCore(entry);
                EnqueueDeadlines(entry);
            }

            Pulse();
        }
    }

    internal void ReleaseLocks(IReadOnlyList<string> lockTokens)
    {
        if (lockTokens.Count == 0)
        {
            return;
        }

        if (lockTokens.Count == 1)
        {
            ReleaseLock(lockTokens[0]);
            return;
        }

        lock (_sync)
        {
            ProcessDue();
            var now = _time.GetUtcNow();
            HashSet<Entry>? seen = null;
            List<(Entry Entry, DiagnosticEventKind Kind)>? toActivate = null;
            List<(Entry Entry, DiagnosticEventKind? Release)>? toDelete = null;
            List<(Entry Entry, string Reason, string Description, DiagnosticEventKind? Release, bool Expired)>? toDeadLetter = null;
            foreach (var token in lockTokens)
            {
                if (!TryFindLocked(token, out var entry) || !(seen ??= []).Add(entry))
                {
                    continue;
                }

                ClassifyReleasedLocked(entry, now, abandoned: true, ref toActivate, ref toDelete, ref toDeadLetter);
            }

            CommitBulkTransitions(toActivate, toDelete, toDeadLetter, recordActivity: true);
        }
    }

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

    /// <summary>Extends locks for a batch of tokens in a single store transaction. Returns <c>null</c> if any lock is lost.</summary>
    internal DateTimeOffset[]? RenewLocks(IReadOnlyList<string> lockTokens)
    {
        if (lockTokens.Count == 0)
        {
            lock (_sync)
            {
                ProcessDue();
                RecordActivity();
                return [];
            }
        }

        if (lockTokens.Count == 1)
        {
            return RenewLock(lockTokens[0]) is { } single ? [single] : null;
        }

        lock (_sync)
        {
            ProcessDue();
            var entries = new Entry[lockTokens.Count];
            for (var i = 0; i < lockTokens.Count; i++)
            {
                if (!TryFindLocked(lockTokens[i], out var entry))
                {
                    RecordActivity();
                    return null;
                }

                entries[i] = entry;
            }

            var lockedUntil = AddDuration(_time.GetUtcNow(), Options.LockDuration);
            if (_store is not null)
            {
                var updates = new LifecycleUpdate[entries.Length];
                for (var i = 0; i < entries.Length; i++)
                {
                    var entry = entries[i];
                    updates[i] = new LifecycleUpdate(
                        entry.SequenceNumber, MessageState.Locked, entry.DeliveryCount, entry.LockToken, lockedUntil);
                }

                _store.RunInTransaction(() =>
                {
                    RecordActivity();
                    _store.UpdateLifecycleBatch(_storageKey, updates);
                });
            }
            else
            {
                RecordActivity();
            }

            var expirations = new DateTimeOffset[entries.Length];
            for (var i = 0; i < entries.Length; i++)
            {
                var entry = entries[i];
                Transition(entry, MessageState.Locked, entry.DeliveryCount, entry.LockToken, lockedUntil);
                Record(entry, LockRenewed);
                expirations[i] = lockedUntil;
            }

            return expirations;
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
        if (deliveries.Length > 0)
        {
            Pulse();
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
            Message = CloneMessage(message, clonePayload, cloneUserProperties: clonePayload),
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
            List<(Entry Entry, DiagnosticEventKind Kind)>? toActivate = null;
            List<(Entry Entry, DiagnosticEventKind? Release)>? toDelete = null;
            List<(Entry Entry, string Reason, string Description, DiagnosticEventKind? Release, bool Expired)>? toDeadLetter = null;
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
                        DiagnosticEventKind? release = entry.State == MessageState.Locked ? LockExpired : null;
                        if (!IsDeadLetterQueue && Options.DeadLetterOnExpiration)
                        {
                            (toDeadLetter ??= []).Add((entry, "MessageTimeToLiveExpired", "Message TTL elapsed.",
                                release, true));
                        }
                        else
                        {
                            (toDelete ??= []).Add((entry, release));
                        }
                    }
                    else if (lockExpired && !IsDeadLetterQueue && entry.DeliveryCount >= Options.MaxDeliveryCount)
                    {
                        (toDeadLetter ??= []).Add((entry, "MaxDeliveryCountExceeded",
                            $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded.",
                            LockExpired, false));
                    }
                    else if (lockExpired || !IsTopicScheduleQueue && entry.State == MessageState.Scheduled && entry.ScheduledFor <= now)
                    {
                        (toActivate ??= []).Add((entry, lockExpired ? LockExpired : Activated));
                    }
                }
            }

            CommitBulkTransitions(toActivate, toDelete, toDeadLetter, recordActivity: false);

            if (expiredSessions is not null)
            {
                foreach (var session in expiredSessions)
                {
                    if (_sessions.TryGetValue(session.SessionId, out var current) && ReferenceEquals(current, session))
                    {
                        session.LockOwner = null;
                        session.LockedUntil = null;
                        UpdateUnlockedSessionPosition(session.SessionId);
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

    private bool HasDeadLetterForwarding =>
        DeadLetterForwarder is not null && !string.IsNullOrEmpty(Options.ForwardDeadLetteredMessagesTo);

    private void ClassifyReleasedLocked(
        Entry entry,
        DateTimeOffset now,
        bool abandoned,
        ref List<(Entry Entry, DiagnosticEventKind Kind)>? toActivate,
        ref List<(Entry Entry, DiagnosticEventKind? Release)>? toDelete,
        ref List<(Entry Entry, string Reason, string Description, DiagnosticEventKind? Release, bool Expired)>? toDeadLetter)
    {
        if (entry.ExpiresAt is DateTimeOffset expiresAt && expiresAt <= now)
        {
            DiagnosticEventKind? release = abandoned ? Abandoned : null;
            if (!IsDeadLetterQueue && Options.DeadLetterOnExpiration)
            {
                (toDeadLetter ??= []).Add((entry, "MessageTimeToLiveExpired", "Message TTL elapsed.", release, true));
            }
            else
            {
                (toDelete ??= []).Add((entry, release));
            }

            return;
        }

        if (abandoned && !IsDeadLetterQueue && entry.DeliveryCount >= Options.MaxDeliveryCount)
        {
            (toDeadLetter ??= []).Add((entry, "MaxDeliveryCountExceeded",
                $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded.", Abandoned, false));
            return;
        }

        (toActivate ??= []).Add((entry, Abandoned));
    }

    private void CommitBulkTransitions(
        List<(Entry Entry, DiagnosticEventKind Kind)>? toActivate,
        List<(Entry Entry, DiagnosticEventKind? Release)>? toDelete,
        List<(Entry Entry, string Reason, string Description, DiagnosticEventKind? Release, bool Expired)>? toDeadLetter,
        bool recordActivity)
    {
        var activateCount = toActivate?.Count ?? 0;
        var deleteCount = toDelete?.Count ?? 0;
        var dlqCount = toDeadLetter?.Count ?? 0;
        var batchDlq = dlqCount > 0 && !HasDeadLetterForwarding;
        long[]? dlqSequences = null;

        if (_store is not null)
        {
            if (!recordActivity && activateCount == 1 && deleteCount == 0 && !batchDlq)
            {
                var entry = toActivate![0].Entry;
                _store.UpdateLifecycle(_storageKey, entry.SequenceNumber, MessageState.Active,
                    entry.DeliveryCount, null, null);
            }
            else if (!recordActivity && activateCount == 0 && deleteCount == 1 && !batchDlq)
            {
                _store.Delete(_storageKey, toDelete![0].Entry.SequenceNumber);
            }
            else if (!recordActivity && activateCount == 0 && deleteCount == 0 && batchDlq && dlqCount == 1)
            {
                var item = toDeadLetter![0];
                var dlq = DeadLetterQueue;
                var sequence = _store.MoveToDeadLetter(_storageKey, item.Entry.SequenceNumber, dlq._storageKey,
                    PersistedMessageCodec.ToDeadLetterPersisted(item.Entry, item.Entry.Message, item.Reason, item.Description),
                    ActivityWriter is null ? null : PrepareActivity(_time.GetUtcNow().UtcTicks));
                dlqSequences = [sequence];
            }
            else if (recordActivity || activateCount > 0 || deleteCount > 0 || batchDlq)
            {
                LifecycleUpdate[]? updates = null;
                if (activateCount > 0)
                {
                    updates = new LifecycleUpdate[activateCount];
                    for (var i = 0; i < activateCount; i++)
                    {
                        var entry = toActivate![i].Entry;
                        updates[i] = new LifecycleUpdate(
                            entry.SequenceNumber, MessageState.Active, entry.DeliveryCount, null, null);
                    }
                }

                long[]? deletes = null;
                if (deleteCount > 0)
                {
                    deletes = new long[deleteCount];
                    for (var i = 0; i < deleteCount; i++)
                    {
                        deletes[i] = toDelete![i].Entry.SequenceNumber;
                    }
                }

                (long SourceSequence, PersistedMessage Message)[]? dlqMoves = null;
                if (batchDlq)
                {
                    dlqMoves = new (long, PersistedMessage)[dlqCount];
                    for (var i = 0; i < dlqCount; i++)
                    {
                        var item = toDeadLetter![i];
                        dlqMoves[i] = (item.Entry.SequenceNumber,
                            PersistedMessageCodec.ToDeadLetterPersisted(
                                item.Entry, item.Entry.Message, item.Reason, item.Description));
                    }
                }

                _store.RunInTransaction(() =>
                {
                    if (recordActivity)
                    {
                        RecordActivity();
                    }

                    if (updates is not null)
                    {
                        _store.UpdateLifecycleBatch(_storageKey, updates);
                    }

                    if (deletes is not null)
                    {
                        _store.DeleteBatch(_storageKey, deletes);
                    }

                    if (dlqMoves is not null)
                    {
                        var activity = recordActivity || ActivityWriter is null
                            ? null
                            : PrepareActivity(_time.GetUtcNow().UtcTicks);
                        dlqSequences = _store.MoveToDeadLetterBatch(
                            _storageKey, dlqMoves, DeadLetterQueue._storageKey, activity);
                    }
                });
            }
        }
        else if (recordActivity)
        {
            RecordActivity();
        }

        if (toActivate is not null)
        {
            foreach (var (entry, kind) in toActivate)
            {
                Transition(entry, MessageState.Active, entry.DeliveryCount, null, null);
                Record(entry, kind);
            }
        }

        if (toDelete is not null)
        {
            foreach (var (entry, release) in toDelete)
            {
                TrackRemove(entry.SequenceNumber);
                if (release.HasValue)
                {
                    Record(entry, release.Value);
                }

                Record(entry, Expired);
                PulseSession(entry.Message.SessionId);
            }
        }

        if (toDeadLetter is not null)
        {
            if (batchDlq)
            {
                RecordVolatileActivity();
                var dlq = DeadLetterQueue;
                for (var i = 0; i < dlqCount; i++)
                {
                    var item = toDeadLetter[i];
                    var sequence = dlqSequences is not null ? dlqSequences[i] : ++dlq._sequence;
                    ApplyDeadLetterInMemory(dlq, item.Entry, item.Entry.Message, item.Reason, item.Description,
                        sequence, item.Release, item.Expired);
                    PulseSession(item.Entry.Message.SessionId);
                }
            }
            else
            {
                foreach (var item in toDeadLetter)
                {
                    TransferToDeadLetter(item.Entry, item.Reason, item.Description, item.Release, item.Expired);
                    PulseSession(item.Entry.Message.SessionId);
                }
            }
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
        new(CloneMessage(entry.Message, clonePayload, cloneUserProperties: true), entry.SequenceNumber, entry.DeliveryCount, entry.EnqueuedTime, entry.ExpiresAt, state, lockToken, lockedUntil);

    private static Message CloneMessage(Message message, bool clonePayload = true, bool cloneUserProperties = true) =>
        message.Clone(clonePayload, cloneUserProperties);

    private static string NewToken()
    {
        Span<byte> bytes = stackalloc byte[16];
        RandomNumberGenerator.Fill(bytes);
        return Convert.ToHexString(bytes);
    }
}
