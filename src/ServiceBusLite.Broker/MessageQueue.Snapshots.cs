namespace ServiceBusLite.Broker;

/// <summary>Deep, process-local copy of one queue's messaging state. Transient locks are released on restore.</summary>
internal sealed record MessageQueueSnapshot(
    long LastSequence,
    DateTimeOffset LastActivityUtc,
    IReadOnlyList<LoadedMessage> Messages,
    IReadOnlyList<PersistedSession> Sessions,
    DuplicateHistory.Snapshot DuplicateHistory);

public sealed partial class MessageQueue
{
    internal string StorageKey => _storageKey;

    /// <summary>Captures messages, sequence counters, session state and duplicate history without lock handles.</summary>
    internal MessageQueueSnapshot CaptureSnapshot()
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            ProcessDue();
            var messages = new List<LoadedMessage>(_orderedMessages.Count);
            foreach (var entry in _orderedMessages)
            {
                messages.Add(new LoadedMessage(entry.SequenceNumber, PersistedMessageCodec.ToPersisted(entry)));
            }

            var sessions = new List<PersistedSession>(_sessions.Count);
            foreach (var session in _sessions.Values)
            {
                sessions.Add(new PersistedSession(
                    session.SessionId,
                    session.State is null ? null : [.. session.State],
                    session.StateUpdatedAt));
            }

            return new MessageQueueSnapshot(_sequence, LastActivityUtc, messages, sessions, _duplicateHistory.Capture());
        }
    }

    /// <summary>
    /// Replaces this queue's contents with a captured snapshot. Locked messages and session locks
    /// are released because pre-snapshot tokens and link ownership never survive a restore.
    /// </summary>
    internal void RestoreSnapshot(MessageQueueSnapshot snapshot, bool includeDuplicateHistory = true)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        lock (_sync)
        {
            ThrowIfDisposed();
            ClearContents();
            Array.Clear(_stateCounts);
            _sessions.Clear();
            if (includeDuplicateHistory)
            {
                _duplicateHistory.Restore(snapshot.DuplicateHistory);
            }
            else
            {
                _duplicateHistory.Clear();
            }

            foreach (var loaded in snapshot.Messages)
            {
                var copy = loaded.Message with { Payload = [.. loaded.Message.Payload] };
                var entry = PersistedMessageCodec.FromPersisted(new LoadedMessage(loaded.SequenceNumber, copy));
                if (entry.State == MessageState.Locked)
                {
                    entry.State = MessageState.Active;
                    entry.LockToken = null;
                    entry.LockedUntil = null;
                }

                TrackAdd(entry);
            }

            foreach (var session in snapshot.Sessions)
            {
                _sessions[session.SessionId] = new SessionEntry
                {
                    SessionId = session.SessionId,
                    State = session.State is { } state ? [.. state] : null,
                    StateUpdatedAt = session.StateUpdatedAt
                };
            }

            _sequence = snapshot.LastSequence;
            SeedLastActivity(snapshot.LastActivityUtc);
            ResetActivityFlushed();
            RefreshScheduledSnapshotLocked();
            Pulse();
        }
    }
}
