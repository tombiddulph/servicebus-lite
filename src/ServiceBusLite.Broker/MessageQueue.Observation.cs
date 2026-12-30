namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    private readonly HashSet<TaskCompletionSource> _waiters = [];
    private readonly Dictionary<string, HashSet<TaskCompletionSource>> _sessionWaiters = [with(StringComparer.Ordinal)];
    private int _sessionWaiterCount;
    private static readonly TimeSpan MaxWait = TimeSpan.FromDays(20);
    private long _changeVersion;
    private long _globalChangeVersion;

    /// <summary>Optional notification used by the host to re-arm scheduled topic delivery.</summary>
    internal Action? ScheduleChanged { get; set; }

    internal long ChangeVersion
    {
        get
        {
            lock (_sync)
            {
                return _changeVersion;
            }
        }
    }

    internal long GetSessionChangeVersion(string sessionId)
    {
        lock (_sync)
        {
            return GetSessionChangeVersionLocked(sessionId);
        }
    }

    private long GetSessionChangeVersionLocked(string sessionId) =>
        _sessions.TryGetValue(sessionId, out var session)
            ? Math.Max(_globalChangeVersion, session.ChangeVersion)
            : unchecked(-_globalChangeVersion - 1);

    internal int WaiterCount
    {
        get
        {
            lock (_sync)
            {
                return _waiters.Count + _sessionWaiterCount;
            }
        }
    }

    /// <summary>Reads up to <paramref name="maxMessages"/> active messages without locking them.</summary>
    public IReadOnlyList<ReceivedMessage> Peek(int maxMessages = 100, long fromSequenceNumber = 0, string? sessionId = null) =>
        PeekCore(maxMessages, fromSequenceNumber, sessionId, activeOnly: true, clonePayload: true);

    internal IReadOnlyList<ReceivedMessage> PeekForDelivery(int maxMessages = 100, long fromSequenceNumber = 0,
        string? sessionId = null) =>
        PeekCore(maxMessages, fromSequenceNumber, sessionId, activeOnly: false, clonePayload: false);

    private List<ReceivedMessage> PeekCore(int maxMessages, long fromSequenceNumber, string? sessionId,
        bool activeOnly, bool clonePayload)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxMessages);
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            IEnumerable<Entry> candidates;
            if (activeOnly)
            {
                if (sessionId is not null && !string.IsNullOrWhiteSpace(sessionId))
                {
                    if (!_activeBySession.TryGetValue(sessionId, out var sessionEntries))
                    {
                        return [];
                    }

                    candidates = sessionEntries.GetViewBetween(SequenceBound(fromSequenceNumber), SequenceBound(long.MaxValue));
                }
                else
                {
                    candidates = _activeMessages.GetViewBetween(SequenceBound(fromSequenceNumber), SequenceBound(long.MaxValue));
                }
            }
            else if (!string.IsNullOrWhiteSpace(sessionId))
            {
                if (!_messagesBySession.TryGetValue(sessionId, out var sessionEntries))
                {
                    return [];
                }

                candidates = sessionEntries.GetViewBetween(SequenceBound(fromSequenceNumber), SequenceBound(long.MaxValue));
            }
            else
            {
                candidates = _orderedMessages.GetViewBetween(SequenceBound(fromSequenceNumber), SequenceBound(long.MaxValue));
            }

            var result = new List<ReceivedMessage>(maxMessages);
            foreach (var entry in candidates)
            {
                if (sessionId is not null && entry.Message.SessionId != sessionId)
                {
                    continue;
                }

                result.Add(ToReceived(entry, activeOnly ? MessageState.Active : entry.State, null, null, clonePayload));
                if (result.Count == maxMessages)
                {
                    break;
                }
            }
            return result;
        }
    }

    /// <summary>
    /// Inspect this queue (or call on DeadLetterQueue for the DLQ). Start at the inclusive
    /// sequence, or set exact to return only that sequence. Zero maxMessages requests counts only.
    /// Pages hold up to 100 rows and 1 MiB of envelope bytes and UTF-16 text. An oversized first
    /// row still returns its lifecycle data so paging can advance. Decode envelopes after the call.
    /// </summary>
    /// <remarks>
    /// Counts are maintained on transitions. Exact reads use the sequence index and pages seek
    /// directly to the continuation in the ordered index. Deadlines use a min-heap, including for a DLQ's parent.
    /// </remarks>
    public QueueSnapshot Inspect(MessageState? state = null, long fromSequenceNumber = 0,
        int maxMessages = 100, int maxBytes = 1024 * 1024, bool exact = false, bool includePayload = true) =>
        InspectCore(state, fromSequenceNumber, maxMessages, maxBytes, exact, includePayload);

    internal QueueSnapshot InspectCore(MessageState? state, long fromSequenceNumber, int maxMessages,
        int maxBytes = 1024 * 1024, bool exact = false, bool includePayload = true,
        Func<Message, IReadOnlyDictionary<string, string?>>? project = null)
    {
        if (state.HasValue && !Enum.IsDefined(state.Value))
        {
            throw new ArgumentOutOfRangeException(nameof(state));
        }

        ArgumentOutOfRangeException.ThrowIfNegative(fromSequenceNumber);
        if (maxMessages is < 0 or > 100)
        {
            throw new ArgumentOutOfRangeException(nameof(maxMessages));
        }

        if (maxBytes is <= 0 or > 1024 * 1024)
        {
            throw new ArgumentOutOfRangeException(nameof(maxBytes));
        }

        lock (_sync)
        {
            // TopicEndpoint.PublishDue owns activation of pending topic publications.
            if (IsTopicScheduleQueue)
            {
                ThrowIfDisposed();
            }
            else
            {
                ProcessDue();
            }

            var counts = Counts();
            if (maxMessages == 0 || (state.HasValue && _stateCounts[(int)state.Value] == 0))
            {
                return new QueueSnapshot(IsDeadLetterQueue, counts, [], null);
            }

            var messages = new List<MessageSnapshot>(maxMessages);
            long? next = null;
            if (exact)
            {
                if (_messages.TryGetValue(fromSequenceNumber, out var entry) && (!state.HasValue || entry.State == state))
                {
                    Add(entry);
                }
            }
            else
            {
                SortedSet<Entry> source = state switch
                {
                    MessageState.Active => _activeMessages,
                    MessageState.Locked => _lockedMessages,
                    MessageState.Deferred => _deferredMessages,
                    MessageState.Scheduled => _scheduledMessages,
                    _ => _orderedMessages,
                };
                foreach (var entry in source.GetViewBetween(SequenceBound(fromSequenceNumber), SequenceBound(long.MaxValue)))
                {
                    Add(entry);
                    if (next.HasValue)
                    {
                        break;
                    }
                }
            }
            return new QueueSnapshot(IsDeadLetterQueue, counts, messages, next);

            void Add(Entry entry)
            {
                var message = entry.Message;
                long textBytes = sizeof(char) * ((long)(message.MessageId?.Length ?? 0) + (message.Subject?.Length ?? 0)
                    + (message.DeadLetterReason?.Length ?? 0) + (message.DeadLetterDescription?.Length ?? 0)
                    + (message.ContentType?.Length ?? 0) + (message.CorrelationId?.Length ?? 0));
                var size = textBytes + (includePayload ? message.PayloadMemory.Length : 0);
                if (messages.Count == maxMessages || (messages.Count > 0 && size > maxBytes))
                {
                    next = entry.SequenceNumber;
                    return;
                }

                var values = project?.Invoke(message);
                if (values is not null)
                {
                    var propertyBytes = sizeof(char) * values.Sum(pair => pair.Key.Length + (pair.Value?.Length ?? 0));
                    if (size + propertyBytes > maxBytes)
                    {
                        if (messages.Count > 0)
                        {
                            next = entry.SequenceNumber;
                            return;
                        }
                        values = null;
                    }
                    else
                    {
                        size += propertyBytes;
                    }
                }

                var text = textBytes <= maxBytes ? message : null;
                messages.Add(new MessageSnapshot(entry.SequenceNumber, entry.State, entry.DeliveryCount,
                    entry.EnqueuedTime, entry.ExpiresAt, entry.LockedUntil,
                    entry.State == MessageState.Scheduled ? entry.ScheduledFor : null,
                    message.PayloadMemory.Length, includePayload && size <= maxBytes ? message.PayloadMemory.ToArray() : null,
                    text?.MessageId, text?.Subject, text?.DeadLetterReason, text?.DeadLetterDescription,
                    text?.ContentType, text?.CorrelationId)
                {
                    PublicationId = entry.Identity?.RootInstanceId,
                    DiagnosticInstanceId = entry.Identity?.InstanceId,
                    PropertyValues = values
                });
                maxBytes -= (int)Math.Min(size, maxBytes);
            }
        }
    }

    internal enum SearchScanDecision
    {
        Continue,
        Stop,
    }

    internal delegate SearchScanDecision SearchScanVisitor(
        long sequenceNumber,
        MessageState state,
        int deliveryCount,
        DateTimeOffset enqueuedTime,
        DateTimeOffset? expiresAt,
        DateTimeOffset? lockedUntil,
        DateTimeOffset? scheduledFor,
        Message message);

    internal void ScanForSearch(long fromSequenceNumber, bool exact, SearchScanVisitor visitor)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(fromSequenceNumber);
        lock (_sync)
        {
            if (IsTopicScheduleQueue)
            {
                ThrowIfDisposed();
            }
            else
            {
                ProcessDue();
            }

            if (exact)
            {
                if (_messages.TryGetValue(fromSequenceNumber, out var entry))
                {
                    visitor(entry.SequenceNumber, entry.State, entry.DeliveryCount, entry.EnqueuedTime,
                        entry.ExpiresAt, entry.LockedUntil,
                        entry.State == MessageState.Scheduled ? entry.ScheduledFor : null, entry.Message);
                }

                return;
            }

            foreach (var entry in _orderedMessages.GetViewBetween(SequenceBound(fromSequenceNumber), SequenceBound(long.MaxValue)))
            {
                if (visitor(entry.SequenceNumber, entry.State, entry.DeliveryCount, entry.EnqueuedTime,
                        entry.ExpiresAt, entry.LockedUntil,
                        entry.State == MessageState.Scheduled ? entry.ScheduledFor : null, entry.Message) == SearchScanDecision.Stop)
                {
                    break;
                }
            }
        }
    }

    /// <summary>Signals waiting receivers and re-arms scheduled topic delivery when due state changes.</summary>
    private void Pulse(bool broadcastToSessions = true)
    {
        _changeVersion++;
        if (broadcastToSessions)
        {
            _globalChangeVersion = _changeVersion;
            if (_sessionWaiters.Count > 0)
            {
                foreach (var waiters in _sessionWaiters.Values)
                {
                    foreach (var waiter in waiters)
                    {
                        waiter.TrySetResult();
                    }
                }

                _sessionWaiters.Clear();
                _sessionWaiterCount = 0;
            }
        }

        if (_waiters.Count > 0)
        {
            foreach (var waiter in _waiters)
            {
                waiter.TrySetResult();
            }

            _waiters.Clear();
        }

        ScheduleChanged?.Invoke();
    }

    private void PulseSession(string? sessionId)
    {
        if (string.IsNullOrWhiteSpace(sessionId))
        {
            Pulse(broadcastToSessions: false);
            return;
        }

        _changeVersion++;
        if (_sessions.TryGetValue(sessionId, out var session))
        {
            session.ChangeVersion = _changeVersion;
        }

        if (_sessionWaiters.Remove(sessionId, out var sessionWaiters))
        {
            _sessionWaiterCount -= sessionWaiters.Count;
            foreach (var waiter in sessionWaiters)
            {
                waiter.TrySetResult();
            }
        }

        if (_waiters.Count > 0)
        {
            foreach (var waiter in _waiters)
            {
                waiter.TrySetResult();
            }

            _waiters.Clear();
        }

        ScheduleChanged?.Invoke();
    }

    private DateTimeOffset GetNextSessionDueLocked(string sessionId)
    {
        var nextDue = DateTimeOffset.MaxValue;
        if (_scheduledDeadlines.TryPeek(out _, out var scheduled) && scheduled < nextDue)
        {
            nextDue = scheduled;
        }
        if (_sessions.TryGetValue(sessionId, out var session) &&
            session.LockOwner is not null &&
            session.LockedUntil is { } lockedUntil &&
            lockedUntil < nextDue)
        {
            nextDue = lockedUntil;
        }
        return nextDue;
    }

    internal Task WaitForSessionChangeAsync(string sessionId, CancellationToken cancellationToken = default) =>
        WaitForSessionChangeAsync(sessionId, observedVersion: null, timeout: null, cancellationToken);

    internal async Task WaitForSessionChangeAsync(string sessionId, long? observedVersion, TimeSpan? timeout = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        TaskCompletionSource waiter;
        DateTimeOffset nextDue;
        lock (_sync)
        {
            if (observedVersion is { } expected && GetSessionChangeVersionLocked(sessionId) != expected)
            {
                return;
            }

            ThrowIfDisposed();
            if (timeout is { } requested && requested <= TimeSpan.Zero)
            {
                return;
            }

            nextDue = GetNextSessionDueLocked(sessionId);
            waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            if (!_sessionWaiters.TryGetValue(sessionId, out var waiters))
            {
                waiters = [];
                _sessionWaiters.Add(sessionId, waiters);
            }
            waiters.Add(waiter);
            _sessionWaiterCount++;
        }

        try
        {
            await AwaitWaiterAsync(waiter, nextDue, timeout, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            lock (_sync)
            {
                if (_sessionWaiters.TryGetValue(sessionId, out var waiters) && waiters.Remove(waiter))
                {
                    _sessionWaiterCount--;
                    if (waiters.Count == 0)
                    {
                        _sessionWaiters.Remove(sessionId);
                    }
                }
            }
        }
    }

    private void NotifyDeadLetterWaiters() => _deadLetterQueue?.NotifyWaiters();

    /// <summary>
    /// Waits until the queue changes from <paramref name="observedVersion"/>, the next due deadline arrives,
    /// <paramref name="timeout"/> elapses, or <paramref name="cancellationToken"/> cancels the wait.
    /// </summary>
    internal async Task WaitForChangeAsync(long observedVersion, TimeSpan? timeout = null,
        CancellationToken cancellationToken = default)
    {
        TaskCompletionSource waiter;
        DateTimeOffset nextDue;
        lock (_sync)
        {
            if (_changeVersion != observedVersion)
            {
                return;
            }

            ThrowIfDisposed();
            if (timeout is { } requested && requested <= TimeSpan.Zero)
            {
                return;
            }

            nextDue = GetNextDueLocked();
            waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiters.Add(waiter);
        }

        try
        {
            await AwaitWaiterAsync(waiter, nextDue, timeout, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            lock (_sync)
            {
                _waiters.Remove(waiter);
            }
        }
    }

    private async Task AwaitWaiterAsync(TaskCompletionSource waiter, DateTimeOffset nextDue, TimeSpan? timeout,
        CancellationToken cancellationToken)
    {
        var budget = timeout is { } limit && limit < MaxWait ? limit : MaxWait;
        var remaining = nextDue == DateTimeOffset.MaxValue && timeout is null
            ? Timeout.InfiniteTimeSpan : budget;
        var started = nextDue == DateTimeOffset.MaxValue ? 0 : _time.GetTimestamp();
        while (true)
        {
            var delay = remaining;
            if (nextDue != DateTimeOffset.MaxValue)
            {
                var untilDue = nextDue - _time.GetUtcNow();
                if (untilDue <= TimeSpan.Zero)
                {
                    return;
                }

                var dueDelay = untilDue + TimeSpan.FromMilliseconds(1);
                if (dueDelay < remaining)
                {
                    delay = dueDelay;
                }
            }

            try
            {
                await waiter.Task.WaitAsync(delay, _time, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (TimeoutException)
            {
                if (delay == remaining)
                {
                    return;
                }

                // A relative timer can fire before the UTC deadline. Recheck it
                // with the same waiter so a concurrent queue change isn't lost.
                remaining = budget - _time.GetElapsedTime(started);
                if (remaining <= TimeSpan.Zero)
                {
                    return;
                }
            }
        }
    }

    /// <summary>Wakes all current waiters after an externally visible state change.</summary>
    internal void NotifyWaiters()
    {
        lock (_sync)
        {
            Pulse();
        }
    }
}
