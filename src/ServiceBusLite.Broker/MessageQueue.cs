using System.Diagnostics.CodeAnalysis;
using ServiceBusLite.Broker.Diagnostics;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Broker;

[SuppressMessage("Naming", "CA1711:Identifiers should not have incorrect suffix", Justification = "MessageQueue is the domain concept: a logical Service Bus queue.")]
public sealed partial class MessageQueue : IDisposable
{
    private readonly Lock _sync;
    private readonly string _lockKey;
    private readonly Guid _lockId;
    private readonly TimeProvider _time;
    private readonly MessageQueue? _parent;
    private readonly SqliteQueueStore? _store;
    private readonly bool _ownsStore;
    private readonly bool _loadFromStore;
    private readonly string _storageKey;
    private readonly bool _isTopicScheduleName;
    private long _sequence;
    private MessageQueue? _deadLetterQueue;
    private bool _disposed;
    private readonly DuplicateHistory _duplicateHistory = new();
    private volatile QueueOptions _options;

    public MessageQueue(string name, QueueOptions? options = null, TimeProvider? timeProvider = null)
        : this(name, options, timeProvider, null, null, null)
    {
    }

    /// <summary>Creates a durable queue whose messages are persisted to <paramref name="databasePath"/>.</summary>
    public MessageQueue(string name, string databasePath, QueueOptions? options = null, TimeProvider? timeProvider = null,
        SqliteSynchronousMode sqliteSynchronous = SqliteSynchronousMode.Normal)
        : this(name, options, timeProvider, null, null, null, databasePath ?? throw new ArgumentNullException(nameof(databasePath)),
            sqliteSynchronous: sqliteSynchronous)
    {
    }

    internal MessageQueue(string name, QueueOptions? options, SqliteQueueStore? store, Lock? sync, bool loadFromStore = true,
        TimeProvider? timeProvider = null, string? lockKey = null, Guid? lockId = null)
        : this(name, options, timeProvider, sync, null, store, loadFromStore: loadFromStore, lockKey: lockKey, lockId: lockId)
    {
    }

    private MessageQueue(string name, QueueOptions? options, TimeProvider? timeProvider, Lock? sync, MessageQueue? parent,
        SqliteQueueStore? store, string? databasePath = null, bool loadFromStore = true,
        string? lockKey = null, Guid? lockId = null,
        SqliteSynchronousMode sqliteSynchronous = SqliteSynchronousMode.Normal)
    {
        Name = string.IsNullOrWhiteSpace(name)
            ? throw new ArgumentException("Queue name is required.", nameof(name))
            : name;
        _isTopicScheduleName = Name.EndsWith("/$scheduled", StringComparison.OrdinalIgnoreCase);
        _options = QueueOptions.Validate(options ?? new QueueOptions());
        _time = timeProvider ?? TimeProvider.System;
        _lastActivityTicks = _time.GetUtcNow().UtcTicks;
        _lockKey = lockKey ?? "queue:" + Name;

        _lockId = lockId ?? Guid.NewGuid();
        _sync = sync ?? new Lock();
        _parent = parent;
        _storageKey = name.ToUpperInvariant();
        _ownsStore = databasePath is not null;
        _loadFromStore = loadFromStore;
        _store = _ownsStore ? new SqliteQueueStore(databasePath!, sqliteSynchronous) : store;
        try
        {
            if (_store is not null && _loadFromStore)
            {
                foreach (var loaded in _store.Load(_storageKey))
                {
                    TrackRestoredMessage(PersistedMessageCodec.FromPersisted(loaded));
                }

                _sequence = _store.GetLastSequence(_storageKey);
                foreach (var loaded in _store.LoadSessions(_storageKey))
                {
                    _sessions[loaded.SessionId] = new SessionEntry
                    {
                        SessionId = loaded.SessionId,
                        State = loaded.State,
                        StateUpdatedAt = loaded.StateUpdatedAt
                    };
                }
            }
        }
        catch
        {
            if (_ownsStore)
            {
                _store?.Dispose();
            }

            throw;
        }
    }

    public string Name { get; }
    internal Guid InstanceId { get; } = Guid.NewGuid();
    internal TimeProvider Clock => _time;
    internal DuplicateHistory DuplicateHistory => _duplicateHistory;
    internal string? TopicName { get; init; }
    private bool IsTopicScheduleQueue => TopicName is not null || _isTopicScheduleName;

    public QueueOptions Options => _options;

    /// <summary>Broker routing for messages sent to an entity with <see cref="QueueOptions.ForwardTo"/>.</summary>
    internal ForwardingRouter? Forwarder { get; set; }

    /// <summary>Broker routing for messages dead-lettered by an entity with <see cref="QueueOptions.ForwardDeadLetteredMessagesTo"/>.</summary>
    internal DeadLetterForwardingRouter? DeadLetterForwarder { get; set; }

    // Check permissions and perform the operation under the same lock as live settings
    // updates. Dead-letter receivers follow the parent without copying stale options.
    internal Lock SyncRoot => _sync;
    internal string LockKey => _lockKey;
    internal Guid LockId => _lockId;
    internal MessageQueue RootQueue => _parent ?? this;

    internal bool RequiresForwardingClosure
    {
        get
        {
            var family = RootQueue;
            var options = family.Options;
            if (!string.IsNullOrEmpty(options.ForwardTo) ||
                !string.IsNullOrEmpty(options.ForwardDeadLetteredMessagesTo))
            {
                return true;
            }

            if (ReferenceEquals(family, this))
            {
                return false;
            }

            options = Options;
            return !string.IsNullOrEmpty(options.ForwardTo) ||
                   !string.IsNullOrEmpty(options.ForwardDeadLetteredMessagesTo);
        }
    }

    public bool RequiresSession => (_parent ?? this).Options.RequiresSession;
    internal bool CanReceive => (_parent ?? this).Options.Status is
        Configuration.MessagingStatus.Active or Configuration.MessagingStatus.SendDisabled;
    internal bool CanSend => !IsDeadLetterQueue && Options.Status is
        Configuration.MessagingStatus.Active or Configuration.MessagingStatus.ReceiveDisabled;

    public void UpdateOptions(QueueOptions options)
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            _options = QueueOptions.Validate(options);
            Pulse();
        }
    }

    public bool IsDeadLetterQueue { get; private init; }

    /// <summary>The dead-letter queue for this queue. Never expires or dead-letters again.</summary>
    public MessageQueue DeadLetterQueue
    {
        get
        {
            lock (_sync)
            {
                if (IsDeadLetterQueue)
                {
                    throw new InvalidOperationException("A dead-letter queue cannot have another dead-letter queue.");
                }

                ThrowIfDisposed();
                return _deadLetterQueue ??= new MessageQueue($"{Name}/$deadletterqueue",
                    new QueueOptions { MaxDeliveryCount = int.MaxValue, DeadLetterOnExpiration = false },
                     _time, _sync, this, _store, loadFromStore: _loadFromStore,
                     lockKey: _lockKey, lockId: _lockId)
                { IsDeadLetterQueue = true, History = History, FlowTracker = FlowTracker };
            }
        }
    }

    /// <summary>Number of currently active messages (scheduled, locked and deferred excluded).</summary>
    public int Count
    {
        get
        {
            lock (_sync)
            {
                ProcessDue();
                return _stateCounts[(int)MessageState.Active];
            }
        }
    }

    /// <summary>Adds a message, assigning a sequence number, and returns it.</summary>
    public long Enqueue(Message message) => EnqueueSingle(message, null, clonePayload: true);

    /// <summary>Adds a message hidden until <paramref name="scheduledFor"/>, and returns its sequence number.</summary>
    public long Schedule(Message message, DateTimeOffset scheduledFor) => EnqueueSingle(message, scheduledFor, clonePayload: true);

    internal long EnqueueOwned(Message message) => EnqueueSingle(message, null, clonePayload: false);

    internal long ScheduleOwned(Message message, DateTimeOffset scheduledFor) => EnqueueSingle(message, scheduledFor, clonePayload: false);

    private long EnqueueSingle(Message message, DateTimeOffset? scheduledFor, bool clonePayload)
    {
        ArgumentNullException.ThrowIfNull(message);
        lock (_sync)
        {
            ThrowIfDisposed();
            var now = _time.GetUtcNow();
            StartFlow(this, message);
            var enqueuedAt = scheduledFor is { } due ? EffectiveSchedule(due, now) ?? now : now;
            var entry = NewEntry(message, enqueuedAt, scheduledFor, clonePayload);
            if (scheduledFor.HasValue)
            {
                entry.State = MessageState.Scheduled;
            }
            if (!TryAllocateSequence(entry, message, now, out var sequence))
            {
                History?.Record(DuplicateSuppressed, CreateDiagnosticMessage(message), TopicName ?? Name);
                return 0;
            }

            entry.SequenceNumber = sequence;
            TrackAdd(entry);
            if (ActivityWriter is null)
            {
                AdvanceActivity(now.UtcTicks);
            }
            Record(entry, scheduledFor.HasValue ? Scheduled : Published, body: message.DiagnosticBody);
            return entry.SequenceNumber;
        }
    }

    /// <summary>
    /// Ignores a scheduled enqueue time at or before <paramref name="now"/>. Send paths use this so a
    /// past (or <see cref="DateTimeOffset.MinValue"/>) annotation is routed and forwarded as an
    /// immediate send rather than a scheduled one.
    /// </summary>
    internal static DateTimeOffset? EffectiveSchedule(DateTimeOffset? scheduledFor, DateTimeOffset now) =>
        scheduledFor is { } schedule && schedule > now ? schedule : null;

    internal static long[] EnqueueBatch(IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> batch) =>
        EnqueueBatch(batch, null, null);

    /// <summary>
    /// Resolve forwarding chains for an already-routed batch using immutable queue options
    /// and topology snapshots. The returned list contains only terminal destinations or
    /// topic markers; callers lock every returned queue before applying the batch.
    /// </summary>
    internal static List<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> ExpandForwarding(
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> batch)
    {
        var expanded = new List<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)>(batch.Count);
        foreach (var item in batch)
        {
            if (item.Message.PublishTopic is null && item.Message.CopyRule is null)
            {
                StartFlow(item.Queue, item.Message);
            }
        }

        foreach (var item in batch)
        {
            if (item.Message.PublishTopic is not null)
            {
                expanded.Add(item);
                continue;
            }

            var message = item.Queue.AppendDuplicateCheck(item.Message);
            if (string.IsNullOrEmpty(item.Queue.Options.ForwardTo))
            {
                expanded.Add((item.Queue, message, item.ScheduledFor));
                continue;
            }

            if (item.Queue.Forwarder is not { } forwarder)
            {
                throw new InvalidOperationException($"Queue '{item.Queue.Name}' has forwarding enabled but no local router is available.");
            }

            var path = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "queue:" + item.Queue.Name };
            var forwarded = forwarder(item.Queue, message, item.ScheduledFor, path);
            foreach (var target in forwarded)
            {
                if (target.Queue._store != item.Queue._store)
                {
                    throw new InvalidOperationException("A forwarded batch must share one store.");
                }

                expanded.Add(target);
            }
        }
        return expanded;
    }

    private static (QueueLockScope Scope, List<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> Expanded)
        LockAndExpand(IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> batch,
            IEnumerable<MessageQueue>? extra = null)
    {
        while (true)
        {
            var preview = ExpandForwarding(batch);
            var queues = new List<MessageQueue>(batch.Count + preview.Count + 8);
            foreach (var item in batch)
            {
                queues.Add(item.Queue);
            }
            foreach (var item in preview)
            {
                queues.Add(item.Queue);
                for (var hop = item.Message.ForwardedThrough; hop is not null; hop = hop.Previous)
                {
                    queues.Add(hop.Queue);
                }
            }
            if (extra is not null)
            {
                queues.AddRange(extra);
            }

            var scope = AcquireLocks(queues);
            try
            {
                // A route may have changed after the preview. Verification can
                // reject the message as well as discover a new destination.
                var expanded = ExpandForwarding(batch);
                if (expanded.All(item => scope.Contains(item.Queue) && ContainsPath(scope, item.Message)))
                {
                    return (scope, expanded);
                }
            }
            catch
            {
                scope.Dispose();
                throw;
            }

            scope.Dispose();
        }

        static bool ContainsPath(QueueLockScope scope, Message message)
        {
            for (var hop = message.ForwardedThrough; hop is not null; hop = hop.Previous)
            {
                if (!scope.Contains(hop.Queue))
                {
                    return false;
                }
            }
            return true;
        }
    }

    private static long[] EnqueueBatch(IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> batch,
        MessageQueue? source, Entry? consumed)
    {
        if (batch.Count == 0 && source is null)
        {
            return [];
        }

        // Common single-queue send: no source/consumed hand-off, no topic markers,
        // no forwarding on the queue family, and no forwarding on the target queue.
        // Keep duplicate checks and custom forwarding delegates on the normal path.
        if (source is null && consumed is null && batch.Count > 0 &&
            batch[0].Message.PublishTopic is null && batch[0].Message.ForwardedThrough is null &&
            !batch[0].Queue.RequiresForwardingClosure)
        {
            var fastQueue = batch[0].Queue;
            var sameQueue = true;
            for (var index = 1; index < batch.Count; index++)
            {
                if (!ReferenceEquals(batch[index].Queue, fastQueue) ||
                    batch[index].Message.PublishTopic is not null || batch[index].Message.ForwardedThrough is not null)
                {
                    sameQueue = false;
                    break;
                }
            }

            if (sameQueue)
            {
                fastQueue._sync.Enter();
                try
                {
                    if (!fastQueue.RequiresForwardingClosure)
                    {
                        // ExpandForwarding still appends duplicate checks; with forwarding
                        // disabled it cannot invoke Forwarder/DeadLetterForwarder delegates.
                        var fastExpanded = ExpandForwarding(batch);
                        return EnqueueBatchLocked(batch, fastExpanded, null, null);
                    }
                }
                finally
                {
                    fastQueue._sync.Exit();
                }
            }
        }

        var (scope, expanded) = LockAndExpand(batch, source is null ? null : [source]);
        using (scope)
        {

            if (expanded.Count == 0 && consumed is null)
            {
                return [];
            }

            return EnqueueBatchLocked(batch, expanded, source, consumed);
        }
    }

    private static long[] EnqueueBatchLocked(
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> batch,
        List<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> expanded,
        MessageQueue? source, Entry? consumed)
    {
        var first = source ?? batch[0].Queue;
        var entries = new Entry?[expanded.Count];
        var probes = new List<(DuplicateDetectionContext Context, DuplicateProbe Probe)>();
        var probeByCheck = new Dictionary<DuplicateCheck, int>(ReferenceEqualityComparer.Instance);
        var itemProbes = new int?[expanded.Count];
        var count = 0;
        // Redrive and queue activation are internal moves; topic scheduled activation
        // still checks duplicate-enabled entities reached through forwarding.
        var checkDuplicates = consumed is null || source?.TopicName is not null;
        for (var index = 0; index < expanded.Count; index++)
        {
            var (queue, message, scheduledFor) = expanded[index];
            if (queue._store != first._store)
            {
                throw new InvalidOperationException("A durable batch must share one store.");
            }

            queue.ThrowIfDisposed();
            if (message.PublishTopic is null)
            {
                var now = queue._time.GetUtcNow();
                var entry = queue.NewEntry(message, EffectiveSchedule(scheduledFor, now) ?? now,
                    scheduledFor, clonePayload: false);
                entry.State = scheduledFor.HasValue ? MessageState.Scheduled : MessageState.Active;
                entries[index] = entry;
                count++;
            }

            if (!checkDuplicates || message.MessageId is not { } messageId || message.DuplicateChecks.Count == 0)
            {
                continue;
            }

            int? previous = null;
            foreach (var check in message.DuplicateChecks)
            {
                if (!probeByCheck.TryGetValue(check, out var probeIndex))
                {
                    var context = check.Context;
                    var probeNow = queue._time.GetUtcNow();
                    probeIndex = probes.Count;
                    probeByCheck.Add(check, probeIndex);
                    probes.Add((context, new DuplicateProbe(context.Key, messageId, probeNow,
                        AddDuration(probeNow, context.Window), previous)));
                }
                previous = probeIndex;
            }
            itemProbes[index] = previous;
        }

        List<StoreBatchInsert>? persisted = null;
        int?[]? insertRows = null;
        if (first._store is not null)
        {
            persisted = [with(count)];
            insertRows = new int?[expanded.Count];
            for (var index = 0; index < expanded.Count; index++)
            {

                if (entries[index] is not { } entry)
                {
                    continue;
                }

                insertRows[index] = persisted.Count;
                persisted.Add(new StoreBatchInsert(expanded[index].Queue._storageKey, PersistedMessageCodec.ToPersisted(entry), itemProbes[index]));
            }
        }

        var activity = first.PrepareBatchActivity(expanded, source, batch);
        StoreBatchResult? write = null;
        if (first._store is not null && (persisted!.Count > 0 || probes.Count > 0 || consumed is not null || activity is not null))
        {
            write = first._store.InsertBatch(
                [.. probes.Select(item => item.Probe)],
                persisted!,
                consumed is null ? null : (first._storageKey, consumed.SequenceNumber), activity: activity);
        }

        var accepted = new bool[probes.Count];
        if (probes.Count > 0)
        {
            if (write is not null)
            {
                accepted = write.Accepted;
            }
            else
            {
                for (var index = 0; index < probes.Count; index++)
                {
                    var (context, probe) = probes[index];
                    accepted[index] = probe.DependsOn is { } dependency && !accepted[dependency]
                        ? false
                        : context.History.TryAccept(context.Key, probe.MessageId, probe.Now, probe.ExpiresAt);
                }
            }
        }

        var dropped = new bool[expanded.Count];
        for (var index = 0; index < expanded.Count; index++)
        {
            if (itemProbes[index] is { } probe && !accepted[probe])
            {
                dropped[index] = true;
                continue;
            }
            if (entries[index] is not { } entry)
            {
                continue;
            }

            var queue = expanded[index].Queue;
            var sequence = first._store is null
                ? ++queue._sequence
                : write!.Sequences[insertRows![index]!.Value];
            entry.SequenceNumber = sequence;
            queue.TrackAdd(entry);
            queue._sequence = Math.Max(queue._sequence, sequence);
        }

        RecordVolatilePath(expanded);
        source?.RecordVolatileActivity();
        for (var index = 0; index < batch.Count; index++)
        {
            batch[index].Queue.RecordVolatileActivity();
        }

        if (consumed is not null)
        {
            first.TrackRemove(consumed.SequenceNumber);
        }

        var sequences = new long[count];
        var row = 0;
        for (var index = 0; index < expanded.Count; index++)
        {
            if (entries[index] is not null)
            {
                sequences[row++] = dropped[index] ? 0 : entries[index]!.SequenceNumber;
            }
        }

        if (first.History is { } history)
        {
            DiagnosticMessage? publication = null;
            DiagnosticMessage? redriveParent = null;
            string? redriveSource = null;
            HashSet<Guid>? recorded = null;
            if (consumed is { State: MessageState.Scheduled })
            {
                first.Record(consumed, Activated);
                publication = consumed.Identity;
                if (batch.Count == 0 && first.TopicName is not null)
                {
                    first.Record(consumed, Unmatched);
                }
                if (publication is not null)
                {
                    (recorded ??= []).Add(publication.InstanceId);
                }
            }
            else if (consumed is not null)
            {
                first.Record(consumed, Redriven);
                redriveParent = consumed.Identity;
                redriveSource = first.Name;
                if (redriveParent is not null)
                {
                    (recorded ??= []).Add(redriveParent.InstanceId);
                }
            }

            var routingOptions = new RoutedDiagnosticOptions(
                history,
                redriveParent,
                redriveSource,
                MoveKind: null,
                RecordQueueBody: true,
                RecordUnmatched: true);
            var recordedSuppressions = new HashSet<int>();
            for (var index = 0; index < expanded.Count; index++)
            {
                if (dropped[index])
                {
                    int probe = itemProbes[index]!.Value;
                    while (probes[probe].Probe.DependsOn is { } dependency && !accepted[dependency])
                    {
                        probe = dependency;
                    }
                    if (recordedSuppressions.Add(probe))
                    {
                        var droppedMessage = expanded[index].Message;
                        var identity = droppedMessage.DiagnosticIdentity ??
                            CreateDiagnosticIdentity(droppedMessage.DiagnosticParent, droppedMessage);
                        history.Record(DuplicateSuppressed, identity, probes[probe].Context.Key);
                    }
                    continue;
                }

                var (queue, message, due) = expanded[index];
                RecordRoutedTarget(routingOptions, queue, message, due, entries[index], ref publication, ref recorded);
            }
        }
        return sequences;
    }

    internal void PublishDue(Func<Message, List<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)>> route)
    {
        List<Entry> due;
        lock (_sync)
        {
            ThrowIfDisposed();
            if (_messages.Count == 0)
            {
                RefreshScheduledSnapshotLocked();
                return;
            }

            var now = _time.GetUtcNow();
            if (!_scheduledDeadlines.TryPeek(out _, out var nextDue) || nextDue > now)
            {
                return;
            }

            List<(Entry Entry, DateTimeOffset ScheduledFor)>? pending = null;
            while (_scheduledDeadlines.TryPeek(out var sequence, out var scheduledFor) && scheduledFor <= now)
            {
                _scheduledDeadlines.Dequeue();
                if (_messages.TryGetValue(sequence, out var entry) && entry.ScheduledFor == scheduledFor)
                {
                    (pending ??= []).Add((entry, scheduledFor));
                }
            }
            if (pending is null)
            {
                RefreshScheduledSnapshotLocked();
                return;
            }

            due = [.. pending.OrderBy(item => item.ScheduledFor)
                .ThenBy(item => item.Entry.SequenceNumber)
                .Select(item => item.Entry)];
        }

        try
        {
            foreach (var entry in due)
            {
                if (History is not null)
                {
                    entry.Identity ??= CreateDiagnosticMessage(entry.Message);
                }

                var pendingMessage = entry.Identity is { } identity
                    ? entry.Message.WithDiagnosticIdentity(identity)
                    : entry.Message;
                var batch = route(pendingMessage);
                var (scope, expanded) = LockAndExpand(batch, [this]);
                using (scope)
                {
                    lock (_sync)
                    {
                        ThrowIfDisposed();
                        var currentNow = _time.GetUtcNow();
                        if (!IsLiveEntry(entry) || entry.State != MessageState.Scheduled ||
                            entry.ScheduledFor is not { } scheduledFor || scheduledFor > currentNow)
                        {
                            continue;
                        }

                        EnqueueBatchLocked(batch, expanded, this, entry);
                    }
                }
            }
        }
        catch
        {
            lock (_sync)
            {
                RebuildDeadlines();
            }
            throw;
        }

        lock (_sync)
        {
            RefreshScheduledSnapshotLocked();
        }
    }

    private void TransferToDeadLetter(Entry entry, string reason, string? description,
        DiagnosticEventKind? release = null, bool expired = false, Message? updatedMessage = null)
    {
        Message message = updatedMessage ?? entry.Message;
        if (DeadLetterForwarder is { } forwarder && !string.IsNullOrEmpty(Options.ForwardDeadLetteredMessagesTo))
        {
            if (History is not null)
            {
                entry.Identity ??= CreateDiagnosticMessage(entry.Message);
            }

            var forwardInput = entry.Identity is { } identity
                ? message.WithDiagnosticIdentity(identity)
                : message;
            var path = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "queue:" + Name };
            var targets = forwarder(this, forwardInput, reason, description, path);
            if (targets.Count > 0 &&
                TransferToForwardedDeadLetter(entry, targets, reason, description, release, expired))
            {
                return;
            }
        }

        var dlq = DeadLetterQueue;

        // Persist the move (remove + re-sequence insert) atomically before touching the live entry.
        var sequence = _store is null
            ? ++dlq._sequence
            : _store.MoveToDeadLetter(_storageKey, entry.SequenceNumber, dlq._storageKey,
                PersistedMessageCodec.ToDeadLetterPersisted(entry, message, reason, description),
                ActivityWriter is null ? null : PrepareActivity(_time.GetUtcNow().UtcTicks));
        RecordVolatileActivity();

        var sourceSequence = entry.SequenceNumber;
        TrackRemove(sourceSequence);
        entry.Message = message;
        entry.Message.DeadLetterReason = reason;
        entry.Message.DeadLetterDescription = description;
        entry.State = MessageState.Active;
        entry.LockToken = null;
        entry.LockedUntil = null;
        entry.PriorAttempts += entry.DeliveryCount;
        entry.DeliveryCount = 0;
        entry.ExpiresAt = null; // DLQ messages never expire
        entry.SequenceNumber = sequence;
        dlq.TrackAdd(entry);
        if (_store is not null)
        {
            dlq._sequence = Math.Max(dlq._sequence, sequence);
        }

        if (release.HasValue)
        {
            Record(entry, release.Value, sequence: sourceSequence);
        }

        if (expired)
        {
            Record(entry, Expired, sequence: sourceSequence);
        }

        dlq.Record(entry, DeadLettered, reason: reason, detail: description);
    }

    private bool TransferToForwardedDeadLetter(Entry sourceEntry,
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> targets,
        string reason, string? description, DiagnosticEventKind? release, bool expired) =>
        MoveEntryToTargets(sourceEntry, targets, reason, description, release, expired, deadLetter: true);

    /// <summary>
    /// Moves messages already stored in this entity to its configured ForwardTo target.
    /// Returns the number moved. Stops at the first unavailable target so later messages
    /// cannot overtake earlier ones; remaining messages stay in the source.
    /// </summary>
    internal int DrainForwarding()
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            if (IsDeadLetterQueue || string.IsNullOrEmpty(Options.ForwardTo) || Forwarder is null)
            {
                return 0;
            }

            var moved = 0;
            foreach (var entry in _orderedMessages.ToArray())
            {
                if (!_messages.ContainsKey(entry.SequenceNumber))
                {
                    continue;
                }

                if (FlowTracker is not null && entry.Message.FlowId is null)
                {
                    Guid flowId = MessageFlowTracker.NewFlowId();
                    entry.Message.FlowId = flowId;
                    entry.Message.BranchId ??= flowId;
                    entry.Message.FlowStarted = true;
                }

                IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> targets;
                try
                {
                    if (History is not null)
                    {
                        entry.Identity ??= CreateDiagnosticMessage(entry.Message);
                    }

                    var forwardInput = entry.Identity is { } identity
                        ? entry.Message.WithDiagnosticIdentity(identity)
                        : entry.Message;
                    var path = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "queue:" + Name };
                    targets = Forwarder(this, forwardInput,
                        entry.State == MessageState.Scheduled ? entry.ScheduledFor : null, path);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    break;
                }
                if (targets.Count == 0 || !MoveEntryToTargets(entry, targets, null, null, null, false, deadLetter: false))
                {
                    break;
                }

                moved++;
            }
            return moved;
        }
    }

    private bool MoveEntryToTargets(Entry sourceEntry,
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> targets,
        string? reason, string? description, DiagnosticEventKind? release, bool expired, bool deadLetter)
    {
        var now = _time.GetUtcNow();
        var probes = new List<(DuplicateDetectionContext Context, DuplicateProbe Probe)>();
        var probeByCheck = new Dictionary<DuplicateCheck, int>(ReferenceEqualityComparer.Instance);
        var targetEntries = new List<(MessageQueue Queue, Entry Entry, int? Probe)>(targets.Count);
        var persisted = _store is null ? null : new List<StoreBatchInsert>(targets.Count);
        var targetEntryByIndex = new Entry?[targets.Count];
        var targetProbeByIndex = new int?[targets.Count];
        for (var targetIdx = 0; targetIdx < targets.Count; targetIdx++)
        {
            var (queue, message, scheduledFor) = targets[targetIdx];
            if (message.PublishTopic is not null)
            {
                continue;
            }

            if (queue.IsDeadLetterQueue || queue._store != _store)
            {
                return false;
            }

            queue.ThrowIfDisposed();
            var entry = queue.NewEntry(message, EffectiveSchedule(scheduledFor, now) ?? now,
                scheduledFor, clonePayload: false);
            entry.State = scheduledFor.HasValue ? MessageState.Scheduled : MessageState.Active;
            if (deadLetter)
            {
                entry.Message.DeadLetterReason = reason;
                entry.Message.DeadLetterDescription = description;
            }

            int? lastProbe = null;
            if (message.MessageId is { } messageId && message.DuplicateChecks.Count > 0)
            {
                int? previous = null;
                foreach (var check in message.DuplicateChecks)
                {
                    if (!probeByCheck.TryGetValue(check, out var probeIndex))
                    {
                        var context = check.Context;
                        var probeNow = queue._time.GetUtcNow();
                        probeIndex = probes.Count;
                        probeByCheck.Add(check, probeIndex);
                        probes.Add((context, new DuplicateProbe(context.Key, messageId, probeNow,
                            AddDuration(probeNow, context.Window), previous)));
                    }
                    previous = probeIndex;
                }
                lastProbe = previous;
            }

            targetEntryByIndex[targetIdx] = entry;
            targetProbeByIndex[targetIdx] = lastProbe;
            targetEntries.Add((queue, entry, lastProbe));
            persisted?.Add(new StoreBatchInsert(queue._storageKey, PersistedMessageCodec.ToPersisted(entry), lastProbe));
        }
        if (targetEntries.Count == 0)
        {
            return false;
        }

        var sourceSequence = sourceEntry.SequenceNumber;
        bool[] accepted;
        long[] sequences;
        if (_store is null)
        {
            accepted = new bool[probes.Count];
            for (var index = 0; index < probes.Count; index++)
            {
                var (context, probe) = probes[index];
                accepted[index] = probe.DependsOn is { } dependency && !accepted[dependency]
                    ? false
                    : context.History.TryAccept(context.Key, probe.MessageId, probe.Now, probe.ExpiresAt);
            }
            if (!targetEntries.Any(item => item.Probe is not { } probe || accepted[probe]))
            {
                return false;
            }

            sequences = new long[targetEntries.Count];
        }
        else
        {
            var write = _store.InsertBatch(
                [.. probes.Select(item => item.Probe)],
                persisted!,
                (_storageKey, sourceSequence),
                keepConsumedWhenNoMessages: true,
                activity: PrepareBatchActivity(targets, this));
            if (!write.ConsumedRemoved)
            {
                return false;
            }

            accepted = write.Accepted;
            sequences = write.Sequences;
        }

        RecordVolatileActivity();
        RecordVolatilePath(targets);
        TrackRemove(sourceSequence);
        Guid? flowId = null;
        Guid? sourceBranchId = null;
        if (FlowTracker is { } tracker)
        {
            flowId = sourceEntry.Message.FlowId ??= MessageFlowTracker.NewFlowId();
            sourceBranchId = sourceEntry.Message.BranchId ??= flowId.Value;
            sourceEntry.Message.FlowStarted = true;
            if (deadLetter)
            {
                tracker.Record(new MessageFlowRecord(
                    flowId.Value,
                    MessageFlowStepKind.DeadLettered,
                    sourceEntry.Message.MessageId,
                    sourceEntry.Message.CorrelationId,
                    null,
                    Name,
                    TopicName,
                    null,
                    null,
                    null,
                    sourceSequence,
                    reason,
                    description,
                    BranchId: sourceBranchId,
                    Subject: sourceEntry.Message.Subject));
            }
        }

        if (History is not null)
        {
            sourceEntry.Identity ??= CreateDiagnosticMessage(sourceEntry.Message);
        }

        if (deadLetter)
        {
            Record(sourceEntry, DeadLettered, sequence: sourceSequence, reason: reason, detail: description,
                recordFlow: false);
            if (release.HasValue)
            {
                Record(sourceEntry, release.Value, sequence: sourceSequence);
            }

            if (expired)
            {
                Record(sourceEntry, Expired, sequence: sourceSequence);
            }
        }
        else
        {
            Record(sourceEntry, Removed, sequence: sourceSequence);
        }

        var acceptedTargetIndices = new HashSet<int>();
        for (var index = 0; index < targetEntries.Count; index++)
        {
            var (queue, entry, probe) = targetEntries[index];
            if (probe is { } probeIndex && !accepted[probeIndex])
            {
                continue;
            }

            if (_store is null)
            {
                sequences[index] = ++queue._sequence;
            }

            entry.SequenceNumber = sequences[index];
            if (flowId is { } movedFlowId)
            {
                entry.Message.FlowId = movedFlowId;
                entry.Message.BranchId ??= sourceBranchId ?? movedFlowId;
                entry.Message.FlowStarted = true;
            }

            queue.TrackAdd(entry);
            queue._sequence = Math.Max(queue._sequence, entry.SequenceNumber);
            if (deadLetter && flowId is { } forwardedFlowId && (queue.FlowTracker ?? FlowTracker) is { } targetTracker)
            {
                Guid targetBranchId = entry.Message.BranchId ?? sourceBranchId ?? forwardedFlowId;
                Guid? parentBranchId = targetBranchId == sourceBranchId ? null : sourceBranchId;
                targetTracker.Record(new MessageFlowRecord(
                    forwardedFlowId,
                    MessageFlowStepKind.DeadLetterForwarded,
                    entry.Message.MessageId,
                    entry.Message.CorrelationId,
                    Name,
                    queue.Name,
                    queue.TopicName,
                    null,
                    null,
                    null,
                    entry.SequenceNumber,
                    reason,
                    description,
                    BranchId: targetBranchId,
                    ParentBranchId: parentBranchId,
                    Subject: entry.Message.Subject));
            }

            acceptedTargetIndices.Add(index);
        }

        var history = History;
        if (history is not null)
        {
            HashSet<Guid>? recorded = [];
            if (sourceEntry.Identity is { } srcId)
            {
                recorded.Add(srcId.InstanceId);
            }

            DiagnosticMessage? publication = sourceEntry.Identity;
            var routingOptions = new RoutedDiagnosticOptions(
                history,
                RedriveParent: null,
                SourceEntityPath: Name,
                MoveKind: deadLetter ? DeadLetterForwarded : Forwarded,
                RecordQueueBody: false,
                RecordUnmatched: false);
            var entryCursor = 0;
            for (var targetIdx = 0; targetIdx < targets.Count; targetIdx++)
            {
                var (queue, message, due) = targets[targetIdx];
                Entry? entry = null;
                if (message.PublishTopic is null)
                {
                    var currentEntryIndex = entryCursor++;
                    if (!acceptedTargetIndices.Contains(currentEntryIndex))
                    {
                        continue;
                    }

                    entry = targetEntryByIndex[targetIdx]!;
                }

                RecordRoutedTarget(routingOptions, queue, message, due, entry, ref publication, ref recorded);
            }
        }
        else if (FlowTracker is not null)
        {
            foreach (var acceptedIndex in acceptedTargetIndices)
            {
                var (queue, entry, _) = targetEntries[acceptedIndex];
                queue.Record(entry, entry.State == MessageState.Scheduled ? Scheduled : Published);
            }
        }

        return true;
    }

    private bool TryAllocateSequence(Entry entry, Message message, DateTimeOffset now, out long sequence)
    {
        sequence = 0;
        var context = DuplicateContext();
        var messageId = message.MessageId;
        var tracking = context is not null && messageId is not null;
        if (_store is null)
        {
            if (tracking &&
                !context!.History.TryAccept(context.Key, messageId!, now, AddDuration(now, context.Window)))
            {
                return false;
            }

            sequence = ++_sequence;
            return true;
        }

        var probe = tracking
            ? new DuplicateProbe(context!.Key, messageId!, now, AddDuration(now, context.Window))
            : null;
        sequence = _store.Insert(_storageKey, PersistedMessageCodec.ToPersisted(entry), probe, PrepareActivity(now.UtcTicks));
        if (sequence == 0)
        {
            return false;
        }

        _sequence = Math.Max(_sequence, sequence);
        return true;
    }

    private DuplicateDetectionContext? DuplicateContext() =>
        Options.RequiresDuplicateDetection && !IsDeadLetterQueue
            ? new DuplicateDetectionContext(_duplicateHistory, _storageKey,
                Options.DuplicateDetectionHistoryTimeWindow)
            : null;

    internal Message AppendDuplicateCheck(Message message)
    {
        if (message.PublishTopic is not null || DuplicateContext() is not { } context)
        {
            return message;
        }

        return message.WithDuplicateCheck(new DuplicateCheck(context));
    }

    /// <summary>Removes all messages, including the dead-letter queue, from memory and durable storage.</summary>
    public void Purge()
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            _store?.DeleteAll(_storageKey, _storageKey + "/$DEADLETTERQUEUE");
            RecordRemovals();
            ClearContents();
            _sessions.Clear();
            _sequence = 0;
            Array.Clear(_stateCounts);
            _duplicateHistory.Clear();
            if (_deadLetterQueue is not null)
            {
                _deadLetterQueue.ClearContents();
                _deadLetterQueue._sessions.Clear();
                _deadLetterQueue._sequence = 0;
                Array.Clear(_deadLetterQueue._stateCounts);
                _deadLetterQueue._duplicateHistory.Clear();
            }

            Pulse();
        }
    }

    public void Dispose()
    {
        lock (_sync)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            ActivityWriter = null;
            Pulse();
            if (_ownsStore)
            {
                _store?.Dispose();
            }
        }
    }

    internal bool DeleteEntity(Func<bool> commitDeletion)
    {
        lock (_sync)
        {
            if (!commitDeletion())
            {
                return false;
            }

            RecordRemovals();
            _duplicateHistory.Clear();
            _deadLetterQueue?._duplicateHistory.Clear();
            Dispose();
            return true;
        }
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed || _parent?._disposed == true, this);
}
