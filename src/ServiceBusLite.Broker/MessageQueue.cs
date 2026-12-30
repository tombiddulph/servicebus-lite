using System.Diagnostics.CodeAnalysis;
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
    private volatile RoutingVersion _routingVersion = new();
    private ForwardingRouter? _forwarder;
    private DeadLetterForwardingRouter? _deadLetterForwarder;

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

    public RoutingVersion RoutingVersion => _routingVersion;

    internal bool UsesVersionedForwarding { get; private set; }

    /// <summary>Broker routing for messages sent to an entity with <see cref="QueueOptions.ForwardTo"/>.</summary>
    internal ForwardingRouter? Forwarder
    {
        get => _forwarder;
        set
        {
            _forwarder = value;
            UsesVersionedForwarding = false;
            _routingVersion.Bump();
        }
    }

    internal void SetVersionedForwarder(ForwardingRouter? forwarder, RoutingVersion? routingVersion = null)
    {
        _forwarder = forwarder;
        UsesVersionedForwarding = forwarder is not null;
        if (routingVersion is not null)
        {
            var previous = _routingVersion;
            _routingVersion = routingVersion;
            if (!ReferenceEquals(previous, routingVersion))
            {
                previous.Bump();
            }
        }

        _routingVersion.Bump();
    }

    /// <summary>Broker routing for messages dead-lettered by an entity with <see cref="QueueOptions.ForwardDeadLetteredMessagesTo"/>.</summary>
    internal DeadLetterForwardingRouter? DeadLetterForwarder
    {
        get => _deadLetterForwarder;
        set
        {
            _deadLetterForwarder = value;
            _routingVersion.Bump();
        }
    }

    // Check permissions and perform the operation under the same lock as live settings
    // updates. Dead-letter receivers follow the parent without copying stale options.
    internal Lock SyncRoot => _sync;
    internal SqliteQueueStore? Store => _store;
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
            _routingVersion.Bump();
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
                Options.DuplicateDetectionHistoryTimeWindow, History)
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
            _routingVersion.Bump();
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
