using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker.Diagnostics;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Broker;

internal readonly record struct QueueActivity(MessageQueue Queue, long Ticks)
{
    internal void Write(SqliteTransaction transaction)
    {
        // A delayed link callback can outlive deletion and recreation under the same
        // name. Read this generation's writer inside the transaction; disposal clears it.
        Queue.ActivityWriter?.Invoke(transaction, Ticks);
    }

    internal void Publish() => Queue.AdvanceActivity(Ticks);
}

/// <summary>How a receive transfers ownership of a message.</summary>
public enum ReceiveMode
{
    /// <summary>Remove the message before returning it; no settlement.</summary>
    ReceiveAndDelete,

    /// <summary>Lock the message and return an exclusive token to settle it with.</summary>
    PeekLock,
}

/// <summary>Lifecycle state a message is in, as observed by a receiver.</summary>
public enum MessageState
{
    Active,
    Locked,
    Deferred,
    Scheduled,
}

/// <summary>Outcome of a lock settlement operation.</summary>
public enum SettlementResult
{
    Success,
    LockLost,
    InvalidState,
}

/// <summary>
/// A message on its way into a queue. The payload is the opaque encoded AMQP body;
/// system and application properties travel alongside it for routing and filters.
/// </summary>
public sealed class Message
{
    private ReadOnlyMemory<byte> _payloadMemory;

    // Ingress only. A null cache means the canonical payload must be checked.
    // Payload rewrites and storage clones deliberately do not inherit this hint.
    internal sealed record SendSchedule(DateTimeOffset? Time);
    internal SendSchedule? ParsedSchedule { get; init; }

    public Message()
    {
    }

    private Message(Message source, bool clonePayload)
    {
        _payloadMemory = clonePayload ? source.PayloadMemory.ToArray() : source.PayloadMemory;

        MessageId = source.MessageId;
        ContentType = source.ContentType;
        CorrelationId = source.CorrelationId;
        Subject = source.Subject;
        PartitionKey = source.PartitionKey;
        SessionId = source.SessionId;
        TimeToLive = source.TimeToLive;
        UserProperties = source.UserProperties.ToDictionary(
            property => property.Key,
            property => property.Value is byte[] bytes ? bytes.ToArray() : property.Value);
        DeadLetterReason = source.DeadLetterReason;
        DeadLetterDescription = source.DeadLetterDescription;
        FlowId = source.FlowId;
        FlowStarted = source.FlowStarted;
        BranchId = source.BranchId;
    }

    public byte[] Payload
    {
        get => _payloadMemory.IsEmpty ? [] : _payloadMemory.ToArray();
        init
        {
            ArgumentNullException.ThrowIfNull(value);
            _payloadMemory = value;
        }
    }

    internal ReadOnlyMemory<byte> PayloadMemory
    {
        get => _payloadMemory;
        init => _payloadMemory = value;
    }

    internal Message Clone(bool clonePayload) => new(this, clonePayload);

    internal Message WithPayload(ReadOnlyMemory<byte> payload, Dictionary<string, object?> userProperties)
    {
        ArgumentNullException.ThrowIfNull(userProperties);
        return new Message
        {
            PayloadMemory = payload,
            MessageId = MessageId,
            ContentType = ContentType,
            CorrelationId = CorrelationId,
            Subject = Subject,
            PartitionKey = PartitionKey,
            SessionId = SessionId,
            TimeToLive = TimeToLive,
            UserProperties = userProperties,
            PublishTopic = PublishTopic,
            CopyRule = CopyRule,
            TopicCopy = TopicCopy,
            DiagnosticBody = DiagnosticBody,
            DiagnosticIdentity = DiagnosticIdentity,
            DiagnosticParent = DiagnosticParent,
            ForwardedThrough = ForwardedThrough,
            ForwardHops = ForwardHops,
            DuplicateChecks = DuplicateChecks,
            DeadLetterReason = DeadLetterReason,
            DeadLetterDescription = DeadLetterDescription,
            FlowId = FlowId,
            FlowStarted = FlowStarted,
            BranchId = BranchId,
        };
    }

    public string? MessageId { get; init; }
    public string? ContentType { get; init; }
    public string? CorrelationId { get; init; }
    public string? Subject { get; init; }
    public string? PartitionKey { get; init; }
    public string? SessionId { get; init; }

    /// <summary>Message-level TTL. <c>null</c> falls back to the queue default.</summary>
    public TimeSpan? TimeToLive { get; init; }

    public Dictionary<string, object?> UserProperties { get; init; } = [];

    // Transient inputs, never cloned into a queue entry or persisted.
    internal string? PublishTopic { get; init; }
    internal bool DiagnosticUnmatched { get; set; }
    internal string? CopyRule { get; init; }
    internal bool TopicCopy { get; init; }
    internal byte[]? DiagnosticBody { get; init; }
    internal DiagnosticMessage? DiagnosticIdentity { get; init; }
    internal DiagnosticMessage? DiagnosticParent { get; init; }
    // Keep the actual generations through pre-expanded management and transactional sends.
    // Like duplicate checks, this path belongs to the batch, never to a stored entry.
    internal sealed record ForwardingSource(MessageQueue Queue, ForwardingSource? Previous);
    internal ForwardingSource? ForwardedThrough { get; set; }

    internal Message WithForwardingSource(MessageQueue source)
    {
        var copy = (Message)MemberwiseClone();
        copy.ForwardedThrough = new ForwardingSource(source, ForwardedThrough);
        return copy;
    }

    internal IReadOnlyList<DiagnosticForwardHop> ForwardHops { get; init; } = [];
    internal IReadOnlyList<DuplicateCheck> DuplicateChecks { get; init; } = [];

    internal Message WithDiagnosticIdentity(DiagnosticMessage identity) => new()
    {
        PayloadMemory = PayloadMemory,
        MessageId = MessageId,
        ContentType = ContentType,
        CorrelationId = CorrelationId,
        Subject = Subject,
        PartitionKey = PartitionKey,
        SessionId = SessionId,
        TimeToLive = TimeToLive,
        UserProperties = UserProperties,
        PublishTopic = PublishTopic,
        CopyRule = CopyRule,
        TopicCopy = TopicCopy,
        DiagnosticBody = DiagnosticBody,
        DiagnosticIdentity = identity,
        DiagnosticParent = DiagnosticParent,
        ForwardedThrough = ForwardedThrough,
        ForwardHops = ForwardHops,
        DuplicateChecks = DuplicateChecks,
        DeadLetterReason = DeadLetterReason,
        DeadLetterDescription = DeadLetterDescription,
        FlowId = FlowId,
        FlowStarted = FlowStarted,
        BranchId = BranchId
    };

    internal Message WithForwardHop(DiagnosticForwardHop hop, DiagnosticMessage? diagnosticParent)
    {
        var hops = new DiagnosticForwardHop[ForwardHops.Count + 1];
        for (var index = 0; index < ForwardHops.Count; index++)
        {
            hops[index] = ForwardHops[index];
        }

        hops[^1] = hop;
        return new Message
        {
            PayloadMemory = PayloadMemory,
            MessageId = MessageId,
            ContentType = ContentType,
            CorrelationId = CorrelationId,
            Subject = Subject,
            PartitionKey = PartitionKey,
            SessionId = SessionId,
            TimeToLive = TimeToLive,
            UserProperties = UserProperties,
            PublishTopic = null,
            CopyRule = null,
            TopicCopy = false,
            DiagnosticBody = DiagnosticBody,
            DiagnosticIdentity = null,
            DiagnosticParent = diagnosticParent,
            ForwardedThrough = ForwardedThrough,
            ForwardHops = hops,
            DuplicateChecks = DuplicateChecks,
            DeadLetterReason = DeadLetterReason,
            DeadLetterDescription = DeadLetterDescription,
            FlowId = FlowId,
            FlowStarted = FlowStarted,
            BranchId = BranchId
        };
    }

    internal Message WithDuplicateCheck(DuplicateCheck check)
    {
        if (DuplicateChecks.Any(existing => existing.Context.Key == check.Context.Key))
        {
            return this;
        }

        var checks = new DuplicateCheck[DuplicateChecks.Count + 1];
        for (var index = 0; index < DuplicateChecks.Count; index++)
        {
            checks[index] = DuplicateChecks[index];
        }

        checks[^1] = check;
        return new Message
        {
            PayloadMemory = PayloadMemory,
            MessageId = MessageId,
            ContentType = ContentType,
            CorrelationId = CorrelationId,
            Subject = Subject,
            PartitionKey = PartitionKey,
            SessionId = SessionId,
            TimeToLive = TimeToLive,
            UserProperties = UserProperties,
            PublishTopic = PublishTopic,
            CopyRule = CopyRule,
            TopicCopy = TopicCopy,
            DiagnosticBody = DiagnosticBody,
            DiagnosticIdentity = DiagnosticIdentity,
            DiagnosticParent = DiagnosticParent,
            ForwardedThrough = ForwardedThrough,
            ForwardHops = ForwardHops,
            DuplicateChecks = checks,
            DeadLetterReason = DeadLetterReason,
            DeadLetterDescription = DeadLetterDescription,
            FlowId = FlowId,
            FlowStarted = FlowStarted,
            BranchId = BranchId
        };
    }

    // Set by the dead-letter path so the DLQ can surface the reason.
    internal string? DeadLetterReason { get; set; }
    internal string? DeadLetterDescription { get; set; }

    // In-memory correlation state for optional message flow tracing.
    internal Guid? FlowId { get; set; }
    internal bool FlowStarted { get; set; }
    internal Guid? BranchId { get; set; }
}

/// <summary>Snapshot of a message handed to a receiver, including lock metadata.</summary>
public sealed class ReceivedMessage
{
    internal ReceivedMessage(Message message, long sequenceNumber, int deliveryCount, DateTimeOffset enqueuedTime,
        DateTimeOffset? expiresAt, MessageState state, string? lockToken, DateTimeOffset? lockedUntil)
    {
        Message = message;
        SequenceNumber = sequenceNumber;
        DeliveryCount = deliveryCount;
        EnqueuedTime = enqueuedTime;
        ExpiresAt = expiresAt;
        State = state;
        LockToken = lockToken;
        LockedUntil = lockedUntil;
    }

    internal Message Message { get; }

    public byte[] Payload => Message.Payload;
    internal ReadOnlyMemory<byte> PayloadMemory => Message.PayloadMemory;
    public string? MessageId => Message.MessageId;
    public string? ContentType => Message.ContentType;
    public string? CorrelationId => Message.CorrelationId;
    public string? Subject => Message.Subject;
    public string? PartitionKey => Message.PartitionKey;
    public string? SessionId => Message.SessionId;
    public IReadOnlyDictionary<string, object?> UserProperties => Message.UserProperties;
    public string? DeadLetterReason => Message.DeadLetterReason;
    public string? DeadLetterDescription => Message.DeadLetterDescription;

    public long SequenceNumber { get; }
    public int DeliveryCount { get; }
    public DateTimeOffset EnqueuedTime { get; }
    public DateTimeOffset? ExpiresAt { get; }
    public MessageState State { get; }

    /// <summary>Exclusive settlement token. <c>null</c> for receive-and-delete and peek.</summary>
    public string? LockToken { get; }

    /// <summary>UTC deadline after which the lock is lost. <c>null</c> when not locked.</summary>
    public DateTimeOffset? LockedUntil { get; }
}

/// <summary>Knobs for a queue's delivery behaviour.</summary>
public sealed class QueueOptions
{
    public Configuration.MessagingStatus Status { get; init; } = Configuration.MessagingStatus.Active;

    /// <summary>Queue TTL ceiling and fallback for messages without their own TTL; <c>null</c> means no expiry.</summary>
    public TimeSpan? DefaultTimeToLive { get; init; }

    /// <summary>Deliveries before an abandoned/expired lock dead-letters the message.</summary>
    public int MaxDeliveryCount { get; init; } = 10;

    /// <summary>How long a peek-lock receive holds a message before the lock expires.</summary>
    public TimeSpan LockDuration { get; init; } = TimeSpan.FromMinutes(1);

    /// <summary>Move TTL-expired messages to the dead-letter queue instead of dropping them.</summary>
    public bool DeadLetterOnExpiration { get; init; }

    /// <summary>Drop sends whose MessageId was accepted within the duplicate detection window.</summary>
    public bool RequiresDuplicateDetection { get; init; }

    /// <summary>How long accepted MessageIds are remembered when duplicate detection is enabled.</summary>
    public TimeSpan DuplicateDetectionHistoryTimeWindow { get; init; } = TimeSpan.FromMinutes(10);

    /// <summary>Local queue or topic that receives messages sent to this entity.</summary>
    public string? ForwardTo { get; init; }

    /// <summary>Local queue or topic that receives messages dead-lettered by this entity.</summary>
    public string? ForwardDeadLetteredMessagesTo { get; init; }

    /// <summary>Messages carry a session identifier and are received in ordered, exclusive session leases.</summary>
    public bool RequiresSession { get; init; }

    /// <summary>Idle duration after which an entity with no activity or attached links is deleted; <see cref="TimeSpan.MaxValue"/> disables auto-deletion.</summary>
    public TimeSpan AutoDeleteOnIdle { get; init; } = TimeSpan.MaxValue;

    /// <summary>Partitioning compatibility metadata. Partitioning is accepted but not simulated.</summary>
    public bool EnablePartitioning { get; init; }
}

internal readonly record struct DiagnosticForwardHop(
    string SourceEntityPath,
    string TargetEntityPath,
    string? CopyRule = null,
    bool IsDeadLetter = false,
    DiagnosticMessage? StepIdentity = null);

internal delegate IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> ForwardingRouter(
    MessageQueue source, Message message, DateTimeOffset? scheduledFor, HashSet<string> path);

internal delegate IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> DeadLetterForwardingRouter(
    MessageQueue source, Message message, string reason, string? description, HashSet<string> path);

/// <summary>An exclusive session lease held by one receiver link.</summary>
public sealed record SessionAcquisition(string SessionId, DateTimeOffset LockedUntil);

/// <summary>
/// A single logical, thread-safe in-memory queue. Payloads are opaque bytes (encoded AMQP);
/// this type owns sequence numbers, locks, delivery counts, TTL and the dead-letter queue.
/// Due work (scheduled activation, lock and TTL expiry) is processed deterministically on
/// access — there are no background timers.
/// </summary>
internal sealed class QueueLockScope : IDisposable
{
    private readonly Lock? _single;
    private readonly Guid _singleId;
    private readonly List<Lock>? _locks;
    private readonly HashSet<Guid>? _ids;
    private bool _disposed;

    private QueueLockScope(Lock single, Guid singleId)
    {
        _single = single;
        _singleId = singleId;
    }

    private QueueLockScope(List<Lock> locks, HashSet<Guid> ids)
    {
        _locks = locks;
        _ids = ids;
    }

    internal static QueueLockScope EnterSingle(Lock sync, Guid id)
    {
        var scope = new QueueLockScope(sync, id);
        sync.Enter();
        return scope;
    }

    internal static QueueLockScope Enter(IReadOnlyList<Lock> locks, IReadOnlySet<Guid> ids)
    {
        var scope = new QueueLockScope([.. locks], [.. ids]);
        try
        {
            foreach (var item in locks)
            {
                item.Enter();
            }
            return scope;
        }
        catch
        {
            scope.Dispose();
            throw;
        }
    }

    internal bool Contains(MessageQueue queue) =>
        _single is not null ? _singleId == queue.LockId : _ids!.Contains(queue.LockId);

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_single is not null)
        {
            _single.Exit();
            return;
        }

        for (var index = _locks!.Count - 1; index >= 0; index--)
        {
            _locks[index].Exit();
        }
    }
}

[SuppressMessage("Naming", "CA1711:Identifiers should not have incorrect suffix", Justification = "MessageQueue is the domain concept: a logical Service Bus queue.")]
public sealed partial class MessageQueue : IDisposable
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

    private readonly Lock _sync;
    private readonly string _lockKey;
    private readonly Guid _lockId;
    private readonly TimeProvider _time;
    private readonly Dictionary<long, Entry> _messages = [];
    private readonly SortedSet<Entry> _orderedMessages = [with(EntrySequenceComparer.Instance)];
    private readonly SortedSet<Entry> _activeMessages = [with(EntrySequenceComparer.Instance)];
    private readonly SortedSet<Entry> _activeByEnqueuedTime = [with(EntryEnqueuedTimeComparer.Instance)];
    private readonly Dictionary<string, SortedSet<Entry>> _activeBySession = [with(StringComparer.Ordinal)];
    private readonly SortedSet<SessionPosition> _sessionPositions = [with(SessionPositionComparer.Instance)];
    private readonly Dictionary<string, int> _sessionMessageCounts = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, Entry> _lockedByToken = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, SortedSet<Entry>> _lockedBySession = [with(StringComparer.Ordinal)];
    private readonly PriorityQueue<Deadline, DateTimeOffset> _deadlines = new();
    private readonly PriorityQueue<long, DateTimeOffset> _scheduledDeadlines = new();
    private readonly Dictionary<string, SessionEntry> _sessions = [with(StringComparer.Ordinal)];
    private readonly MessageQueue? _parent;
    private readonly SqliteQueueStore? _store;
    private readonly bool _ownsStore;
    private readonly bool _loadFromStore;
    private readonly string _storageKey;
    private long _sequence;
    private MessageQueue? _deadLetterQueue;
    private bool _disposed;
    private readonly int[] _stateCounts = new int[4];
    private readonly DuplicateHistory _duplicateHistory = new();
    private volatile QueueOptions _options;
    private readonly HashSet<TaskCompletionSource> _waiters = [];
    private static readonly TimeSpan MaxWait = TimeSpan.FromDays(20);
    // Valid DateTimeOffset UTC ticks are always non-negative, so -1 represents "no scheduled message"
    // without colliding with any valid timestamp, including DateTimeOffset.MaxValue.
    private const long NoScheduledSnapshot = -1;
    private const long NoSettlement = -1;
    private long _changeVersion;
    private long _scheduledSnapshot = NoScheduledSnapshot;
    private long _lastActivityTicks;
    private long _lastFailedDetachTicks;
    private long _lastSettlementTicks = NoSettlement;
    private int _activeLinks;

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
        _options = ValidateOptions(options ?? new QueueOptions());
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
                    TrackRestoredMessage(FromPersisted(loaded));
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
    internal DateTimeOffset LastActivityUtc
    {
        get
        {
            var target = _parent ?? this;
            return new DateTimeOffset(Math.Max(Interlocked.Read(ref target._lastActivityTicks),
                Interlocked.Read(ref target._lastFailedDetachTicks)), TimeSpan.Zero);
        }
    }
    internal DateTimeOffset? LastSettledAtUtc =>
        Interlocked.Read(ref _lastSettlementTicks) is var ticks && ticks >= 0
            ? new DateTimeOffset(ticks, TimeSpan.Zero)
            : null;
    internal bool HasActiveLinks => Volatile.Read(ref (_parent ?? this)._activeLinks) > 0;
    internal int ActiveLinkCount => Volatile.Read(ref (_parent ?? this)._activeLinks);

    internal void RecordSettlement(DateTimeOffset? at = null)
    {
        var ticks = (at ?? _time.GetUtcNow()).UtcTicks;
        while (true)
        {
            var current = Interlocked.Read(ref _lastSettlementTicks);
            if (ticks <= current)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _lastSettlementTicks, ticks, current) == current)
            {
                return;
            }
        }
    }

    internal void SeedLastActivity(DateTimeOffset lastActivity)
    {
        var target = _parent ?? this;
        Interlocked.Exchange(ref target._lastActivityTicks, lastActivity.ToUniversalTime().UtcTicks);
    }

    internal volatile Action<SqliteTransaction, long>? ActivityWriter;

    private QueueActivity? PrepareActivity(long ticks) =>
        ActivityWriter is not null && ticks > Interlocked.Read(ref _lastActivityTicks)
            ? new QueueActivity(this, ticks) : null;

    internal void RecordActivity(DateTimeOffset? at = null)
    {
        var target = _parent ?? this;
        var ticks = (at ?? target._time.GetUtcNow()).UtcTicks;
        if (target.PrepareActivity(ticks) is { } activity)
        {
            target._store!.PersistActivity(activity);
            return;
        }
        target.AdvanceActivity(ticks);
    }

    internal void AdvanceActivity(long ticks) => AdvanceTicks(ref (_parent ?? this)._lastActivityTicks, ticks);

    private static void AdvanceTicks(ref long field, long ticks)
    {
        while (true)
        {
            var current = Interlocked.Read(ref field);
            if (ticks <= current)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref field, ticks, current) == current)
            {
                return;
            }
        }
    }

    private void RecordVolatileActivity()
    {
        var root = _parent ?? this;
        if (root.ActivityWriter is null)
        {
            root.AdvanceActivity(root._time.GetUtcNow().UtcTicks);
        }
    }

    internal void LinkOpened()
    {
        var target = _parent ?? this;
        // Serialize new links with the final emptiness check and entity deletion.
        lock (target._sync)
        {
            Interlocked.Increment(ref target._activeLinks);
            target.RecordActivity();
        }
    }

    internal void LinkClosed()
    {
        var target = _parent ?? this;
        try
        {
            target.RecordDetachActivity();
        }
        finally
        {
            Interlocked.Decrement(ref target._activeLinks);
        }
    }

    internal void RecordDetachActivity()
    {
        var target = _parent ?? this;
        var now = target._time.GetUtcNow();
        try
        {
            target.RecordActivity(now);
        }
        catch (Exception ex) when (ex is SqliteException or InvalidOperationException)
        {
            // Detach cannot be undone. Preserve the idle window for the sweep to
            // flush, but let another operation at this same tick retry the write.
            AdvanceTicks(ref target._lastFailedDetachTicks, now.UtcTicks);
            throw;
        }
    }

    internal bool IsAutoDeleteDue(DateTimeOffset now)
    {
        var target = _parent ?? this;
        var window = target.Options.AutoDeleteOnIdle;
        if (!Configuration.AutoDeleteOnIdlePolicy.IsEnabled(window) || target.HasActiveLinks)
        {
            return false;
        }

        var last = target.LastActivityUtc;
        return now - last >= window;
    }

    /// <summary>Optional broker-lifetime history shared by related queues and their dead letters.</summary>
    public DiagnosticHistory? History { get; init; }

    /// <summary>Optional broker-lifetime flow tracer shared by related queues and their dead letters.</summary>
    internal MessageFlowTracker? FlowTracker { get; init; }
    internal string? TopicName { get; init; }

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

    internal int WaiterCount
    {
        get
        {
            lock (_sync)
            {
                return _waiters.Count;
            }
        }
    }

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
            _options = ValidateOptions(options);
            Pulse();
        }
    }

    private static QueueOptions ValidateOptions(QueueOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxDeliveryCount);
        if (options.LockDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Lock duration must be positive.");
        }

        if (options.DefaultTimeToLive <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Default TTL must be positive.");
        }

        if (options.DuplicateDetectionHistoryTimeWindow <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Duplicate detection window must be positive.");
        }

        if (!Configuration.AutoDeleteOnIdlePolicy.IsValid(options.AutoDeleteOnIdle))
        {
            throw new ArgumentOutOfRangeException(nameof(options),
                "AutoDeleteOnIdle must be at least 5 minutes or TimeSpan.MaxValue.");
        }

        return options;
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
    public long Enqueue(Message message) => Enqueue(message, clonePayload: true);

    /// <summary>Adds a message hidden until <paramref name="scheduledFor"/>, and returns its sequence number.</summary>
    public long Schedule(Message message, DateTimeOffset scheduledFor) => Schedule(message, scheduledFor, clonePayload: true);

    internal long EnqueueOwned(Message message) => Enqueue(message, clonePayload: false);

    internal long ScheduleOwned(Message message, DateTimeOffset scheduledFor) => Schedule(message, scheduledFor, clonePayload: false);

    private long Enqueue(Message message, bool clonePayload)
    {
        ArgumentNullException.ThrowIfNull(message);
        lock (_sync)
        {
            ThrowIfDisposed();
            var now = _time.GetUtcNow();
            StartFlow(this, message);
            var entry = NewEntry(message, now, null, clonePayload);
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
            Record(entry, Published, body: message.DiagnosticBody);
            return entry.SequenceNumber;
        }
    }

    private long Schedule(Message message, DateTimeOffset scheduledFor, bool clonePayload)
    {
        ArgumentNullException.ThrowIfNull(message);
        lock (_sync)
        {
            ThrowIfDisposed();
            var now = _time.GetUtcNow();
            StartFlow(this, message);
            // A schedule at or before now is already due: keep the requested time as the
            // activation deadline, but never let the message be enqueued with an expired
            // timestamp that a receiver could never observe.
            var entry = NewEntry(message, EffectiveSchedule(scheduledFor, now) ?? now, scheduledFor, clonePayload);
            entry.State = MessageState.Scheduled;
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
            Record(entry, Scheduled, body: message.DiagnosticBody);
            return entry.SequenceNumber;
        }
    }

    /// <summary>
    /// Ignores a scheduled enqueue time at or before <paramref name="now"/>. Send paths use this so a
    /// past (or <see cref="DateTimeOffset.MinValue"/>) annotation is routed and forwarded as an
    /// immediate send rather than a scheduled one.
    /// </summary>
    internal static void StartFlow(MessageQueue queue, Message message)
    {
        if (queue.FlowTracker is not { } tracker)
        {
            return;
        }

        if (message.FlowId is not { } flowId)
        {
            flowId = MessageFlowTracker.NewFlowId();
            message.FlowId = flowId;
        }

        Guid branchId = message.BranchId ??= flowId;
        if (message.FlowStarted)
        {
            return;
        }

        message.FlowStarted = true;
        tracker.Record(new MessageFlowRecord(
            flowId,
            MessageFlowStepKind.Published,
            message.MessageId,
            message.CorrelationId,
            null,
            queue.TopicName ?? queue.Name,
            queue.TopicName,
            null,
            null,
            null,
            null,
            null,
            null,
            BranchId: branchId,
            Subject: message.Subject));
    }

    internal static DateTimeOffset? EffectiveSchedule(DateTimeOffset? scheduledFor, DateTimeOffset now) =>
        scheduledFor is { } schedule && schedule > now ? schedule : null;

    // Deterministic total order for multi-entity operations: (LockKey, LockId), parent and DLQ
    // share one lock. Callers must not acquire topology, topic or transaction locks afterwards.
    internal static QueueLockScope AcquireLock(MessageQueue queue) =>
        QueueLockScope.EnterSingle(queue._sync, queue._lockId);

    internal static QueueLockScope AcquireLocks(IEnumerable<MessageQueue> queues)
    {
        if (queues is IReadOnlyCollection<MessageQueue> { Count: 1 } single)
        {
            MessageQueue? only = null;
            foreach (var queue in single)
            {
                only = queue;
                break;
            }

            if (only is not null)
            {
                return AcquireLock(only);
            }
        }

        var ordered = queues
            .GroupBy(queue => (queue._lockKey, queue._lockId))
            .Select(group => group.First())
            .OrderBy(queue => queue._lockKey, StringComparer.OrdinalIgnoreCase)
            .ThenBy(queue => queue._lockId)
            .ToArray();
        return QueueLockScope.Enter([.. ordered.Select(queue => queue._sync)], ordered.Select(queue => queue._lockId).ToHashSet());
    }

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

    // Collect the actual path, including pre-expanded routes, before opening the
    // store transaction. No registry lookup or queue lock is needed inside it.
    private Dictionary<MessageQueue, QueueActivity>? PrepareBatchActivity(
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> targets,
        MessageQueue? source,
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)>? batch = null)
    {
        Dictionary<MessageQueue, QueueActivity>? updates = null;
        long? batchTicks = null;
        void Collect(MessageQueue queue)
        {
            var root = queue.RootQueue;
            root.ThrowIfDisposed();
            if (root._store != _store)
            {
                throw new InvalidOperationException("A forwarded batch must share one store.");
            }
            if (root.ActivityWriter is not null && updates?.ContainsKey(root) != true &&
                root.PrepareActivity(batchTicks ??= _time.GetUtcNow().UtcTicks) is { } update)
            {
                (updates ??= []).Add(root, update);
            }
        }

        if (source is not null)
        {
            Collect(source);
        }
        if (batch is not null)
        {
            for (var index = 0; index < batch.Count; index++)
            {
                Collect(batch[index].Queue);
            }
        }
        for (var index = 0; index < targets.Count; index++)
        {
            var item = targets[index];
            Collect(item.Queue);
            for (var hop = item.Message.ForwardedThrough; hop is not null; hop = hop.Previous)
            {
                Collect(hop.Queue);
            }
        }
        return updates;
    }

    private static void RecordVolatilePath(
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> targets)
    {
        for (var index = 0; index < targets.Count; index++)
        {
            var item = targets[index];
            item.Queue.RecordVolatileActivity();
            for (var hop = item.Message.ForwardedThrough; hop is not null; hop = hop.Previous)
            {
                hop.Queue.RecordVolatileActivity();
            }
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
                persisted.Add(new StoreBatchInsert(expanded[index].Queue._storageKey, ToPersisted(entry), itemProbes[index]));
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
                            (droppedMessage.DiagnosticParent is { } parent
                                ? CreateDiagnosticChild(parent, droppedMessage)
                                : CreateDiagnosticMessage(droppedMessage));
                        history.Record(DuplicateSuppressed, identity, probes[probe].Context.Key);
                    }
                    continue;
                }

                var (queue, message, due) = expanded[index];
                if (message.PublishTopic is { } topic)
                {
                    if (message.ForwardHops.Count > 0)
                    {
                        recorded ??= [];
                        var prior = RecordForwardChain(history, message, message.ForwardHops,
                            publication ?? redriveParent, recorded, redriveSource);
                        var topicIdentity = message.DiagnosticIdentity ?? CreateDiagnosticChild(prior, message);
                        if (recorded.Add(topicIdentity.InstanceId))
                        {
                            var lastHop = message.ForwardHops[^1];
                            history.Record(lastHop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                                topicIdentity, topic, body: message.DiagnosticBody,
                                sourceEntityPath: lastHop.SourceEntityPath);
                        }

                        publication = topicIdentity;
                    }
                    else
                    {
                        publication = message.DiagnosticIdentity ??
                            (redriveParent is not null
                                ? CreateDiagnosticChild(redriveParent, message)
                                : CreateDiagnosticMessage(message));
                        if (recorded is null || recorded.Add(publication.InstanceId))
                        {
                            history.Record(Published, publication, topic, body: message.DiagnosticBody,
                                sourceEntityPath: redriveSource);
                        }
                    }
                    if (message.DiagnosticUnmatched)
                    {
                        history.Record(Unmatched, publication, topic);
                    }
                }
                else if (message.ForwardHops.Count > 0)
                {
                    recorded ??= [];
                    var prior = RecordForwardChain(history, message, message.ForwardHops,
                        publication ?? redriveParent, recorded, redriveSource);
                    var entry = entries[index]!;
                    entry.Identity = CreateDiagnosticChild(prior, entry.Message);
                    var lastHop = message.ForwardHops[^1];
                    queue.Record(entry, lastHop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                        body: message.DiagnosticBody, sourceEntityPath: lastHop.SourceEntityPath);
                }
                else if (message.CopyRule is { } rule && (message.DiagnosticParent ?? publication) is { } parent)
                {
                    var entry = entries[index]!;
                    entry.Identity = CreateDiagnosticChild(parent, entry.Message);
                    queue.Record(entry, Copied, rule, body: message.DiagnosticBody);
                }
                else
                {
                    var entry = entries[index]!;
                    entry.Identity ??= message.DiagnosticIdentity ??
                        (redriveParent is not null
                            ? CreateDiagnosticChild(redriveParent, entry.Message)
                            : CreateDiagnosticMessage(entry.Message));
                    queue.Record(entry, due.HasValue ? Scheduled : Published, body: message.DiagnosticBody,
                        sourceEntityPath: redriveSource);
                }
            }
        }
        return sequences;
    }

    internal static DiagnosticMessage CreateDiagnosticMessage(Message message)
    {
        var trace = DiagnosticTraceContext.Extract(message.UserProperties);
        return new DiagnosticMessage(message.MessageId, message.CorrelationId, message.Subject,
            trace?.TraceId, trace?.Source);
    }

    internal static DiagnosticMessage CreateDiagnosticChild(DiagnosticMessage parent, Message message) =>
        parent.CreateCopy(message.MessageId, message.CorrelationId, message.Subject);

    private static DiagnosticMessage RecordForwardChain(
        DiagnosticHistory history,
        Message message,
        IReadOnlyList<DiagnosticForwardHop> hops,
        DiagnosticMessage? fallbackPublication,
        HashSet<Guid> recorded,
        string? fallbackSourceEntityPath = null)
    {
        var firstHop = hops[0];
        DiagnosticMessage current;
        if (firstHop.CopyRule is { } copyRule)
        {
            var parent = message.DiagnosticParent ?? fallbackPublication;
            current = firstHop.StepIdentity ?? (parent is not null
                ? CreateDiagnosticChild(parent, message)
                : CreateDiagnosticMessage(message));
            if (recorded.Add(current.InstanceId))
            {
                history.Record(Copied, current, firstHop.SourceEntityPath, ruleName: copyRule,
                    body: message.DiagnosticBody);
            }
        }
        else
        {
            var parent = message.DiagnosticParent ?? fallbackPublication;
            current = firstHop.StepIdentity ?? (parent is not null
                ? CreateDiagnosticChild(parent, message)
                : CreateDiagnosticMessage(message));
            if (recorded.Add(current.InstanceId))
            {
                history.Record(Published, current, firstHop.SourceEntityPath, body: message.DiagnosticBody,
                    sourceEntityPath: fallbackSourceEntityPath);
            }
        }

        for (var i = 0; i < hops.Count - 1; i++)
        {
            var hop = hops[i];
            var next = hops[i + 1].StepIdentity ?? CreateDiagnosticChild(current, message);
            if (recorded.Add(next.InstanceId))
            {
                history.Record(hop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                    next, hop.TargetEntityPath, body: message.DiagnosticBody,
                    sourceEntityPath: hop.SourceEntityPath);
            }

            current = next;
        }

        return current;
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

    /// <summary>Removes a not-yet-activated scheduled message. Returns false if it was already due.</summary>
    public bool CancelScheduled(long sequenceNumber)
    {
        lock (_sync)
        {
            ProcessDue();
            RecordActivity();
            if (_messages.TryGetValue(sequenceNumber, out var entry) && entry.State == MessageState.Scheduled)
            {
                CommitDelete(entry);
                Record(entry, Cancelled);
                return true;
            }
            return false;
        }
    }

    internal void CancelScheduledBatch(IEnumerable<long> sequenceNumbers)
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            var now = _time.GetUtcNow();
            RecordActivity(now);
            var pending = sequenceNumbers.Distinct().Where(sequence =>
                _messages.TryGetValue(sequence, out var entry) && entry.State == MessageState.Scheduled &&
                entry.ScheduledFor > now).ToArray();
            if (pending.Length == 0)
            {
                return;
            }

            _store?.DeleteBatch(_storageKey, pending);
            foreach (var sequence in pending)
            {
                RemoveCommitted(sequence, Cancelled);
            }
        }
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

            var session = existing ?? (_sessions[sessionId] = new SessionEntry { SessionId = sessionId });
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
            foreach (var position in _sessionPositions)
            {
                var sessionId = position.SessionId;
                if (_sessions.TryGetValue(sessionId, out var existing) &&
                    existing.LockOwner is not null && existing.LockedUntil > now)
                {
                    continue;
                }

                var session = existing ?? (_sessions[sessionId] = new SessionEntry { SessionId = sessionId });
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
            ReleaseSessionMessages(sessionId, abandoned: true);
            CleanupSession(sessionId);
            CompactDeadlines();
            Pulse();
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
                if (mode == ReceiveMode.ReceiveAndDelete)
                {
                    CommitDelete(entry);
                    RecordSettlement();
                    Record(entry, ReceivedAndDeleted, nextAttempt: true);
                    received = ToReceived(entry, MessageState.Active, null, null, clonePayload);
                    return true;
                }

                var deliveryCount = entry.DeliveryCount + 1;
                if (!IsDeadLetterQueue && deliveryCount > Options.MaxDeliveryCount)
                {
                    TransferToDeadLetter(entry, "MaxDeliveryCountExceeded",
                        $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded.");
                    continue;
                }

                var lockToken = NewToken();
                var lockedUntil = _sessions[sessionId].LockedUntil ??
                    AddDuration(_time.GetUtcNow(), Options.LockDuration);
                CommitUpdate(entry, MessageState.Locked, deliveryCount, lockToken, lockedUntil);
                Record(entry, Delivered);
                received = ToReceived(entry, MessageState.Locked, lockToken, lockedUntil, clonePayload);
                return true;
            }
            return true;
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
            if (Name.EndsWith("/$scheduled", StringComparison.OrdinalIgnoreCase))
            {
                ThrowIfDisposed();
            }
            else
            {
                ProcessDue();
            }

            var counts = Counts();
            if (maxMessages == 0)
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
                foreach (var entry in _orderedMessages.GetViewBetween(SequenceBound(fromSequenceNumber), SequenceBound(long.MaxValue)))
                {
                    if (state.HasValue && entry.State != state)
                    {
                        continue;
                    }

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

    private IReadOnlyList<ReceivedMessage> RetrieveDeferredCore(IReadOnlyList<long> sequenceNumbers, ReceiveMode mode,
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
            var entries = sequenceNumbers.Select(sequenceNumber =>
                _messages.TryGetValue(sequenceNumber, out var entry) && entry.State == MessageState.Deferred ? entry : null).ToArray();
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

            var until = AddDuration(_time.GetUtcNow(), Options.LockDuration);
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

    private IReadOnlyList<ReceivedMessage>? RetrieveDeferredSessionCore(string sessionId, string owner,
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

            var entries = sequenceNumbers.Select(sequenceNumber =>
                _messages.TryGetValue(sequenceNumber, out var entry) &&
                entry.State == MessageState.Deferred && entry.Message.SessionId == sessionId ? entry : null).ToArray();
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

            var until = _sessions[sessionId].LockedUntil ??
                AddDuration(_time.GetUtcNow(), Options.LockDuration);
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

    /// <summary>Advances time-dependent state: activates schedules and processes expiry.</summary>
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

    internal void ProcessTimeChange()
    {
        lock (_sync)
        {
            ProcessDue();
        }
    }

    private void ProcessDue()
    {
        ThrowIfDisposed();
        _parent?.ProcessDue();
        var now = _time.GetUtcNow();
        HashSet<Entry>? dueEntries = null;
        List<SessionEntry>? expiredSessions = null;

        void AddDueEntry(Entry entry) => (dueEntries ??= []).Add(entry);

        var scheduledDeadlinesChanged = false;
        if (_scheduledDeadlines.TryPeek(out _, out var scheduledNext) && scheduledNext <= now)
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
                    else if (lockExpired || entry.State == MessageState.Scheduled && entry.ScheduledFor <= now)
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
        Pulse();
    }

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

        foreach (var entry in locked.ToArray())
        {
            if (entry.State != MessageState.Locked)
            {
                continue;
            }

            if (!ExpireReleased(entry, abandoned))
            {
                CommitUpdate(entry, MessageState.Active, entry.DeliveryCount, null, null);
                Record(entry, Abandoned);
            }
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

    private QueueCounts Counts() =>
        new(_stateCounts[(int)MessageState.Active], _stateCounts[(int)MessageState.Locked],
            _stateCounts[(int)MessageState.Deferred], _stateCounts[(int)MessageState.Scheduled]);

    private void TrackAdd(Entry entry)
    {
        _messages.Add(entry.SequenceNumber, entry);
        _orderedMessages.Add(entry);
        _stateCounts[(int)entry.State]++;
        AddStateIndex(entry);
        IncrementSessionCount(entry);
        EnqueueDeadlines(entry);
        if (entry.State == MessageState.Scheduled)
        {
            RefreshScheduledSnapshotLocked();
        }
        Pulse();
    }

    private Entry? TrackRemove(long sequenceNumber)
    {
        if (!_messages.Remove(sequenceNumber, out var entry))
        {
            return null;
        }

        var wasScheduled = entry.State == MessageState.Scheduled;
        _orderedMessages.Remove(entry);
        RemoveStateIndex(entry);
        _stateCounts[(int)entry.State]--;
        DecrementSessionCount(entry);
        CompactDeadlines();
        if (wasScheduled)
        {
            RefreshScheduledSnapshotLocked();
            Pulse();
        }
        return entry;
    }

    private void Transition(Entry entry, MessageState state, int deliveryCount, string? lockToken, DateTimeOffset? lockedUntil)
    {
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
            Pulse();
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
                AddLockedIndex(entry);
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
                RemoveLockedIndex(entry);
                break;
            default:
                break;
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
        }
        else if (entries.Min is { } previousFirst)
        {
            _sessionPositions.Remove(new SessionPosition(previousFirst.SequenceNumber, sessionId));
        }

        entries.Add(entry);
        _sessionPositions.Add(new SessionPosition(entries.Min!.SequenceNumber, sessionId));
    }

    private void RemoveSessionActive(Entry entry)
    {
        if (entry.Message.SessionId is not { } sessionId || string.IsNullOrWhiteSpace(sessionId) ||
            !_activeBySession.TryGetValue(sessionId, out var entries))
        {
            return;
        }

        if (entries.Min is { } previousFirst)
        {
            _sessionPositions.Remove(new SessionPosition(previousFirst.SequenceNumber, sessionId));
        }
        entries.Remove(entry);
        if (entries.Count == 0)
        {
            _activeBySession.Remove(sessionId);
        }
        else if (entries.Min is { } nextFirst)
        {
            _sessionPositions.Add(new SessionPosition(nextFirst.SequenceNumber, sessionId));
        }
    }

    /// <summary>Signals waiting receivers and re-arms scheduled topic delivery when due state changes.</summary>
    private void Pulse()
    {
        _changeVersion++;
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

    private void NotifyDeadLetterWaiters() => _deadLetterQueue?.NotifyWaiters();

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
        finally
        {
            lock (_sync)
            {
                _waiters.Remove(waiter);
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

    private bool IsLiveEntry(Entry entry) =>
        _messages.TryGetValue(entry.SequenceNumber, out var current) && ReferenceEquals(current, entry);

    private static Entry SequenceBound(long sequence) => new()
    {
        Message = new Message(),
        EnqueuedTime = DateTimeOffset.MinValue,
        SequenceNumber = sequence,
    };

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

    private ReceivedMessage? Deliver(Entry entry, ReceiveMode mode, bool clonePayload)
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
        var lockedUntil = AddDuration(_time.GetUtcNow(), Options.LockDuration);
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
                ToDeadLetterPersisted(entry, message, reason, description),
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
            persisted?.Add(new StoreBatchInsert(queue._storageKey, ToPersisted(entry), lastProbe));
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
            var recorded = new HashSet<Guid>();
            if (sourceEntry.Identity is { } srcId)
            {
                recorded.Add(srcId.InstanceId);
            }

            DiagnosticMessage? publication = sourceEntry.Identity;
            var entryCursor = 0;
            for (var targetIdx = 0; targetIdx < targets.Count; targetIdx++)
            {
                var (queue, message, _) = targets[targetIdx];
                if (message.PublishTopic is { } topic)
                {
                    if (message.ForwardHops.Count > 0)
                    {
                        var prior = RecordForwardChain(history, message, message.ForwardHops, publication, recorded);
                        var topicIdentity = message.DiagnosticIdentity ?? CreateDiagnosticChild(prior, message);
                        if (recorded.Add(topicIdentity.InstanceId))
                        {
                            var lastHop = message.ForwardHops[^1];
                            history.Record(lastHop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                                topicIdentity, topic, body: message.DiagnosticBody,
                                sourceEntityPath: lastHop.SourceEntityPath);
                        }

                        publication = topicIdentity;
                    }
                    else
                    {
                        var topicIdentity = message.DiagnosticIdentity ??
                            (publication is not null ? CreateDiagnosticChild(publication, message) : CreateDiagnosticMessage(message));
                        if (recorded.Add(topicIdentity.InstanceId))
                        {
                            history.Record(deadLetter ? DeadLetterForwarded : Forwarded,
                                topicIdentity, topic, body: message.DiagnosticBody,
                                sourceEntityPath: Name);
                        }

                        publication = topicIdentity;
                    }

                    continue;
                }

                var currentEntryIndex = entryCursor++;
                if (!acceptedTargetIndices.Contains(currentEntryIndex))
                {
                    continue;
                }

                var entry = targetEntryByIndex[targetIdx]!;
                if (message.ForwardHops.Count > 0)
                {
                    var prior = RecordForwardChain(history, message, message.ForwardHops, publication, recorded);
                    entry.Identity = CreateDiagnosticChild(prior, entry.Message);
                    var lastHop = message.ForwardHops[^1];
                    queue.Record(entry, lastHop.IsDeadLetter ? DeadLetterForwarded : Forwarded,
                        sourceEntityPath: lastHop.SourceEntityPath);
                }
                else if (message.CopyRule is { } rule && (message.DiagnosticParent ?? publication) is { } copyParent)
                {
                    entry.Identity = CreateDiagnosticChild(copyParent, entry.Message);
                    queue.Record(entry, Copied, rule);
                }
                else
                {
                    var parentIdentity = message.DiagnosticParent ?? publication;
                    entry.Identity = parentIdentity is not null
                        ? CreateDiagnosticChild(parentIdentity, entry.Message)
                        : CreateDiagnosticMessage(entry.Message);
                    queue.Record(entry, deadLetter ? DeadLetterForwarded : Forwarded, sourceEntityPath: Name);
                }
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

    private static DateTimeOffset AddDuration(DateTimeOffset start, TimeSpan duration) =>
        duration >= DateTimeOffset.MaxValue - start ? DateTimeOffset.MaxValue : start.ToUniversalTime() + duration;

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
        sequence = _store.Insert(_storageKey, ToPersisted(entry), probe, PrepareActivity(now.UtcTicks));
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
                ToPersisted(entry, updatedMessage, state, deliveryCount, lockToken, lockedUntil));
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

    private void Record(Entry entry, DiagnosticEventKind kind, string? rule = null, bool nextAttempt = false,
        long? sequence = null, byte[]? body = null, string? reason = null, string? detail = null, bool recordFlow = true,
        string? sourceEntityPath = null)
    {
        if (History is null && FlowTracker is null)
        {
            return;
        }

        entry.Identity ??= CreateDiagnosticMessage(entry.Message);
        if (History is { } history)
        {
            var attempt = entry.PriorAttempts + entry.DeliveryCount + (nextAttempt ? 1 : 0);
            history.Record(kind, entry.Identity, TopicName ?? Name, sequence ?? entry.SequenceNumber,
                attempt == 0 ? null : attempt, rule, body, sourceEntityPath: sourceEntityPath);
        }

        if (recordFlow)
        {
            RecordFlow(entry, kind, rule, sequence, reason, detail);
        }
    }

    private void RecordFlow(Entry entry, DiagnosticEventKind kind, string? rule, long? sequence,
        string? reason, string? detail)
    {
        if (FlowTracker is not { } tracker || MapFlowKind(kind) is not { } flowKind)
        {
            return;
        }

        Message message = entry.Message;
        if (message.FlowId is not { } flowId)
        {
            flowId = MessageFlowTracker.NewFlowId();
            message.FlowId = flowId;
            message.FlowStarted = true;
        }

        Guid branchId = message.BranchId ??= flowId;
        tracker.Record(new MessageFlowRecord(
            flowId,
            flowKind,
            message.MessageId,
            message.CorrelationId,
            IsDeadLetterQueue ? RootQueue.Name : null,
            TopicName ?? Name,
            TopicName,
            null,
            kind is DiagnosticEventKind.Copied ? rule : null,
            null,
            sequence ?? entry.SequenceNumber,
            reason ?? message.DeadLetterReason,
            detail ?? message.DeadLetterDescription,
            BranchId: branchId,
            Subject: message.Subject));
    }

    private static MessageFlowStepKind? MapFlowKind(DiagnosticEventKind kind) => kind switch
    {
        Published => MessageFlowStepKind.Enqueued,
        Copied => MessageFlowStepKind.Enqueued,
        Forwarded => MessageFlowStepKind.Enqueued,
        DeadLetterForwarded => MessageFlowStepKind.Enqueued,
        Scheduled => MessageFlowStepKind.Scheduled,
        Activated => MessageFlowStepKind.Activated,
        Cancelled => MessageFlowStepKind.Cancelled,
        Delivered => MessageFlowStepKind.Received,
        LockRenewed => MessageFlowStepKind.LockRenewed,
        Abandoned => MessageFlowStepKind.Abandoned,
        LockExpired => MessageFlowStepKind.LockExpired,
        Deferred => MessageFlowStepKind.Deferred,
        DeferredRetrieved => MessageFlowStepKind.DeferredRetrieved,
        Completed => MessageFlowStepKind.Completed,
        ReceivedAndDeleted => MessageFlowStepKind.ReceivedAndDeleted,
        Expired => MessageFlowStepKind.Expired,
        DeadLettered => MessageFlowStepKind.DeadLettered,
        Removed => MessageFlowStepKind.Removed,
        _ => null,
    };

    private void RecordRemovals()
    {
        if (History is null)
        {
            return;
        }

        foreach (var entry in _orderedMessages)
        {
            Record(entry, Removed);
        }

        _deadLetterQueue?.RecordRemovals();
    }

    private void ClearContents()
    {
        _messages.Clear();
        _orderedMessages.Clear();
        _activeMessages.Clear();
        _activeByEnqueuedTime.Clear();
        _activeBySession.Clear();
        _sessionPositions.Clear();
        _sessionMessageCounts.Clear();
        _lockedByToken.Clear();
        _lockedBySession.Clear();
        _deadlines.Clear();
        _scheduledDeadlines.Clear();
        Volatile.Write(ref _scheduledSnapshot, NoScheduledSnapshot);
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

    private static PersistedMessage ToPersisted(Entry entry) =>
        ToPersisted(entry, entry.State, entry.DeliveryCount, entry.LockToken, entry.LockedUntil);

    private static PersistedMessage ToPersisted(Entry entry, MessageState state, int deliveryCount, string? lockToken,
        DateTimeOffset? lockedUntil) =>
        ToPersisted(entry, entry.Message, state, deliveryCount, lockToken, lockedUntil);

    private static PersistedMessage ToPersisted(Entry entry, Message message, MessageState state, int deliveryCount,
        string? lockToken, DateTimeOffset? lockedUntil) =>
        new(
            message.PayloadMemory.ToArray(),
            message.MessageId,
            message.ContentType,
            message.CorrelationId,
            message.Subject,
            message.PartitionKey,
            message.SessionId,
            message.TimeToLive?.Ticks,
            SerializeUserProperties(message.UserProperties),
            entry.EnqueuedTime,
            entry.ExpiresAt,
            entry.ScheduledFor,
            state,
            deliveryCount,
            lockToken,
            lockedUntil,
            message.DeadLetterReason,
            message.DeadLetterDescription);

    private static PersistedMessage ToDeadLetterPersisted(Entry entry, Message message, string reason,
        string? description) =>
        new(
            message.PayloadMemory.ToArray(),
            message.MessageId,
            message.ContentType,
            message.CorrelationId,
            message.Subject,
            message.PartitionKey,
            message.SessionId,
            message.TimeToLive?.Ticks,
            SerializeUserProperties(message.UserProperties),
            entry.EnqueuedTime,
            null, // DLQ messages never expire
            null,
            MessageState.Active,
            0,
            null,
            null,
            reason,
            description);

    private static Entry FromPersisted(LoadedMessage loaded)
    {
        var message = new Message
        {
            PayloadMemory = loaded.Message.Payload,
            MessageId = loaded.Message.MessageId,
            ContentType = loaded.Message.ContentType,
            CorrelationId = loaded.Message.CorrelationId,
            Subject = loaded.Message.Subject,
            PartitionKey = loaded.Message.PartitionKey,
            SessionId = loaded.Message.SessionId,
            TimeToLive = loaded.Message.TimeToLiveTicks is long ttl ? TimeSpan.FromTicks(ttl) : null,
            UserProperties = DeserializeUserProperties(loaded.Message.UserPropertiesJson),
            DeadLetterReason = loaded.Message.DeadLetterReason,
            DeadLetterDescription = loaded.Message.DeadLetterDescription,
        };
        return new Entry
        {
            Message = message,
            SequenceNumber = loaded.SequenceNumber,
            EnqueuedTime = loaded.Message.EnqueuedAt,
            ExpiresAt = loaded.Message.ExpiresAt,
            ScheduledFor = loaded.Message.ScheduledFor,
            State = loaded.Message.State,
            DeliveryCount = loaded.Message.DeliveryCount,
            LockToken = loaded.Message.LockToken,
            LockedUntil = loaded.Message.LockedUntil,
        };
    }

    private static string? SerializeUserProperties(Dictionary<string, object?> properties)
    {
        if (properties.Count == 0)
        {
            return null;
        }

        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var (key, value) in properties)
            {
                writer.WritePropertyName(key);
                WriteProperty(writer, value);
            }
            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private static void WriteProperty(Utf8JsonWriter writer, object? value)
    {
        writer.WriteStartArray();
        switch (value)
        {
            case null:
                writer.WriteStringValue("n");
                writer.WriteNullValue();
                break;
            case string s:
                writer.WriteStringValue("s");
                writer.WriteStringValue(s);
                break;
            case bool b:
                writer.WriteStringValue("b");
                writer.WriteStringValue(b ? "1" : "0");
                break;
            case byte[] bytes:
                writer.WriteStringValue("x");
                writer.WriteStringValue(Convert.ToBase64String(bytes));
                break;
            case Guid g:
                writer.WriteStringValue("g");
                writer.WriteStringValue(g.ToString());
                break;
            case DateTimeOffset dto:
                writer.WriteStringValue("t");
                writer.WriteStringValue(dto.ToString("O", CultureInfo.InvariantCulture));
                break;
            case DateTime dt:
                writer.WriteStringValue("t");
                writer.WriteStringValue(new DateTimeOffset(dt).ToString("O", CultureInfo.InvariantCulture));
                break;
            case ulong ul:
                writer.WriteStringValue("u");
                writer.WriteStringValue(ul.ToString(CultureInfo.InvariantCulture));
                break;
            case sbyte or byte or short or ushort or int or uint or long:
                writer.WriteStringValue("i");
                writer.WriteStringValue(Convert.ToInt64(value, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture));
                break;
            case float or double:
                writer.WriteStringValue("d");
                writer.WriteStringValue(Convert.ToDouble(value, CultureInfo.InvariantCulture).ToString("R", CultureInfo.InvariantCulture));
                break;
            case decimal m:
                writer.WriteStringValue("m");
                writer.WriteStringValue(m.ToString(CultureInfo.InvariantCulture));
                break;
            default:
                // shortcut: uncommon property values use their string form until the broker needs their native types after recovery.
                writer.WriteStringValue("s");
                writer.WriteStringValue(Convert.ToString(value, CultureInfo.InvariantCulture));
                break;
        }
        writer.WriteEndArray();
    }

    private static Dictionary<string, object?> DeserializeUserProperties(string? json)
    {
        if (json is null)
        {
            return [];
        }

        var reader = new Utf8JsonReader(Encoding.UTF8.GetBytes(json));
        if (!reader.Read())
        {
            throw new JsonException("User properties must be a JSON object.");
        }

        if (reader.TokenType == JsonTokenType.Null)
        {
            if (reader.Read())
            {
                throw new JsonException("Additional content after user properties JSON.");
            }

            return [];
        }

        if (reader.TokenType != JsonTokenType.StartObject)
        {
            throw new JsonException("User properties must be a JSON object.");
        }

        var result = new Dictionary<string, object?>();
        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndObject)
            {
                if (reader.Read())
                {
                    throw new JsonException("Additional content after user properties JSON.");
                }

                return result;
            }

            if (reader.TokenType != JsonTokenType.PropertyName)
            {
                throw new JsonException("Expected a property name.");
            }

            var key = reader.GetString()!;
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartArray)
            {
                throw new JsonException("Expected an encoded property array.");
            }

            result[key] = DecodeProperty(ReadEncodedProperty(ref reader));
        }

        throw new JsonException("Unexpected end of user properties JSON.");
    }

    private static string?[] ReadEncodedProperty(ref Utf8JsonReader reader)
    {
        var values = new List<string?>(2);
        while (reader.Read())
        {
            switch (reader.TokenType)
            {
                case JsonTokenType.EndArray:
                    return [.. values];
                case JsonTokenType.String:
                    values.Add(reader.GetString());
                    break;
                case JsonTokenType.Null:
                    values.Add(null);
                    break;
                default:
                    throw new JsonException("Encoded property values must be strings or null.");
            }
        }

        throw new JsonException("Unterminated encoded property array.");
    }

    private static object? DecodeProperty(string?[] encoded) => encoded switch
    {
        ["n", _] => null,
        ["s", var v] => v,
        ["b", "1"] => true,
        ["b", _] => false,
        ["i", var v] => long.Parse(v!, CultureInfo.InvariantCulture),
        ["u", var v] => ulong.Parse(v!, CultureInfo.InvariantCulture),
        ["d", var v] => double.Parse(v!, CultureInfo.InvariantCulture),
        ["m", var v] => decimal.Parse(v!, CultureInfo.InvariantCulture),
        ["x", var v] => Convert.FromBase64String(v!),
        ["g", var v] => Guid.Parse(v!),
        ["t", var v] => DateTimeOffset.Parse(v!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
        _ => encoded.Length > 1 ? encoded[1] : null,
    };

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
