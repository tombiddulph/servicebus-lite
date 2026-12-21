using System.Security.Cryptography;

namespace ServiceBusLite.Broker;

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
    public byte[] Payload { get; init; } = Array.Empty<byte>();

    public string? MessageId { get; init; }
    public string? ContentType { get; init; }
    public string? CorrelationId { get; init; }
    public string? Subject { get; init; }
    public string? PartitionKey { get; init; }

    /// <summary>Message-level TTL. <c>null</c> falls back to the queue default.</summary>
    public TimeSpan? TimeToLive { get; init; }

    public Dictionary<string, object?> UserProperties { get; init; } = new();

    // Set by the dead-letter path so the DLQ can surface the reason.
    internal string? DeadLetterReason { get; set; }
    internal string? DeadLetterDescription { get; set; }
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
    public string? MessageId => Message.MessageId;
    public string? ContentType => Message.ContentType;
    public string? CorrelationId => Message.CorrelationId;
    public string? Subject => Message.Subject;
    public string? PartitionKey => Message.PartitionKey;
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
    /// <summary>Queue TTL ceiling and fallback for messages without their own TTL; <c>null</c> means no expiry.</summary>
    public TimeSpan? DefaultTimeToLive { get; init; }

    /// <summary>Deliveries before an abandoned/expired lock dead-letters the message.</summary>
    public int MaxDeliveryCount { get; init; } = 10;

    /// <summary>How long a peek-lock receive holds a message before the lock expires.</summary>
    public TimeSpan LockDuration { get; init; } = TimeSpan.FromMinutes(1);

    /// <summary>Move TTL-expired messages to the dead-letter queue instead of dropping them.</summary>
    public bool DeadLetterOnExpiration { get; init; }
}

/// <summary>
/// A single logical, thread-safe in-memory queue. Payloads are opaque bytes (encoded AMQP);
/// this type owns sequence numbers, locks, delivery counts, TTL and the dead-letter queue.
/// Due work (scheduled activation, lock and TTL expiry) is processed deterministically on
/// access — there are no background timers.
/// </summary>
public sealed class MessageQueue
{
    private sealed class Entry
    {
        public required Message Message { get; init; }
        public long SequenceNumber { get; set; }
        public required DateTimeOffset EnqueuedTime { get; init; }
        public DateTimeOffset? ExpiresAt { get; set; }
        public DateTimeOffset? ScheduledFor { get; init; }

        public MessageState State { get; set; } = MessageState.Active;
        public int DeliveryCount { get; set; }
        public string? LockToken { get; set; }
        public DateTimeOffset? LockedUntil { get; set; }
    }

    private readonly object _sync;
    private readonly TimeProvider _time;
    private readonly SortedDictionary<long, Entry> _messages = new();
    private readonly MessageQueue? _parent;
    private long _sequence;
    private MessageQueue? _deadLetterQueue;

    public MessageQueue(string name, QueueOptions? options = null, TimeProvider? timeProvider = null)
        : this(name, options, timeProvider, null, null)
    {
    }

    private MessageQueue(string name, QueueOptions? options, TimeProvider? timeProvider, object? sync, MessageQueue? parent)
    {
        Name = string.IsNullOrWhiteSpace(name)
            ? throw new ArgumentException("Queue name is required.", nameof(name))
            : name;
        Options = ValidateOptions(options ?? new QueueOptions());
        _time = timeProvider ?? TimeProvider.System;
        _sync = sync ?? new object();
        _parent = parent;
    }

    public string Name { get; }

    public QueueOptions Options { get; private set; }

    public void UpdateOptions(QueueOptions options)
    {
        lock (_sync)
            Options = ValidateOptions(options);
    }

    private static QueueOptions ValidateOptions(QueueOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxDeliveryCount);
        if (options.LockDuration <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "Lock duration must be positive.");
        if (options.DefaultTimeToLive <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "Default TTL must be positive.");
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
                    throw new InvalidOperationException("A dead-letter queue cannot have another dead-letter queue.");
                return _deadLetterQueue ??= new MessageQueue($"{Name}/$deadletterqueue",
                    new QueueOptions { MaxDeliveryCount = int.MaxValue, DeadLetterOnExpiration = false },
                    _time, _sync, this)
                { IsDeadLetterQueue = true };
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
                return _messages.Values.Count(e => e.State == MessageState.Active);
            }
        }
    }

    /// <summary>Adds a message, assigning a sequence number, and returns it.</summary>
    public long Enqueue(Message message)
    {
        ArgumentNullException.ThrowIfNull(message);
        lock (_sync)
        {
            var now = _time.GetUtcNow();
            var entry = NewEntry(message, now, null);
            _messages[entry.SequenceNumber] = entry;
            return entry.SequenceNumber;
        }
    }

    /// <summary>Adds a message hidden until <paramref name="scheduledFor"/>, and returns its sequence number.</summary>
    public long Schedule(Message message, DateTimeOffset scheduledFor)
    {
        ArgumentNullException.ThrowIfNull(message);
        lock (_sync)
        {
            var entry = NewEntry(message, scheduledFor, scheduledFor);
            entry.State = MessageState.Scheduled;
            _messages[entry.SequenceNumber] = entry;
            return entry.SequenceNumber;
        }
    }

    /// <summary>Removes a not-yet-activated scheduled message. Returns false if it was already due.</summary>
    public bool CancelScheduled(long sequenceNumber)
    {
        lock (_sync)
        {
            ProcessDue();
            if (_messages.TryGetValue(sequenceNumber, out var entry) && entry.State == MessageState.Scheduled)
            {
                _messages.Remove(sequenceNumber);
                return true;
            }
            return false;
        }
    }

    /// <summary>Receives the next available message, or <c>null</c> when none is deliverable.</summary>
    public ReceivedMessage? Receive(ReceiveMode mode)
    {
        lock (_sync)
        {
            ProcessDue();
            return ReceiveNext(mode);
        }
    }

    /// <summary>Reads up to <paramref name="maxMessages"/> active messages without locking them.</summary>
    public IReadOnlyList<ReceivedMessage> Peek(int maxMessages = 100, long fromSequenceNumber = 0)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxMessages);
        lock (_sync)
        {
            ProcessDue();
            return _messages.Values
                .Where(e => e.State == MessageState.Active && e.SequenceNumber >= fromSequenceNumber)
                .Take(maxMessages)
                .Select(e => ToReceived(e, MessageState.Active, null, null))
                .ToList();
        }
    }

    public SettlementResult Complete(string lockToken)
    {
        lock (_sync)
        {
            ProcessDue();
            return TryFindLocked(lockToken, out var entry) switch
            {
                true => RemoveLocked(entry),
                false => SettlementResult.LockLost,
            };
        }
    }

    public SettlementResult Abandon(string lockToken)
    {
        lock (_sync)
        {
            ProcessDue();
            if (!TryFindLocked(lockToken, out var entry))
                return SettlementResult.LockLost;

            entry.LockToken = null;
            entry.LockedUntil = null;
            entry.State = MessageState.Active;
            ExpireReleased(entry, abandoned: true);
            return SettlementResult.Success;
        }
    }

    /// <summary>Extends the lock. Returns the new deadline, or <c>null</c> when the lock is lost.</summary>
    public DateTimeOffset? RenewLock(string lockToken)
    {
        lock (_sync)
        {
            ProcessDue();
            if (!TryFindLocked(lockToken, out var entry))
                return null;

            entry.LockedUntil = AddDuration(_time.GetUtcNow(), Options.LockDuration);
            return entry.LockedUntil;
        }
    }

    /// <summary>Hides the message from ordinary receives until retrieved by sequence number.</summary>
    public SettlementResult Defer(string lockToken)
    {
        lock (_sync)
        {
            ProcessDue();
            if (!TryFindLocked(lockToken, out var entry))
                return SettlementResult.LockLost;

            entry.LockToken = null;
            entry.LockedUntil = null;
            entry.State = MessageState.Deferred;
            ExpireReleased(entry);
            return SettlementResult.Success;
        }
    }

    /// <summary>Locks or removes a deferred message by sequence number, per the receive mode.</summary>
    public ReceivedMessage? RetrieveDeferred(long sequenceNumber, ReceiveMode mode)
    {
        lock (_sync)
        {
            ProcessDue();
            if (!_messages.TryGetValue(sequenceNumber, out var entry) || entry.State != MessageState.Deferred)
                return null;

            return Deliver(entry, mode);
        }
    }

    /// <summary>Moves a locked message to this queue's dead-letter queue with a reason.</summary>
    public SettlementResult DeadLetter(string lockToken, string reason, string? description = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(reason);
        lock (_sync)
        {
            ProcessDue();
            if (IsDeadLetterQueue)
                return SettlementResult.InvalidState;
            if (!TryFindLocked(lockToken, out var entry))
                return SettlementResult.LockLost;

            TransferToDeadLetter(entry, reason, description);
            return SettlementResult.Success;
        }
    }

    private Entry NewEntry(Message message, DateTimeOffset enqueuedAt, DateTimeOffset? scheduledFor)
    {
        var ttl = IsDeadLetterQueue ? null : message.TimeToLive;
        if (!IsDeadLetterQueue && Options.DefaultTimeToLive is TimeSpan entityTtl &&
            (ttl is null || entityTtl < ttl.Value))
            ttl = entityTtl;
        var entry = new Entry
        {
            Message = CloneMessage(message),
            SequenceNumber = ++_sequence,
            EnqueuedTime = enqueuedAt,
            ExpiresAt = ttl is TimeSpan t && t > TimeSpan.Zero ? AddDuration(enqueuedAt, t) : null,
            ScheduledFor = scheduledFor,
        };
        return entry;
    }

    /// <summary>Advances time-dependent state: activates schedules and processes expiry.</summary>
    private void ProcessDue()
    {
        _parent?.ProcessDue();
        var now = _time.GetUtcNow();
        List<(Entry Entry, string Reason, string Description)>? due = null;
        foreach (var entry in _messages.Values)
        {
            if (entry.State == MessageState.Scheduled &&
                entry.ScheduledFor is DateTimeOffset scheduledFor && scheduledFor <= now)
                entry.State = MessageState.Active;

            var lockExpired = entry.State == MessageState.Locked &&
                              entry.LockedUntil is not null && entry.LockedUntil <= now;
            if (lockExpired)
            {
                entry.LockToken = null;
                entry.LockedUntil = null;
                entry.State = MessageState.Active;
            }

            // A live lock owns the message past its TTL; expiry is applied as soon as it is released.
            if (entry.State != MessageState.Locked && entry.ExpiresAt is not null && entry.ExpiresAt <= now)
            {
                (due ??= []).Add((entry, "MessageTimeToLiveExpired", "Message TTL elapsed."));
            }
            else if (lockExpired && !IsDeadLetterQueue && entry.DeliveryCount >= Options.MaxDeliveryCount)
            {
                (due ??= []).Add((entry, "MaxDeliveryCountExceeded",
                    $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded."));
            }
        }

        if (due is null)
            return;

        foreach (var (entry, reason, description) in due)
        {
            if (!IsDeadLetterQueue && (reason != "MessageTimeToLiveExpired" || Options.DeadLetterOnExpiration))
                TransferToDeadLetter(entry, reason, description);
            else
                _messages.Remove(entry.SequenceNumber);
        }
    }

    private ReceivedMessage? ReceiveNext(ReceiveMode mode)
    {
        while (_messages.Values.FirstOrDefault(e => e.State == MessageState.Active) is { } entry)
        {
            var received = Deliver(entry, mode);
            if (received is not null)
                return received;
        }
        return null;
    }

    private ReceivedMessage? Deliver(Entry entry, ReceiveMode mode)
    {
        if (mode == ReceiveMode.ReceiveAndDelete)
        {
            _messages.Remove(entry.SequenceNumber);
            return ToReceived(entry, MessageState.Active, null, null);
        }

        entry.DeliveryCount++;
        if (!IsDeadLetterQueue && entry.DeliveryCount > Options.MaxDeliveryCount)
        {
            TransferToDeadLetter(entry, "MaxDeliveryCountExceeded",
                $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded.");
            return null;
        }

        entry.LockToken = NewToken();
        entry.LockedUntil = AddDuration(_time.GetUtcNow(), Options.LockDuration);
        entry.State = MessageState.Locked;
        return ToReceived(entry, MessageState.Locked, entry.LockToken, entry.LockedUntil);
    }

    private void ExpireReleased(Entry entry, bool abandoned = false)
    {
        if (entry.ExpiresAt is DateTimeOffset expiresAt && expiresAt <= _time.GetUtcNow())
        {
            if (!IsDeadLetterQueue && Options.DeadLetterOnExpiration)
                TransferToDeadLetter(entry, "MessageTimeToLiveExpired", "Message TTL elapsed.");
            else
                _messages.Remove(entry.SequenceNumber);
            return;
        }

        if (abandoned && !IsDeadLetterQueue && entry.DeliveryCount >= Options.MaxDeliveryCount)
            TransferToDeadLetter(entry, "MaxDeliveryCountExceeded",
                $"Maximum delivery count of {Options.MaxDeliveryCount} exceeded.");
    }

    private SettlementResult RemoveLocked(Entry entry)
    {
        _messages.Remove(entry.SequenceNumber);
        return SettlementResult.Success;
    }

    private bool TryFindLocked(string lockToken, out Entry entry)
    {
        entry = null!;
        var found = _messages.Values.FirstOrDefault(e => e.State == MessageState.Locked && e.LockToken == lockToken);
        if (found is null)
            return false;
        entry = found;
        return true;
    }

    private void TransferToDeadLetter(Entry entry, string reason, string? description)
    {
        _messages.Remove(entry.SequenceNumber);
        var dlq = DeadLetterQueue;
        entry.Message.DeadLetterReason = reason;
        entry.Message.DeadLetterDescription = description;
        entry.State = MessageState.Active;
        entry.LockToken = null;
        entry.LockedUntil = null;
        entry.DeliveryCount = 0;
        entry.ExpiresAt = null; // DLQ messages never expire
        var seq = ++dlq._sequence;
        entry.SequenceNumber = seq;
        dlq._messages[seq] = entry;
    }

    private static DateTimeOffset AddDuration(DateTimeOffset start, TimeSpan duration) =>
        duration >= DateTimeOffset.MaxValue - start ? DateTimeOffset.MaxValue : start.ToUniversalTime() + duration;

    private static ReceivedMessage ToReceived(Entry entry, MessageState state, string? lockToken, DateTimeOffset? lockedUntil) =>
        new(CloneMessage(entry.Message), entry.SequenceNumber, entry.DeliveryCount, entry.EnqueuedTime, entry.ExpiresAt, state, lockToken, lockedUntil);

    private static Message CloneMessage(Message message) => new()
    {
        Payload = message.Payload.ToArray(),
        MessageId = message.MessageId,
        ContentType = message.ContentType,
        CorrelationId = message.CorrelationId,
        Subject = message.Subject,
        PartitionKey = message.PartitionKey,
        TimeToLive = message.TimeToLive,
        UserProperties = message.UserProperties.ToDictionary(
            property => property.Key,
            property => property.Value is byte[] bytes ? bytes.ToArray() : property.Value),
        DeadLetterReason = message.DeadLetterReason,
        DeadLetterDescription = message.DeadLetterDescription,
    };

    private static string NewToken()
    {
        Span<byte> bytes = stackalloc byte[16];
        RandomNumberGenerator.Fill(bytes);
        return Convert.ToHexString(bytes);
    }
}
