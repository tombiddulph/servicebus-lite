namespace ServiceBusLite.Broker;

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

    internal static QueueOptions Validate(QueueOptions options)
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
}

internal delegate IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> ForwardingRouter(
    MessageQueue source, Message message, DateTimeOffset? scheduledFor, HashSet<string> path);

internal delegate IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> DeadLetterForwardingRouter(
    MessageQueue source, Message message, string reason, string? description, HashSet<string> path);

/// <summary>An exclusive session lease held by one receiver link.</summary>
public sealed record SessionAcquisition(string SessionId, DateTimeOffset LockedUntil);
