using Microsoft.Azure.Amqp;
using ServiceBusLite.Broker;

namespace ServiceBusLite.Native.Routing;

internal sealed partial class NativeRouting
{
    private static readonly TimeSpan MaxTopicTimerDelay = TimeSpan.FromDays(20);
    private static readonly TimeSpan FailedTopicPublishRetry = TimeSpan.FromMilliseconds(50);
    private readonly Lock _schedulerSync = new();
    private ITimer? _topicScheduler;
    private volatile bool _started;

    internal bool IsStarted => _started;

    internal void Start()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_started)
        {
            return;
        }

        DrainPendingForwarding();
        _started = true;
        lock (_schedulerSync)
        {
            _topicScheduler = _time.CreateTimer(
                PublishScheduled,
                null,
                Timeout.InfiniteTimeSpan,
                Timeout.InfiniteTimeSpan);
        }

        RescheduleTopicScheduler();
    }

    /// <summary>Activates due scheduled topic publications immediately.</summary>
    internal void PublishDue()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var topics = _topics;
        foreach (NativeTopicRuntime topic in topics.Values)
        {
            topic.Publisher.PublishDue();
        }

        if (_started)
        {
            RescheduleTopicScheduler();
        }
    }

    /// <summary>Deterministic time advance hook matching the managed host contract.</summary>
    internal void AdvanceTime() => PublishDue();

    internal DateTimeOffset? GetNextScheduledDue()
    {
        DateTimeOffset earliest = DateTimeOffset.MaxValue;
        foreach (NativeTopicRuntime topic in _topics.Values)
        {
            var (hasScheduled, nextDue) = topic.Scheduled.GetScheduledState();
            if (hasScheduled && nextDue < earliest)
            {
                earliest = nextDue;
            }
        }

        return earliest == DateTimeOffset.MaxValue ? null : earliest;
    }

    private void StopSchedulerLocked()
    {
        lock (_schedulerSync)
        {
            ITimer? scheduler = _topicScheduler;
            _topicScheduler = null;
            scheduler?.Dispose();
        }
    }

    internal void RescheduleTopicScheduler()
    {
        if (!_started || _disposed)
        {
            return;
        }

        // Serialize the snapshot scan with the timer update so a stale scan cannot
        // overwrite a timer armed from newer state. The scheduler lock stays a leaf
        // lock; no queue, topic or topology lock is taken while it is held.
        lock (_schedulerSync)
        {
            if (!_started || _disposed)
            {
                return;
            }

            var topics = _topics;
            DateTimeOffset earliest = DateTimeOffset.MaxValue;
            foreach (NativeTopicRuntime topic in topics.Values)
            {
                var (hasScheduled, nextDue) = topic.Scheduled.GetScheduledState();
                if (hasScheduled && nextDue < earliest)
                {
                    earliest = nextDue;
                }
            }

            TimeSpan delay = Timeout.InfiniteTimeSpan;
            if (earliest != DateTimeOffset.MaxValue)
            {
                TimeSpan wait = earliest - _time.GetUtcNow();
                if (wait < TimeSpan.Zero)
                {
                    wait = TimeSpan.Zero;
                }
                else if (wait > MaxTopicTimerDelay)
                {
                    wait = MaxTopicTimerDelay;
                }

                delay = wait;
            }

            SetTopicTimerLocked(delay);
        }
    }

    private void RescheduleTopicSchedulerWithRetry(HashSet<NativeTopicRuntime> failedTopics)
    {
        if (!_started || _disposed)
        {
            return;
        }

        lock (_schedulerSync)
        {
            if (!_started || _disposed)
            {
                return;
            }

            var topics = _topics;
            DateTimeOffset earliestOther = DateTimeOffset.MaxValue;
            foreach (NativeTopicRuntime topic in topics.Values)
            {
                if (failedTopics.Contains(topic))
                {
                    continue;
                }

                var (hasScheduled, nextDue) = topic.Scheduled.GetScheduledState();
                if (hasScheduled && nextDue < earliestOther)
                {
                    earliestOther = nextDue;
                }
            }

            TimeSpan delay = FailedTopicPublishRetry;
            if (earliestOther != DateTimeOffset.MaxValue)
            {
                TimeSpan wait = earliestOther - _time.GetUtcNow();
                if (wait < TimeSpan.Zero)
                {
                    wait = TimeSpan.Zero;
                }

                if (wait < delay)
                {
                    delay = wait;
                }
            }

            SetTopicTimerLocked(delay);
        }
    }

    private void SetTopicTimerLocked(TimeSpan delay)
    {
        if (_topicScheduler is null || !_started || _disposed)
        {
            return;
        }

        try
        {
            _topicScheduler.Change(delay, Timeout.InfiniteTimeSpan);
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private void PublishScheduled(object? state)
    {
        if (!_started || _disposed)
        {
            return;
        }

        DateTimeOffset now = _time.GetUtcNow();
        HashSet<NativeTopicRuntime>? failedTopics = null;
        var topics = _topics;
        foreach (NativeTopicRuntime topic in topics.Values)
        {
            var (hasScheduled, nextDue) = topic.Scheduled.GetScheduledState();
            if (!hasScheduled || nextDue > now)
            {
                continue;
            }

            try
            {
                if (!topic.Publisher.TryPublishDue())
                {
                    (failedTopics ??= []).Add(topic);
                }
            }
            catch (Exception ex) when (ex is Microsoft.Data.Sqlite.SqliteException or AmqpException or
                InvalidDataException or ArgumentException or InvalidOperationException or ObjectDisposedException)
            {
                // Leave the scheduled row in place for retry after a failed publish.
                (failedTopics ??= []).Add(topic);
            }
        }

        if (failedTopics is not null)
        {
            RescheduleTopicSchedulerWithRetry(failedTopics);
        }
        else
        {
            RescheduleTopicScheduler();
        }
    }
}
