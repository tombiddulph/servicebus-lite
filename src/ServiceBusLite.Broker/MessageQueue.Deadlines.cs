namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    internal (int General, int Scheduled) DeadlineCounts
    {
        get
        {
            lock (_sync)
            {
                return (_deadlines.Count, _scheduledDeadlines.Count);
            }
        }
    }

    // Allow 64 records of slack for small queues. Above that, rebuild only when
    // at least half the heap is stale, amortizing the walk over previous changes.
    private const int DeadlineSlack = 64;

    private void CompactDeadlines()
    {
        // At most one expiry per message, one lock per locked message and one lease per session.
        long bound = (long)_messages.Count + _lockedByToken.Count + _sessions.Count;
        if (bound == 0)
        {
            _deadlines.Clear();
        }
        else if (_deadlines.Count > 2 * bound + DeadlineSlack)
        {
            RebuildDeadlines(includeScheduled: false);
        }
    }

    private void CompactScheduledDeadlines()
    {
        int scheduled = _stateCounts[(int)MessageState.Scheduled];
        if (scheduled == 0)
        {
            _scheduledDeadlines.Clear();
        }
        else if (_scheduledDeadlines.Count > 2L * scheduled + DeadlineSlack)
        {
            // PublishDue may already have claimed a batch outside the lock.
            // Only retain outstanding records; rebuilding from messages would reissue that batch.
            var live = new List<(long, DateTimeOffset)>(scheduled);
            foreach (var (sequence, due) in _scheduledDeadlines.UnorderedItems)
            {
                if (
                    _messages.TryGetValue(sequence, out var entry)
                    && entry.State == MessageState.Scheduled
                    && entry.ScheduledFor == due
                )
                {
                    live.Add((sequence, due));
                }
            }
            _scheduledDeadlines.Clear();
            _scheduledDeadlines.EnqueueRange(live);
        }
    }
}
