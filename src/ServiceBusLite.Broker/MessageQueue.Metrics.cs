namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    // Observe committed state without activating schedules, expiring locks or reading payloads.
    internal (int Main, int Dead, QueueCounts? States) MetricDepth(ref int budget, QueueCounts? cached)
    {
        lock (_sync)
        {
            var main = _messages.Count;
            var dead = _deadLetterQueue?._messages.Count ?? 0;
            if (TopicName is not null)
                return (main, dead, new(0, 0, 0, main));
            if (cached?.Total == main)
                return (main, dead, cached);
            if (main > budget)
                return (main, dead, null);

            budget -= main;
            int active = 0, locked = 0, deferred = 0, scheduled = 0;
            foreach (var entry in _messages.Values)
                switch (entry.State)
                {
                    case MessageState.Active: active++; break;
                    case MessageState.Locked: locked++; break;
                    case MessageState.Deferred: deferred++; break;
                    case MessageState.Scheduled: scheduled++; break;
                }
            return (main, dead, new(active, locked, deferred, scheduled));
        }
    }
}
