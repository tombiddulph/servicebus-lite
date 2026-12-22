namespace ServiceBusLite.Broker;

public sealed partial class MessageQueue
{
    // Observe committed state without activating schedules, expiring locks or reading payloads.
    internal (int Main, int Dead, QueueCounts States) MetricDepth()
    {
        lock (_sync)
        {
            var main = _messages.Count;
            var dead = _deadLetterQueue?._messages.Count ?? 0;
            return (main, dead, TopicName is not null ? new(0, 0, 0, main) : Counts());
        }
    }
}
