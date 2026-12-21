namespace ServiceBusLite.Broker;

internal enum RedriveStatus { Committed, Conflict, NoMatch, Unsupported }

public sealed partial class MessageQueue
{
    internal (RedriveStatus Status, long[] Sequences) Redrive(long sequenceNumber,
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> batch)
    {
        lock (_sync)
        {
            // EnqueueBatch can fall back to individual sends for independent in-memory queues.
            if (batch.Any(item => item.Queue._sync != _sync || item.Queue._store != _store ||
                item.ScheduledFor.HasValue || item.Queue.IsDeadLetterQueue))
                return (RedriveStatus.Unsupported, []);

            // A topic publication marker records diagnostics but creates no delivery.
            if (batch.All(item => item.Message.PublishTopic is not null))
                return (RedriveStatus.NoMatch, []);

            if (_disposed || _parent?._disposed == true || !_messages.TryGetValue(sequenceNumber, out var entry) ||
                entry.State != MessageState.Active || entry.ExpiresAt <= _time.GetUtcNow())
                return (RedriveStatus.Conflict, []);

            return (RedriveStatus.Committed, EnqueueBatch(batch, this, entry));
        }
    }
}
