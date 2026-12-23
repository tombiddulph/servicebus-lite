namespace ServiceBusLite.Broker;

internal enum RedriveStatus { Committed, Conflict, NoMatch, Unsupported }

public sealed partial class MessageQueue
{
    internal (RedriveStatus Status, long[] Sequences) Redrive(long sequenceNumber,
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> batch,
        RemovalPreview.Candidate? reviewed = null)
    {
        // Moves only commit atomically into queues backed by this queue's store.
        if (batch.Any(item => item.Queue._store != _store ||
            item.ScheduledFor.HasValue || item.Queue.IsDeadLetterQueue))
        {
            return (RedriveStatus.Unsupported, []);
        }

        // A topic publication marker records diagnostics but creates no delivery.
        if (batch.All(item => item.Message.PublishTopic is not null))
        {
            return (RedriveStatus.NoMatch, []);
        }

        var (scope, expanded) = LockAndExpand(batch, [this]);
        using (scope)
        {
            lock (_sync)
            {
                if (_disposed || _parent?._disposed == true || !_messages.TryGetValue(sequenceNumber, out var entry) ||
                    entry.State != MessageState.Active || entry.ExpiresAt <= _time.GetUtcNow() ||
                    reviewed is { } item && (item.Sequence != sequenceNumber || item.DeliveryCount != entry.DeliveryCount ||
                        !item.Identity.TryGetTarget(out var original) || original != entry.Message))
                {
                    return (RedriveStatus.Conflict, []);
                }

                return (RedriveStatus.Committed, EnqueueBatchLocked(batch, expanded, this, entry));
            }
        }
    }
}
