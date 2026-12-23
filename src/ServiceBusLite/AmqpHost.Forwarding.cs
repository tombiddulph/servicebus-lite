using ServiceBusLite.Broker;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private void ExpandTransactionForwardingTargets(HashSet<MessageQueue> roots)
    {
        var seen = new HashSet<MessageQueue>();
        while (true)
        {
            var pending = roots.Where(queue => !seen.Contains(queue)).ToArray();
            if (pending.Length == 0)
            {
                return;
            }

            foreach (var queue in pending)
            {
                if (!seen.Add(queue))
                {
                    continue;
                }

                queue.CollectTransactionTargets(roots);
                if (!string.IsNullOrEmpty(queue.Options.ForwardTo))
                {
                    CollectForwardingQueues(queue.Options.ForwardTo, [with(StringComparer.OrdinalIgnoreCase)], roots);
                }

                if (!string.IsNullOrEmpty(queue.Options.ForwardDeadLetteredMessagesTo))
                {
                    CollectForwardingQueues(queue.Options.ForwardDeadLetteredMessagesTo,
                        [with(StringComparer.OrdinalIgnoreCase)], roots);
                }
            }
        }
    }

    private void CollectForwardingQueues(string target, HashSet<string> path, HashSet<MessageQueue> queues)
    {
        var queueSnapshot = _queues;
        var topicSnapshot = _topics;
        if (queueSnapshot.TryGetValue(target, out var endpoint) && endpoint.AllowSend)
        {
            var queue = endpoint.Queue;
            if (!path.Add("queue:" + queue.Name))
            {
                return;
            }

            queues.Add(queue);
            if (!string.IsNullOrEmpty(queue.Options.ForwardTo))
            {
                CollectForwardingQueues(queue.Options.ForwardTo, path, queues);
            }

            if (!string.IsNullOrEmpty(queue.Options.ForwardDeadLetteredMessagesTo))
            {
                CollectForwardingQueues(queue.Options.ForwardDeadLetteredMessagesTo, path, queues);
            }

            return;
        }

        if (topicSnapshot.TryGetValue(target, out var topic))
        {
            if (!path.Add("topic:" + topic.Configuration.Name))
            {
                return;
            }

            queues.Add(topic.Scheduled);
            foreach (var subscription in topic.Subscriptions.Values)
            {
                queues.Add(subscription);
                if (!string.IsNullOrEmpty(subscription.Options.ForwardTo))
                {
                    CollectForwardingQueues(subscription.Options.ForwardTo, path, queues);
                }

                if (!string.IsNullOrEmpty(subscription.Options.ForwardDeadLetteredMessagesTo))
                {
                    CollectForwardingQueues(subscription.Options.ForwardDeadLetteredMessagesTo, path, queues);
                }
            }
        }
    }

    private void DrainPendingForwarding()
    {
        var queues = _queues;
        foreach (var endpoint in queues.Values.ToArray())
        {
            if (!string.IsNullOrEmpty(endpoint.Queue.Options.ForwardTo))
            {
                using var queueScope = LockForwardingClosure(endpoint.Queue);
                DrainForwardingSafely(endpoint.Queue);
            }
        }
    }

    private static void DrainForwardingSafely(MessageQueue queue)
    {
        try
        {
            queue.DrainForwarding();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            Console.Error.WriteLine(
                $"Queue '{queue.Name}' could not move all existing messages to its forwarding target; remaining messages stay in the source.");
        }
    }

    private IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> ForwardQueueMessage(
        MessageQueue source, BrokerMessage message, DateTimeOffset? scheduledFor, HashSet<string> path)
    {
        var target = source.Options.ForwardTo;
        if (string.IsNullOrEmpty(target))
        {
            return [(source, message, scheduledFor)];
        }

        return ResolveForwarding(message, scheduledFor, target, path);
    }

    private IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> TryForwardDeadLetter(
        MessageQueue source, BrokerMessage message, string reason, string? description, HashSet<string> path)
    {
        var target = source.Options.ForwardDeadLetteredMessagesTo;
        if (string.IsNullOrEmpty(target))
        {
            return [];
        }

        try
        {
            var copy = new BrokerMessage
            {
                PayloadMemory = message.PayloadMemory,
                MessageId = message.MessageId,
                ContentType = message.ContentType,
                CorrelationId = message.CorrelationId,
                Subject = message.Subject,
                PartitionKey = message.PartitionKey,
                SessionId = message.SessionId,
                TimeToLive = message.TimeToLive,
                UserProperties = message.UserProperties.ToDictionary(
                    property => property.Key,
                    property => property.Value is byte[] bytes ? bytes.ToArray() : property.Value),
                DiagnosticBody = message.DiagnosticBody,
                DeadLetterReason = reason,
                DeadLetterDescription = description
            };
            var targets = ResolveForwarding(copy, null, target, path);
            return targets.Any(item => item.Message.PublishTopic is null) ? targets : [];
        }
        catch (Exception ex) when (ex is Amqp.AmqpException or InvalidOperationException or ArgumentException or InvalidDataException)
        {
            // Keep the original dead letter when a forwarding target cannot accept it.
            return [];
        }
    }

    private IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> ResolveForwarding(
        BrokerMessage message, DateTimeOffset? scheduledFor, string target, HashSet<string> path)
    {
        var queueSnapshot = _queues;
        var topicSnapshot = _topics;
        if (queueSnapshot.TryGetValue(target, out var endpoint) && endpoint.AllowSend)
        {
            if (endpoint.Deleted)
            {
                throw new InvalidOperationException($"Forwarding target '{target}' is no longer available.");
            }

            var queue = endpoint.Queue;
            if (!path.Add("queue:" + queue.Name))
            {
                throw new InvalidOperationException($"Forwarding cycle detected at '{queue.Name}'.");
            }

            if (!queue.CanSend)
            {
                throw new Amqp.AmqpException(DisabledError());
            }

            if (queue.RequiresSession && string.IsNullOrWhiteSpace(message.SessionId))
            {
                throw new InvalidOperationException(
                    $"Forwarding to session-enabled queue '{queue.Name}' requires a SessionId.");
            }

            var checkedMessage = queue.AppendDuplicateCheck(message);
            if (!string.IsNullOrEmpty(queue.Options.ForwardTo))
            {
                if (queue.Forwarder is not { } forwarder)
                {
                    throw new InvalidOperationException($"Queue '{queue.Name}' has forwarding enabled but no local router is available.");
                }

                return forwarder(queue, checkedMessage, scheduledFor, path);
            }
            return [(queue, checkedMessage, scheduledFor)];
        }

        if (topicSnapshot.TryGetValue(target, out var topic))
        {
            var topicKey = "topic:" + topic.Configuration.Name;
            if (!path.Add(topicKey))
            {
                throw new InvalidOperationException($"Forwarding cycle detected at topic '{topic.Configuration.Name}'.");
            }

            if (!topic.Scheduled.CanSend)
            {
                throw new Amqp.AmqpException(DisabledError());
            }

            var prepared = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>();
            topic.Publisher.PrepareForwarded(message, scheduledFor, prepared);
            var result = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>(prepared.Count);
            foreach (var item in prepared)
            {
                if (item.Message.PublishTopic is not null)
                {
                    result.Add(item);
                    continue;
                }
                if (!string.IsNullOrEmpty(item.Queue.Options.ForwardTo))
                {
                    if (!path.Add("queue:" + item.Queue.Name))
                    {
                        throw new InvalidOperationException($"Forwarding cycle detected at '{item.Queue.Name}'.");
                    }

                    if (item.Queue.Forwarder is not { } forwarder)
                    {
                        throw new InvalidOperationException(
                            $"Queue '{item.Queue.Name}' has forwarding enabled but no local router is available.");
                    }

                    result.AddRange(forwarder(item.Queue, item.Message, item.ScheduledFor, path));
                }
                else
                {
                    result.Add(item);
                }
            }
            return result;
        }

        throw new InvalidOperationException($"Forwarding target '{target}' was not found in this namespace.");
    }
}
