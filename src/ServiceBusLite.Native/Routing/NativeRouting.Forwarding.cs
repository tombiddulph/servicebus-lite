using Microsoft.Azure.Amqp;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transport;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Routing;

internal sealed partial class NativeRouting
{
    /// <summary>
    /// Attaches the native forwarding delegates to a queue created by the queue
    /// lifecycle host. Queue metadata events and registration stay owned by the caller.
    /// </summary>
    internal void ConfigureQueueForwarding(MessageQueue queue)
    {
        ArgumentNullException.ThrowIfNull(queue);
        queue.Forwarder = ForwardQueueMessage;
        queue.DeadLetterForwarder = TryForwardDeadLetter;
    }

    /// <summary>
    /// Applies updated queue options while locking the old and new forwarding
    /// closures, then drains the backlog when ForwardTo changed.
    /// </summary>
    internal void UpdateQueueOptions(MessageQueue queue, QueueOptions options)
    {
        ArgumentNullException.ThrowIfNull(queue);
        ArgumentNullException.ThrowIfNull(options);
        using QueueLockScope scope = LockForwardingClosure(
            [(queue, queue.Options), (queue, options)]);
        UpdateQueueOptionsLocked(queue, options);
        _metadata.ConfigureActivity(queue, queue.Name);
    }

    /// <summary>Drains messages already stored in a queue to its ForwardTo target.</summary>
    internal void DrainQueueForwarding(MessageQueue queue)
    {
        ArgumentNullException.ThrowIfNull(queue);
        using QueueLockScope scope = LockForwardingClosure(queue);
        DrainForwardingSafely(queue);
    }

    internal void DrainPendingForwarding()
    {
        var queues = new List<MessageQueue>();
        foreach (NativeTopicRuntime topic in _topics.Values.ToArray())
        {
            queues.AddRange(topic.Subscriptions.Values);
        }

        DrainPendingForwarding(queues);
    }

    internal void DrainPendingForwarding(IEnumerable<MessageQueue> queues)
    {
        ArgumentNullException.ThrowIfNull(queues);
        var seen = new HashSet<MessageQueue>(ReferenceEqualityComparer.Instance);
        foreach (MessageQueue queue in queues.ToArray())
        {
            if (!seen.Add(queue) || queue.IsDeadLetterQueue || string.IsNullOrEmpty(queue.Options.ForwardTo))
            {
                continue;
            }

            using QueueLockScope scope = LockForwardingClosure(queue);
            DrainForwardingSafely(queue);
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

    internal IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> ForwardQueueMessage(
        MessageQueue source,
        BrokerMessage message,
        DateTimeOffset? scheduledFor,
        HashSet<string> path)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(path);
        string? target = source.Options.ForwardTo;
        if (string.IsNullOrEmpty(target))
        {
            return [(source, message, scheduledFor)];
        }

        if (source.FlowTracker is { } tracker)
        {
            if (message.FlowId is not { } flowId)
            {
                flowId = MessageFlowTracker.NewFlowId();
                message.FlowId = flowId;
            }

            Guid branchId = message.BranchId ??= flowId;
            string? targetTopic = _topics.ContainsKey(target) ? target : null;
            tracker.Record(new Broker.Diagnostics.MessageFlowRecord(
                flowId,
                Broker.Diagnostics.MessageFlowStepKind.Forwarded,
                message.MessageId,
                message.CorrelationId,
                source.Name,
                target,
                targetTopic,
                null,
                null,
                null,
                null,
                null,
                null,
                BranchId: branchId,
                Subject: message.Subject));
        }

        BrokerMessage forwardedMessage = message.WithForwardingSource(source);
        DiagnosticMessage? stepIdentity = null;
        if (source.History is not null)
        {
            DiagnosticMessage? prior = FindLastStepIdentity(message.ForwardHops);
            stepIdentity = prior is not null
                ? MessageQueue.CreateDiagnosticChild(prior, message)
                : message.DiagnosticParent is { } parent
                    ? MessageQueue.CreateDiagnosticChild(parent, message)
                    : message.DiagnosticIdentity ?? MessageQueue.CreateDiagnosticMessage(message);
        }

        var hop = new DiagnosticForwardHop(
            source.Name,
            target,
            CopyRule: message.CopyRule,
            IsDeadLetter: false,
            StepIdentity: stepIdentity,
            History: source.History);
        forwardedMessage = forwardedMessage.WithForwardHop(hop, message.DiagnosticParent);

        return ResolveForwarding(forwardedMessage, scheduledFor, target, path);
    }

    internal static DiagnosticMessage? FindLastStepIdentity(IReadOnlyList<DiagnosticForwardHop> hops)
    {
        for (int index = hops.Count - 1; index >= 0; index--)
        {
            if (hops[index].StepIdentity is { } identity)
            {
                return identity;
            }
        }

        return null;
    }

    internal IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> TryForwardDeadLetter(
        MessageQueue source,
        BrokerMessage message,
        string reason,
        string? description,
        HashSet<string> path)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(path);
        string? target = source.Options.ForwardDeadLetteredMessagesTo;
        if (string.IsNullOrEmpty(target))
        {
            return [];
        }

        try
        {
            byte[] annotatedPayload = AmqpMessageCodec.SetMessageAnnotation(
                message.PayloadMemory,
                AmqpMessageCodec.DeadLetterSourceAnnotation,
                source.Name);
            DiagnosticMessage? sourceIdentity = source.History is not null
                ? message.DiagnosticIdentity ?? MessageQueue.CreateDiagnosticMessage(message)
                : null;
            IReadOnlyList<DiagnosticForwardHop> deadLetterHops =
                [new DiagnosticForwardHop(source.Name, target, IsDeadLetter: true, StepIdentity: sourceIdentity, History: source.History)];
            var copy = new BrokerMessage
            {
                PayloadMemory = annotatedPayload,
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
                DiagnosticParent = sourceIdentity,
                ForwardHops = deadLetterHops,
                DeadLetterReason = reason,
                DeadLetterDescription = description,
                FlowId = message.FlowId,
                FlowStarted = message.FlowStarted,
                BranchId = message.BranchId
            };
            IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> targets =
                ResolveForwarding(copy, null, target, path);
            return targets.Any(item => item.Message.PublishTopic is null) ? targets : [];
        }
        catch (Exception ex) when (ex is AmqpException or InvalidOperationException or ArgumentException or InvalidDataException)
        {
            // Keep the original dead letter when a forwarding target cannot accept it.
            return [];
        }
    }

    private IReadOnlyList<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> ResolveForwarding(
        BrokerMessage message,
        DateTimeOffset? scheduledFor,
        string target,
        HashSet<string> path)
    {
        var topics = _topics;
        Dictionary<string, NativeEntityBinding> bindings = SnapshotBindings();
        if (bindings.TryGetValue(target, out NativeEntityBinding? binding) &&
            binding.RootQueue.TopicName is null &&
            binding.AllowSend &&
            !binding.IsDeadLetter)
        {
            if (!_registry.IsCurrent(binding))
            {
                throw new InvalidOperationException($"Forwarding target '{target}' is no longer available.");
            }

            MessageQueue queue = binding.RootQueue;
            if (!path.Add("queue:" + queue.Name))
            {
                throw new InvalidOperationException($"Forwarding cycle detected at '{queue.Name}'.");
            }

            if (!queue.CanSend)
            {
                throw DisabledException();
            }

            if (queue.RequiresSession && string.IsNullOrWhiteSpace(message.SessionId))
            {
                throw new InvalidOperationException(
                    $"Forwarding to session-enabled queue '{queue.Name}' requires a SessionId.");
            }

            BrokerMessage checkedMessage = queue.AppendDuplicateCheck(message);
            if (!string.IsNullOrEmpty(queue.Options.ForwardTo))
            {
                if (queue.Forwarder is not { } forwarder)
                {
                    throw new InvalidOperationException(
                        $"Queue '{queue.Name}' has forwarding enabled but no local router is available.");
                }

                return forwarder(queue, checkedMessage, scheduledFor, path);
            }

            return [(queue, checkedMessage, scheduledFor)];
        }

        if (topics.TryGetValue(target, out NativeTopicRuntime? topic))
        {
            string topicKey = "topic:" + topic.Name;
            if (!path.Add(topicKey))
            {
                throw new InvalidOperationException($"Forwarding cycle detected at topic '{topic.Name}'.");
            }

            if (!topic.Scheduled.CanSend)
            {
                throw DisabledException();
            }

            var prepared = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>();
            topic.Publisher.PrepareForwarded(message, scheduledFor, prepared);
            var result = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>(
                prepared.Count);
            foreach (var item in prepared)
            {
                if (item.Message.PublishTopic is not null)
                {
                    result.Add(item);
                    continue;
                }

                if (!string.IsNullOrEmpty(item.Queue.Options.ForwardTo))
                {
                    // Siblings inherit the same ancestors but may visit the same downstream entities.
                    var branch = new HashSet<string>(path, path.Comparer);
                    if (!branch.Add("queue:" + item.Queue.Name))
                    {
                        throw new InvalidOperationException($"Forwarding cycle detected at '{item.Queue.Name}'.");
                    }

                    if (item.Queue.Forwarder is not { } forwarder)
                    {
                        throw new InvalidOperationException(
                            $"Queue '{item.Queue.Name}' has forwarding enabled but no local router is available.");
                    }

                    result.AddRange(forwarder(item.Queue, item.Message, item.ScheduledFor, branch));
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

    internal void ExpandTransactionForwardingTargets(HashSet<MessageQueue> roots)
    {
        ArgumentNullException.ThrowIfNull(roots);
        var seen = new HashSet<MessageQueue>();
        while (true)
        {
            MessageQueue[] pending = [.. roots.Where(queue => !seen.Contains(queue))];
            if (pending.Length == 0)
            {
                return;
            }

            foreach (MessageQueue queue in pending)
            {
                if (!seen.Add(queue))
                {
                    continue;
                }

                queue.CollectTransactionTargets(roots);
                if (!string.IsNullOrEmpty(queue.Options.ForwardTo))
                {
                    CollectForwardingQueues(
                        queue.Options.ForwardTo,
                        [with(StringComparer.OrdinalIgnoreCase)],
                        roots);
                }

                if (!string.IsNullOrEmpty(queue.Options.ForwardDeadLetteredMessagesTo))
                {
                    CollectForwardingQueues(
                        queue.Options.ForwardDeadLetteredMessagesTo,
                        [with(StringComparer.OrdinalIgnoreCase)],
                        roots);
                }
            }
        }
    }

    private void CollectForwardingQueues(string target, HashSet<string> path, HashSet<MessageQueue> queues)
    {
        Dictionary<string, NativeEntityBinding> bindings = SnapshotBindings();
        var topics = _topics;
        if (bindings.TryGetValue(target, out NativeEntityBinding? binding) &&
            binding.RootQueue.TopicName is null)
        {
            if (binding.AllowSend && !binding.IsDeadLetter)
            {
                MessageQueue queue = binding.RootQueue;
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
            }

            return;
        }

        if (topics.TryGetValue(target, out NativeTopicRuntime? topic))
        {
            if (!path.Add("topic:" + topic.Configuration.Name))
            {
                return;
            }

            queues.Add(topic.Scheduled);
            foreach (MessageQueue subscription in topic.Subscriptions.Values)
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

    internal QueueLockScope LockForwardingClosure(MessageQueue root)
    {
        ArgumentNullException.ThrowIfNull(root);
        if (!root.RequiresForwardingClosure)
        {
            QueueLockScope scope = MessageQueue.AcquireLock(root);
            if (!root.RequiresForwardingClosure)
            {
                return scope;
            }

            scope.Dispose();
        }

        return LockForwardingClosure([(root, null)]);
    }

    internal QueueLockScope LockForwardingClosure(
        IEnumerable<(MessageQueue Queue, QueueOptions? Override)> roots)
    {
        ArgumentNullException.ThrowIfNull(roots);
        var rootList = roots.ToArray();
        while (true)
        {
            HashSet<MessageQueue> preview = CollectForwardingClosure(rootList);
            QueueLockScope scope = MessageQueue.AcquireLocks(preview);
            try
            {
                HashSet<MessageQueue> verified = CollectForwardingClosure(rootList);
                if (verified.All(scope.Contains))
                {
                    return scope;
                }
            }
            catch
            {
                scope.Dispose();
                throw;
            }

            scope.Dispose();
        }
    }

    private HashSet<MessageQueue> CollectForwardingClosure(
        IEnumerable<(MessageQueue Queue, QueueOptions? Override)> roots)
    {
        var closure = new HashSet<MessageQueue>(ReferenceEqualityComparer.Instance);
        var pending = new Stack<(MessageQueue Queue, QueueOptions? Override)>();
        foreach ((MessageQueue queue, QueueOptions? overridden) in roots)
        {
            pending.Push((queue, overridden));
        }

        var seen = new HashSet<MessageQueue>(ReferenceEqualityComparer.Instance);
        Dictionary<string, NativeEntityBinding> bindings = SnapshotBindings();
        var topics = _topics;
        while (pending.Count > 0)
        {
            (MessageQueue queue, QueueOptions? overridden) = pending.Pop();
            MessageQueue family = queue.RootQueue;
            if (!seen.Add(family))
            {
                continue;
            }

            closure.Add(family);
            QueueOptions options = overridden ?? family.Options;
            EnqueueTarget(options.ForwardTo);
            EnqueueTarget(options.ForwardDeadLetteredMessagesTo);
        }

        return closure;

        void EnqueueTarget(string? target)
        {
            if (string.IsNullOrEmpty(target))
            {
                return;
            }

            if (bindings.TryGetValue(target, out NativeEntityBinding? binding) &&
                binding.RootQueue.TopicName is null)
            {
                if (binding.AllowSend && !binding.IsDeadLetter)
                {
                    pending.Push((binding.RootQueue, null));
                }

                return;
            }

            if (topics.TryGetValue(target, out NativeTopicRuntime? topic))
            {
                pending.Push((topic.Scheduled, null));
                foreach (MessageQueue subscription in topic.Subscriptions.Values)
                {
                    pending.Push((subscription, null));
                }
            }
        }
    }

    private Dictionary<string, NativeEntityBinding> SnapshotBindings()
    {
        var result = new Dictionary<string, NativeEntityBinding>(StringComparer.OrdinalIgnoreCase);
        foreach (NativeEntityBinding binding in _registry.Snapshot())
        {
            result[binding.EntityName] = binding;
        }

        return result;
    }
}
