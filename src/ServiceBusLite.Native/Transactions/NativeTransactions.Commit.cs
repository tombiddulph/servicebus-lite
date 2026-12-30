using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Transport;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Transactions;

internal sealed partial class NativeTransactions
{
    private void CommitTransactionLocked(TransactionState transaction)
    {
        foreach (StagedSend send in transaction.Sends)
        {
            if (send.Owner is { } owner)
            {
                if (owner.IsDeadLetter ||
                    (_options.Registry is { } registry && !registry.IsCurrent(owner)))
                {
                    throw new AmqpException(new Error
                    {
                        Condition = AmqpErrorCode.NotFound,
                        Description = $"The messaging entity '{owner.EntityName}' could not be found.",
                    });
                }

                if (!owner.CanSend || !owner.Queue.CanSend)
                {
                    throw new AmqpException(DisabledError());
                }
            }

            if (send.ValidateAtCommit?.Invoke() is { } validationError)
            {
                throw new AmqpException(validationError);
            }
        }

        var seedRoots = new HashSet<MessageQueue>();
        foreach (StagedSend send in transaction.Sends)
        {
            foreach (MessageQueue source in send.SourceQueues)
            {
                source.CollectTransactionTargets(seedRoots);
            }

            foreach (NativeTransactionSend item in send.Batch)
            {
                item.Queue.CollectTransactionTargets(seedRoots);
                for (var hop = item.Message.ForwardedThrough; hop is not null; hop = hop.Previous)
                {
                    hop.Queue.CollectTransactionTargets(seedRoots);
                }
            }
        }

        foreach (StagedSettlement settlement in transaction.Settlements)
        {
            settlement.Queue.CollectTransactionTargets(seedRoots);
        }

        HashSet<MessageQueue> roots;
        HashSet<MessageQueue> targets;
        QueueLockScope queueScope;
        while (true)
        {
            var candidateRoots = new HashSet<MessageQueue>(seedRoots);
            ExpandForwardingTargets(candidateRoots);

            var candidateTargets = new HashSet<MessageQueue>();
            foreach (MessageQueue queue in candidateRoots)
            {
                queue.CollectTransactionTargets(candidateTargets);
            }

            QueueLockScope scope = MessageQueue.AcquireLocks(candidateTargets);
            try
            {
                var verifiedRoots = new HashSet<MessageQueue>(seedRoots);
                ExpandForwardingTargets(verifiedRoots);

                var verifiedTargets = new HashSet<MessageQueue>();
                foreach (MessageQueue queue in verifiedRoots)
                {
                    queue.CollectTransactionTargets(verifiedTargets);
                }

                if (verifiedTargets.All(scope.Contains))
                {
                    roots = verifiedRoots;
                    targets = verifiedTargets;
                    queueScope = scope;
                    break;
                }
            }
            catch
            {
                scope.Dispose();
                throw;
            }

            scope.Dispose();
        }

        using (queueScope)
        {
            foreach (MessageQueue queue in roots)
            {
                queue.PrepareTransaction();
            }

            // Re-collect targets after PrepareTransaction so any DeadLetterQueue lazily created
            // during due processing is included in the checkpoint set (it shares the parent's lock).
            foreach (MessageQueue queue in roots)
            {
                queue.CollectTransactionTargets(targets);
            }

            // Validate every settlement (including active session locks) after processing
            // due expiries and before capturing checkpoints or opening a SQLite transaction.
            foreach (StagedSettlement settlement in transaction.Settlements)
            {
                ValidateSettlementLock(
                    settlement.Queue, settlement.LockToken, settlement.SessionId, settlement.SessionOwner);
            }

            var checkpoints = new MessageQueue.TransactionCheckpoint[targets.Count];
            int checkpointCount = 0;
            try
            {
                foreach (MessageQueue queue in targets)
                {
                    checkpoints[checkpointCount++] = queue.CaptureTransactionCheckpoint();
                }

                void Apply()
                {
                    // Apply sends before settlements so any later failure restores the
                    // checkpoints, duplicate history and SQLite transaction together.
                    foreach (StagedSend send in transaction.Sends)
                    {
                        var batch = new (MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)[send.Batch.Count];
                        for (int index = 0; index < send.Batch.Count; index++)
                        {
                            NativeTransactionSend item = send.Batch[index];
                            batch[index] = (item.Queue, item.Message, item.ScheduledFor);
                        }

                        MessageQueue.EnqueueBatch(batch);
                    }

                    foreach (StagedSettlement settlement in transaction.Settlements)
                    {
                        ValidateSettlementLock(
                            settlement.Queue, settlement.LockToken, settlement.SessionId, settlement.SessionOwner);

                        SettlementResult result = settlement.Kind switch
                        {
                            NativeTransactionSettlementKind.Complete => settlement.Queue.Complete(settlement.LockToken),
                            NativeTransactionSettlementKind.Abandon => settlement.Queue.Abandon(settlement.LockToken),
                            NativeTransactionSettlementKind.Defer => settlement.Queue.Defer(settlement.LockToken),
                            NativeTransactionSettlementKind.DeadLetter => settlement.Queue.DeadLetter(
                                settlement.LockToken,
                                settlement.Reason ?? "DeadLettered",
                                settlement.Description),
                            _ => SettlementResult.InvalidState,
                        };
                        if (result == SettlementResult.LockLost)
                        {
                            throw new AmqpException(LockLostError());
                        }

                        if (result != SettlementResult.Success)
                        {
                            throw new AmqpException(new Error
                            {
                                Condition = AmqpErrorCode.IllegalState,
                                Description = "The message cannot be settled in its current state.",
                            });
                        }
                    }
                }

                if (_options.MessageStore is { } store)
                {
                    store.RunInTransaction(Apply);
                }
                else
                {
                    Apply();
                }
            }
            catch
            {
                for (int index = checkpointCount - 1; index >= 0; index--)
                {
                    MessageQueue.TransactionCheckpoint checkpoint = checkpoints[index];
                    checkpoint.Queue.RestoreTransactionCheckpoint(checkpoint);
                }

                throw;
            }
            finally
            {
                for (int index = checkpointCount - 1; index >= 0; index--)
                {
                    checkpoints[index].Dispose();
                }
            }
        }
    }

    private QueueLockScope LockQueueClosure(MessageQueue root)
    {
        while (true)
        {
            var closure = new HashSet<MessageQueue>();
            CollectReachableQueues([root], closure);
            var scope = MessageQueue.AcquireLocks(closure);
            try
            {
                var verified = new HashSet<MessageQueue>();
                CollectReachableQueues([root], verified);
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

    private void ExpandForwardingTargets(HashSet<MessageQueue> roots)
    {
        MessageQueue[] seeds = [.. roots];
        CollectReachableQueues(seeds, roots);
    }

    private void CollectReachableQueues(IEnumerable<MessageQueue> seeds, HashSet<MessageQueue> result)
    {
        var visited = new HashSet<MessageQueue>();
        var pending = new Queue<MessageQueue>();
        void Add(MessageQueue? queue)
        {
            if (queue is not null && visited.Add(queue))
            {
                pending.Enqueue(queue);
                result.Add(queue);
            }
        }

        foreach (MessageQueue seed in seeds)
        {
            Add(seed);
        }

        while (pending.Count > 0)
        {
            MessageQueue queue = pending.Dequeue();
            var discovered = new HashSet<MessageQueue>();
            queue.CollectTransactionTargets(discovered);
            _options.Routing?.CollectTargets?.Invoke(queue, discovered);
            if (!string.IsNullOrEmpty(queue.Options.ForwardTo))
            {
                AddResolved(queue.Options.ForwardTo, discovered);
            }

            if (!string.IsNullOrEmpty(queue.Options.ForwardDeadLetteredMessagesTo))
            {
                AddResolved(queue.Options.ForwardDeadLetteredMessagesTo, discovered);
            }

            foreach (MessageQueue target in discovered)
            {
                Add(target);
            }
        }
    }

    private void AddResolved(string target, HashSet<MessageQueue> discovered)
    {
        MessageQueue? queue = null;
        if (_options.Routing?.ResolveTarget is { } resolve)
        {
            queue = resolve(target);
        }

        if (queue is null &&
            _options.Registry is { } registry &&
            registry.TryGet(target, out NativeEntityBinding binding))
        {
            queue = binding.Queue;
        }

        if (queue is not null)
        {
            discovered.Add(queue);
        }
    }
}
