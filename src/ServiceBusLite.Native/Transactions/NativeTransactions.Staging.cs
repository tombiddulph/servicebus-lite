using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Transactions;

internal sealed partial class NativeTransactions
{
    private const string DeadLetterReasonProperty = "DeadLetterReason";
    private const string DeadLetterErrorDescriptionProperty = "DeadLetterErrorDescription";

    /// <summary>
    /// Stages a transactional send to a registered queue entity. The caller has
    /// already decoded the AMQP message or batch into broker messages.
    /// </summary>
    internal void StageSend(
        NativeLinkHandle link,
        byte[]? txnId,
        NativeEntityBinding entity,
        IReadOnlyList<BrokerMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentNullException.ThrowIfNull(entity);
        ArgumentNullException.ThrowIfNull(messages);
        MessageQueue queue = entity.Queue;
        lock (_gate)
        {
            TransactionState transaction = GetTransactionLocked(link, txnId);
            ThrowIfTransactionFailed(transaction);
            RequireWithinLimits(transaction, 1, messages.Count, 0);
            using var queueScope = LockQueueClosure(queue);
            ValidateSendBinding(entity);
            var pending = new List<NativeTransactionSend>(messages.Count);
            foreach (BrokerMessage message in messages)
            {
                if (PartitionKeyValidation.Exception(message.PartitionKey, message.SessionId, requireSessionMatch: true) is { } partitionError)
                {
                    throw partitionError;
                }

                if (queue.RequiresSession && string.IsNullOrWhiteSpace(message.SessionId))
                {
                    throw new AmqpException(
                        AmqpErrorCode.InvalidField,
                        "SessionId is required when sending to a session-enabled entity.");
                }

                pending.Add(new NativeTransactionSend(queue, message,
                    QueueSendValidation.EffectiveSchedule(queue, message)));
            }

            RequireWithinLimits(transaction, 1, pending.Count, StagedBytes(pending));
            List<NativeTransactionSend> expanded = ExpandForwarding(pending);
            long bytes = StagedBytes(expanded);
            RequireWithinLimits(transaction, 1, expanded.Count, bytes);
            transaction.Operations++;
            transaction.Deliveries += expanded.Count;
            transaction.Bytes += bytes;
            transaction.Sends.Add(new StagedSend(expanded, [queue], entity, entity.Address, ValidateAtCommit: null));
        }
    }

    internal void StageTopicSend(NativeLinkHandle link, byte[] txnId, string address,
        NativeRouting routing, NativeTopicRuntime topic, IReadOnlyList<BrokerMessage> messages)
    {
        // Match discharge lock order: coordinator, publisher, then ordered queues.
        // Keep the publisher state used for fan-out stable through route expansion.
        lock (_gate)
        lock (topic.Publisher.SyncRoot)
        {
            var prepared = topic.Publisher.PrepareTransactionalSend(messages);
            NativeTransactionSend[] batch = [.. prepared.Select(item =>
                new NativeTransactionSend(item.Queue, item.Message, item.ScheduledFor))];
            string topicName = topic.Name;
            StagePreparedSend(link, txnId, new NativeTransactionRoute(batch,
                [.. batch.Select(item => item.Queue).Distinct()], address,
                ValidateAtCommit: () => routing.ValidateTransactionalSend(topicName)), routing);
        }
    }

    internal void StagePreparedSend(NativeLinkHandle link, byte[]? txnId, NativeTransactionRoute route,
        NativeRouting? routing = null)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentNullException.ThrowIfNull(route);
        ArgumentNullException.ThrowIfNull(route.Batch);
        ArgumentNullException.ThrowIfNull(route.SourceQueues);
        lock (_gate)
        {
            TransactionState transaction = GetTransactionLocked(link, txnId);
            ThrowIfTransactionFailed(transaction);
            RequireWithinLimits(transaction, 1, 0, 0);
            var roots = route.SourceQueues.Concat(route.Batch.Select(item => item.Queue)).Distinct();
            using var scope = routing is null
                ? MessageQueue.AcquireLocks(roots)
                : routing.LockForwardingClosure(roots.Select(queue => (queue, (QueueOptions?)null)));
            List<NativeTransactionSend> expanded = ExpandForwarding(route.Batch);
            long bytes = StagedBytes(expanded);
            RequireWithinLimits(transaction, 1, expanded.Count, bytes);
            transaction.Operations++;
            transaction.Deliveries += expanded.Count;
            transaction.Bytes += bytes;
            transaction.Sends.Add(new StagedSend(
                expanded,
                [.. route.SourceQueues],
                null,
                route.AuthorizationAddress,
                route.ValidateAtCommit));
        }
    }

    /// <summary>
    /// Stages a transactional disposition for a currently locked message. The
    /// state may be the transactional delivery state or its unwrapped outcome.
    /// </summary>
    internal void StageSettlement(
        NativeLinkHandle link,
        byte[]? txnId,
        MessageQueue queue,
        string lockToken,
        DeliveryState? deliveryState,
        string? sessionId = null,
        string? sessionOwner = null)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentNullException.ThrowIfNull(queue);
        ArgumentException.ThrowIfNullOrEmpty(lockToken);
        lock (_gate)
        {
            TransactionState transaction = GetTransactionLocked(link, txnId);
            ThrowIfTransactionFailed(transaction);

            using var queueScope = MessageQueue.AcquireLocks([queue]);
            ValidateSettlementLock(queue, lockToken, sessionId, sessionOwner);

            if (transaction.Settlements.Any(item =>
                ReferenceEquals(item.Queue, queue) && string.Equals(item.LockToken, lockToken, StringComparison.Ordinal)))
            {
                throw new AmqpException(AmqpErrorCode.IllegalState, "The message is already part of this transaction.");
            }

            Outcome outcome = UnwrapOutcome(deliveryState);
            NativeTransactionSettlementKind kind;
            string? reason = null;
            string? description = null;
            switch (outcome)
            {
                case Accepted:
                    kind = NativeTransactionSettlementKind.Complete;
                    break;
                case Rejected rejected:
                    kind = NativeTransactionSettlementKind.DeadLetter;
                    if (queue.IsDeadLetterQueue)
                    {
                        throw new AmqpException(new Error
                        {
                            Condition = AmqpErrorCode.NotAllowed,
                            Description = "The message cannot be settled in its current state.",
                        });
                    }

                    reason = DeadLetterInfo(rejected, DeadLetterReasonProperty) ?? "DeadLettered";
                    description = DeadLetterInfo(rejected, DeadLetterErrorDescriptionProperty);
                    break;
                case Modified { UndeliverableHere: true }:
                    kind = NativeTransactionSettlementKind.Defer;
                    break;
                default:
                    kind = NativeTransactionSettlementKind.Abandon;
                    break;
            }

            long bytes = SettlementBytes(lockToken, reason, description, sessionId);
            RequireWithinLimits(transaction, 1, 1, bytes);
            transaction.Operations++;
            transaction.Deliveries++;
            transaction.Bytes += bytes;
            transaction.Settlements.Add(new StagedSettlement(
                queue, lockToken, kind, reason, description, sessionId, sessionOwner));
        }
    }

    private static void ValidateSettlementLock(
        MessageQueue queue,
        string lockToken,
        string? sessionId,
        string? sessionOwner)
    {
        if (queue.RequiresSession)
        {
            if (string.IsNullOrWhiteSpace(sessionId) ||
                string.IsNullOrWhiteSpace(sessionOwner) ||
                !queue.ValidateSessionLock(sessionId, sessionOwner))
            {
                throw new AmqpException(SessionLockLostError());
            }

            if (!queue.ValidateSessionMessageToken(sessionId, sessionOwner, lockToken))
            {
                throw new AmqpException(LockLostError());
            }
        }
        else if (!queue.HasLockedMessage(lockToken))
        {
            throw new AmqpException(LockLostError());
        }
    }

    private void ValidateSendBinding(NativeEntityBinding entity)
    {
        if (entity.IsDeadLetter ||
            (_options.Registry is { } registry && !registry.IsCurrent(entity)))
        {
            throw new AmqpException(new Error
            {
                Condition = AmqpErrorCode.NotFound,
                Description = $"The messaging entity '{entity.EntityName}' could not be found.",
            });
        }

        if (!entity.CanSend || !entity.Queue.CanSend)
        {
            throw new AmqpException(DisabledError());
        }
    }

    private TransactionState GetTransactionLocked(NativeLinkHandle link, byte[]? txnId)
    {
        if (txnId is { Length: > 0 } &&
            _transactionsByConnection.TryGetValue(link.ConnectionId, out Dictionary<string, TransactionState>? transactions) &&
            transactions.TryGetValue(TransactionKey(txnId), out TransactionState? transaction))
        {
            return transaction;
        }

        throw new AmqpException(UnknownTransaction());
    }

    private static void ThrowIfTransactionFailed(TransactionState transaction)
    {
        if (transaction.Failed)
        {
            throw new AmqpException(new Error
            {
                Condition = AmqpErrorCode.ResourceLimitExceeded,
                Description = "The transaction was rolled back after exceeding a staging limit.",
            });
        }
    }

    private static void RequireWithinLimits(TransactionState transaction, int operations, int deliveries, long bytes)
    {
        if (transaction.Operations + operations <= MaxStagedOperationsPerTransaction &&
            transaction.Deliveries + deliveries <= MaxStagedDeliveriesPerTransaction &&
            transaction.Bytes + bytes <= MaxStagedBytesPerTransaction)
        {
            return;
        }

        transaction.Failed = true;
        transaction.Sends.Clear();
        transaction.Settlements.Clear();
        transaction.Operations = 0;
        transaction.Deliveries = 0;
        transaction.Bytes = 0;
        throw new AmqpException(new Error
        {
            Condition = AmqpErrorCode.ResourceLimitExceeded,
            Description = "The transaction exceeds the broker's staged operation, delivery or byte limit.",
        });
    }

    private static List<NativeTransactionSend> ExpandForwarding(IReadOnlyList<NativeTransactionSend> batch)
    {
        if (batch.Count == 0)
        {
            return [];
        }

        var tuples = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>(batch.Count);
        foreach (NativeTransactionSend item in batch)
        {
            tuples.Add((item.Queue, item.Message, item.ScheduledFor));
        }

        List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)> expanded =
            MessageQueue.ExpandForwarding(tuples);
        var result = new List<NativeTransactionSend>(expanded.Count);
        foreach (var item in expanded)
        {
            result.Add(new NativeTransactionSend(item.Queue, item.Message, item.ScheduledFor));
        }

        return result;
    }

    private static long StagedBytes(IReadOnlyList<NativeTransactionSend> batch)
    {
        long bytes = 0;
        foreach (NativeTransactionSend item in batch)
        {
            bytes += item.Message.PayloadMemory.Length + (item.Message.DiagnosticBody?.Length ?? 0);
        }

        return bytes;
    }

    private static long SettlementBytes(string lockToken, string? reason, string? description, string? sessionId) =>
        Encoding.UTF8.GetByteCount(lockToken) +
        Encoding.UTF8.GetByteCount(reason ?? string.Empty) +
        Encoding.UTF8.GetByteCount(description ?? string.Empty) +
        Encoding.UTF8.GetByteCount(sessionId ?? string.Empty);

    private static Outcome UnwrapOutcome(DeliveryState? state)
    {
        if (state is TransactionalState transactional)
        {
            return transactional.Outcome ?? new Released();
        }

        return state as Outcome ?? new Released();
    }

    private static string? DeadLetterInfo(Rejected rejected, string name)
    {
        if (rejected.Error?.Info is not { } info)
        {
            return null;
        }

        foreach (KeyValuePair<MapKey, object> entry in info)
        {
            string? key = entry.Key.Key switch
            {
                AmqpSymbol symbol => symbol.Value,
                string text => text,
                _ => null,
            };
            if (string.Equals(key, name, StringComparison.Ordinal) &&
                entry.Value is string value)
            {
                return value;
            }
        }

        return null;
    }
}
