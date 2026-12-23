
using System.Text;
using Amqp;
using Amqp.Framing;
using Amqp.Listener;
using Amqp.Transactions;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Security;

namespace ServiceBusLite;
public sealed partial class AmqpHost
{
    internal const int MaxPendingTransactionsPerConnection = 16;
    internal const int MaxStagedOperationsPerTransaction = 64;
    internal const int MaxStagedDeliveriesPerTransaction = 100;
    internal const long MaxStagedBytesPerTransaction = 4 * 1024 * 1024;
    private const string CoordinatorAddress = "$coordinator";
    private readonly Dictionary<Connection, Dictionary<string, BrokerTransaction>> _transactionsByConnection =
        [with(ConnectionIdentityComparer.Instance)];
    private readonly Lock _transactionSync = new();
    private readonly TransactionCoordinator _transactionCoordinator;

    private enum TransactionSettlementKind
    {
        Complete,
        Abandon,
        Defer,
        DeadLetter
    }

    private sealed class ConnectionIdentityComparer : IEqualityComparer<Connection>
    {
        public static readonly ConnectionIdentityComparer Instance = new();
        public bool Equals(Connection? x, Connection? y) => ReferenceEquals(x, y);
        public int GetHashCode(Connection obj) => System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(obj);
    }

    private sealed class BrokerTransaction(TransactionCoordinator.CoordinatorLinkEndpoint owner)
    {
        public TransactionCoordinator.CoordinatorLinkEndpoint Owner { get; } = owner;
        public List<StagedSend> Sends { get; } = [];
        public List<StagedSettlement> Settlements { get; } = [];
        public int Operations { get; set; }
        public int Deliveries { get; set; }
        public long Bytes { get; set; }
        public bool Failed { get; set; }
    }

    private sealed record StagedSend(
        IReadOnlyList<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> Batch,
        IReadOnlyList<MessageQueue> SourceQueues,
        QueueEndpoint? QueueOwner,
        TopicEndpoint? TopicOwner);

    private sealed record StagedSettlement(
        MessageQueue Queue,
        string LockToken,
        TransactionSettlementKind Kind,
        string? Reason,
        string? Description);

    internal byte[] DeclareTransaction(TransactionCoordinator.CoordinatorLinkEndpoint owner)
    {
        lock (_transactionSync)
        {
            if (_disposed)
            {
                throw new AmqpException(ErrorCode.IllegalState, "The broker is closed.");
            }

            if (!_transactionsByConnection.TryGetValue(owner.Connection, out var transactions))
            {
                transactions = [with(StringComparer.Ordinal)];
                _transactionsByConnection.Add(owner.Connection, transactions);
            }
            if (transactions.Count >= MaxPendingTransactionsPerConnection)
            {
                throw new AmqpException(ErrorCode.ResourceLimitExceeded,
                    "Too many pending transactions on this connection.");
            }

            var id = Guid.NewGuid().ToByteArray();
            transactions.Add(TransactionKey(id), new BrokerTransaction(owner));
            return id;
        }
    }

    internal Error? DischargeTransaction(byte[] txnId, bool fail,
        TransactionCoordinator.CoordinatorLinkEndpoint owner)
    {
        lock (_topologySync)
        lock (_transactionSync)
        {
            var key = TransactionKey(txnId);
            if (!_transactionsByConnection.TryGetValue(owner.Connection, out var transactions) ||
                !transactions.TryGetValue(key, out var transaction) ||
                !ReferenceEquals(transaction.Owner, owner))
            {
                return UnknownTransaction();
            }

            transactions.Remove(key);
            if (transactions.Count == 0)
            {
                _transactionsByConnection.Remove(owner.Connection);
            }

            if (fail)
            {
                return null;
            }

            if (transaction.Failed)
            {
                return new Error(ErrorCode.ResourceLimitExceeded)
                {
                    Description = "The transaction was rolled back after exceeding a staging limit."
                };
            }

            try
            {
                // A grant can expire between the disposition and discharge.
                if (_authorizer is { } authorizer && transaction.Settlements.Any(settlement =>
                    !authorizer.IsAuthorized(owner.Connection, settlement.Queue.Name, SasRights.Listen)))
                {
                    return LocalAuthorizer.UnauthorizedError();
                }

                CommitTransactionLocked(transaction);
                return null;
            }
            catch (AmqpException exception)
            {
                return exception.Error;
            }
            catch (SqliteException exception)
            {
                return AmqpStorageError.Create(exception);
            }
            catch (ObjectDisposedException)
            {
                return new Error(ErrorCode.NotFound)
                {
                    Description = "The messaging entity could not be found."
                };
            }
            catch (Exception)
            {
                return new Error(ErrorCode.InternalError)
                {
                    Description = "The transaction could not be committed."
                };
            }
        }
    }

    internal void RollbackTransactions(TransactionCoordinator.CoordinatorLinkEndpoint owner)
    {
        lock (_transactionSync)
        {
            if (!_transactionsByConnection.TryGetValue(owner.Connection, out var transactions))
            {
                return;
            }

            foreach (var key in transactions
                         .Where(pair => ReferenceEquals(pair.Value.Owner, owner))
                         .Select(pair => pair.Key)
                         .ToArray())
            {
                transactions.Remove(key);
            }

            if (transactions.Count == 0)
            {
                _transactionsByConnection.Remove(owner.Connection);
            }
        }
    }

    private void StageQueueSend(Connection connection, byte[]? txnId, QueueEndpoint endpoint, MessageQueue queue,
        IReadOnlyList<Amqp.Message> messages, ReadOnlyMemory<byte>? preEncoded = null)
    {
        lock (_transactionSync)
        {
            var transaction = GetTransactionLocked(connection, txnId);
            ThrowIfTransactionFailed(transaction);
            if (endpoint.Deleted)
            {
                throw new AmqpException(ErrorCode.NotFound, "The messaging entity could not be found.");
            }

            using var queueScope = LockForwardingClosure(queue);
            if (!queue.CanSend)
            {
                throw new AmqpException(DisabledError());
            }

            RequireWithinLimits(transaction, 1, messages.Count, 0);
            var pending = new List<(MessageQueue, Broker.Message, DateTimeOffset?)>(messages.Count);
            for (var index = 0; index < messages.Count; index++)
            {
                var message = messages[index];
                if (queue.RequiresSession && string.IsNullOrWhiteSpace(message.Properties?.GroupId))
                {
                    throw new AmqpException(ErrorCode.InvalidField,
                        "SessionId is required when sending to a session-enabled entity.");
                }

                PrepareQueueSend(message, queue, pending, index == 0 ? preEncoded : null);
            }
            var pendingBytes = StagedBytes(pending);
            RequireWithinLimits(transaction, 1, pending.Count, pendingBytes);
            var expanded = MessageQueue.ExpandForwarding(pending);
            var bytes = StagedBytes(expanded);
            RequireWithinLimits(transaction, 1, expanded.Count, bytes);
            transaction.Operations++;
            transaction.Deliveries += expanded.Count;
            transaction.Bytes += bytes;
            transaction.Sends.Add(new StagedSend(expanded,
                [.. pending.Select(item => item.Item1).Distinct()], endpoint, null));
        }
    }

    internal void StageTopicSend(Connection connection, byte[]? txnId, TopicEndpoint endpoint,
        IReadOnlyList<Amqp.Message> messages, ReadOnlyMemory<byte>? preEncoded = null)
    {
        lock (_transactionSync)
        {
            var transaction = GetTransactionLocked(connection, txnId);
            ThrowIfTransactionFailed(transaction);
            RequireWithinLimits(transaction, 1, 0, 0);
            var prepared = endpoint.PrepareTransactionalSend(messages, preEncoded);
            var expanded = MessageQueue.ExpandForwarding(prepared);
            var bytes = StagedBytes(expanded);
            RequireWithinLimits(transaction, 1, expanded.Count, bytes);
            transaction.Operations++;
            transaction.Deliveries += expanded.Count;
            transaction.Bytes += bytes;
            transaction.Sends.Add(new StagedSend(expanded,
                [.. prepared.Select(item => item.Queue).Distinct()], null, endpoint));
        }
    }

    internal void StageSettlement(Connection connection, byte[]? txnId, MessageQueue queue, string lockToken,
        TransactionalState state)
    {
        lock (_transactionSync)
        {
            var transaction = GetTransactionLocked(connection, txnId);
            ThrowIfTransactionFailed(transaction);
            using var queueScope = MessageQueue.AcquireLocks([queue]);
            if (!queue.HasLockedMessage(lockToken))
            {
                throw new AmqpException(LockLostError());
            }

            if (transaction.Settlements.Any(item => ReferenceEquals(item.Queue, queue) && item.LockToken == lockToken))
            {
                throw new AmqpException(ErrorCode.IllegalState, "The message is already part of this transaction.");
            }

            var outcome = state.Outcome ?? new Released();
            TransactionSettlementKind kind;
            string? reason = null;
            string? description = null;
            switch (outcome)
            {
                case Accepted:
                    kind = TransactionSettlementKind.Complete;
                    break;
                case Rejected rejected:
                    kind = TransactionSettlementKind.DeadLetter;
                    if (queue.IsDeadLetterQueue)
                    {
                        throw new AmqpException(new Error(ErrorCode.NotAllowed)
                        {
                            Description = "The message cannot be settled in its current state."
                        });
                    }

                    reason = QueueEndpoint.DeadLetterInfo(rejected, "DeadLetterReason") ?? "DeadLettered";
                    description = QueueEndpoint.DeadLetterInfo(rejected, "DeadLetterErrorDescription");
                    break;
                case Modified { UndeliverableHere: true }:
                    kind = TransactionSettlementKind.Defer;
                    break;
                default:
                    kind = TransactionSettlementKind.Abandon;
                    break;
            }
            var bytes = SettlementBytes(lockToken, reason, description);
            RequireWithinLimits(transaction, 1, 1, bytes);
            transaction.Operations++;
            transaction.Deliveries++;
            transaction.Bytes += bytes;
            transaction.Settlements.Add(new StagedSettlement(queue, lockToken, kind, reason, description));
        }
    }

    private static void ThrowIfTransactionFailed(BrokerTransaction transaction)
    {
        if (transaction.Failed)
        {
            throw new AmqpException(new Error(ErrorCode.ResourceLimitExceeded)
            {
                Description = "The transaction was rolled back after exceeding a staging limit."
            });
        }
    }

    private static void RequireWithinLimits(BrokerTransaction transaction, int operations, int deliveries, long bytes)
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
        throw new AmqpException(new Error(ErrorCode.ResourceLimitExceeded)
        {
            Description = "The transaction exceeds the broker's staged operation, delivery or byte limit."
        });
    }

    private static long StagedBytes(
        IReadOnlyList<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> batch)
    {
        long bytes = 0;
        foreach (var item in batch)
        {
            bytes += item.Message.PayloadMemory.Length + (item.Message.DiagnosticBody?.Length ?? 0);
        }

        return bytes;
    }

    private static long SettlementBytes(string lockToken, string? reason, string? description) =>
        Encoding.UTF8.GetByteCount(lockToken) +
        Encoding.UTF8.GetByteCount(reason ?? "") +
        Encoding.UTF8.GetByteCount(description ?? "");

    private BrokerTransaction GetTransactionLocked(Connection? connection, byte[]? txnId)
    {
        if (connection is not null && txnId is { Length: > 0 } &&
            _transactionsByConnection.TryGetValue(connection, out var transactions) &&
            transactions.TryGetValue(TransactionKey(txnId), out var transaction))
        {
            return transaction;
        }

        throw new AmqpException(UnknownTransaction());
    }

    private static Error UnknownTransaction() => new(ErrorCode.TransactionUnknownId)
    {
        Description = "The specified transaction identifier does not exist."
    };

    private static string TransactionKey(byte[] txnId) => Convert.ToHexString(txnId);

    private static Error LockLostError() => new("com.microsoft:message-lock-lost");

    internal static void CompleteListenerMessage(MessageContext context, DeliveryState state)
    {
        var message = context.Message;
        context.Link.DisposeMessage(message, state, true);
        message.Dispose();
    }

    private void CommitTransactionLocked(BrokerTransaction transaction)
    {
        foreach (var send in transaction.Sends)
        {
            if (send.QueueOwner is { } queueOwner)
            {
                if (queueOwner.Deleted)
                {
                    throw new AmqpException(ErrorCode.NotFound, "The messaging entity could not be found.");
                }

                if (!queueOwner.Queue.CanSend)
                {
                    throw new AmqpException(DisabledError());
                }
            }
            else if (send.TopicOwner is { } topicOwner && topicOwner.ValidateTransactionalSend() is { } error)
            {
                throw new AmqpException(error);
            }
        }

        var roots = new HashSet<MessageQueue>();
        foreach (var send in transaction.Sends)
        {
            foreach (var source in send.SourceQueues)
            {
                source.CollectTransactionTargets(roots);
            }

            foreach (var item in send.Batch)
            {
                item.Queue.CollectTransactionTargets(roots);
            }
        }
        foreach (var settlement in transaction.Settlements)
        {
            settlement.Queue.CollectTransactionTargets(roots);
        }

        while (true)
        {
            ExpandTransactionForwardingTargets(roots);
            var closure = CollectForwardingClosure(roots.Select(queue => (queue, (Broker.QueueOptions?)null)));
            var before = roots.Count;
            foreach (var queue in closure)
            {
                queue.CollectTransactionTargets(roots);
            }
            if (roots.Count == before)
            {
                break;
            }
        }

        var targets = new HashSet<MessageQueue>();
        foreach (var queue in roots)
        {
            queue.CollectTransactionTargets(targets);
        }

        using var queueScope = MessageQueue.AcquireLocks(targets);
        foreach (var queue in roots)
        {
            queue.PrepareTransaction();
        }

        var checkpoints = targets.Select(queue => queue.CaptureTransactionCheckpoint()).ToArray();
        try
        {
            void Apply()
            {
                // Apply sends before settlements so any later failure also restores accepted
                // duplicate-detection history from the queue checkpoints and the SQLite transaction.
                foreach (var send in transaction.Sends)
                {
                    MessageQueue.EnqueueBatch(send.Batch);
                }

                foreach (var settlement in transaction.Settlements)
                {
                    if (!settlement.Queue.HasLockedMessage(settlement.LockToken))
                    {
                        throw new AmqpException(LockLostError());
                    }

                    var result = settlement.Kind switch
                    {
                        TransactionSettlementKind.Complete => settlement.Queue.Complete(settlement.LockToken),
                        TransactionSettlementKind.Abandon => settlement.Queue.Abandon(settlement.LockToken),
                        TransactionSettlementKind.Defer => settlement.Queue.Defer(settlement.LockToken),
                        TransactionSettlementKind.DeadLetter => settlement.Queue.DeadLetter(settlement.LockToken,
                            settlement.Reason ?? "DeadLettered", settlement.Description),
                        _ => SettlementResult.InvalidState
                    };
                    if (result == SettlementResult.LockLost)
                    {
                        throw new AmqpException(LockLostError());
                    }

                    if (result != SettlementResult.Success)
                    {
                        throw new AmqpException(ErrorCode.IllegalState, "The message cannot be settled in its current state.");
                    }
                }
            }

            if (_messageStore is null)
            {
                Apply();
            }
            else
            {
                _messageStore.RunInTransaction(Apply);
            }
        }
        catch
        {
            foreach (var checkpoint in checkpoints)
            {
                checkpoint.Queue.RestoreTransactionCheckpoint(checkpoint);
            }

            throw;
        }
    }
}
