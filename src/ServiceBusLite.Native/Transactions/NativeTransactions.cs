using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Transport;
using ServiceBusLite.Security;

namespace ServiceBusLite.Native.Transactions;

/// <summary>
/// Native AMQP local transaction coordinator. Coordinator messages are handled
/// through <see cref="NativeEndpointHook"/>, while senders and receivers stage
/// work directly through this instance before a connection-scoped discharge.
/// </summary>
internal sealed partial class NativeTransactions : NativeEndpointHook, IDisposable
{
    internal const int MaxPendingTransactionsPerConnection = 16;
    internal const int MaxStagedOperationsPerTransaction = 64;
    internal const int MaxStagedDeliveriesPerTransaction = 100;
    internal const long MaxStagedBytesPerTransaction = 4 * 1024 * 1024;

    private readonly Lock _gate = new();
    private readonly Dictionary<long, Dictionary<string, TransactionState>> _transactionsByConnection = [];
    private readonly NativeTransactionOptions _options;
    private readonly NativeGrants? _grants;
    private readonly TimeProvider _time;
    private int _disposed;

    internal NativeTransactions(NativeTransactionOptions? options = null)
    {
        _options = options ?? new NativeTransactionOptions();
        ArgumentNullException.ThrowIfNull(_options.TimeProvider);
        _grants = _options.Grants;
        _time = _options.TimeProvider;
    }

    /// <summary>Holds the coordinator gate while running a broker-wide restore.</summary>
    internal T WithExclusiveLock<T>(Func<T> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        lock (_gate)
        {
            return action();
        }
    }

    /// <summary>Discards every pending transaction. Caller must hold the coordinator gate.</summary>
    internal void RollbackAllLocked()
    {
        _transactionsByConnection.Clear();
    }

    internal int PendingTransactionCount
    {
        get
        {
            lock (_gate)
            {
                int count = 0;
                foreach (Dictionary<string, TransactionState> transactions in _transactionsByConnection.Values)
                {
                    count += transactions.Count;
                }

                return count;
            }
        }
    }

    internal int PendingTransactionCountForConnection(long connectionId)
    {
        lock (_gate)
        {
            return _transactionsByConnection.TryGetValue(connectionId, out Dictionary<string, TransactionState>? transactions)
                ? transactions.Count
                : 0;
        }
    }

    public override void OnAttach(NativeEndpointAttachContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new AmqpException(AmqpErrorCode.ConnectionForced, "The transaction coordinator is disposed.");
        }

        if (context.Kind != NativeLinkKind.Coordinator)
        {
            throw new AmqpException(AmqpErrorCode.NotAllowed, "The transaction coordinator only accepts $coordinator links.");
        }
    }

    public override void OnLinkOpened(NativeLinkHandle link)
    {
        ArgumentNullException.ThrowIfNull(link);
        if (Volatile.Read(ref _disposed) != 0)
        {
            link.Close(new AmqpException(AmqpErrorCode.ConnectionForced, "The transaction coordinator is disposed."));
        }
        else if (link.Kind != NativeLinkKind.Coordinator)
        {
            link.Close(new AmqpException(AmqpErrorCode.NotAllowed, "The transaction coordinator only accepts $coordinator links."));
        }
    }

    public override void OnMessage(NativeLinkHandle link, AmqpMessage message)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentNullException.ThrowIfNull(message);
        DeliveryState response;
        try
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                response = Reject(new Error
                {
                    Condition = AmqpErrorCode.ConnectionForced,
                    Description = "The transaction coordinator is disposed.",
                });
            }
            else if (link.Kind != NativeLinkKind.Coordinator || !link.IsLocalReceiver)
            {
                response = Reject(new Error
                {
                    Condition = AmqpErrorCode.NotAllowed,
                    Description = "Transaction coordinator requests require a receiver link.",
                });
            }
            else if (!NativeTransactionCommandCodec.TryParse(message, out NativeTransactionCommand command, out Error? parseError))
            {
                response = Reject(parseError!);
            }
            else
            {
                response = Execute(link, command);
            }
        }
        catch (AmqpException exception)
        {
            response = Reject(exception.Error);
        }
        catch (Exception exception) when (
            exception is not (OutOfMemoryException or StackOverflowException))
        {
            response = Reject(new Error
            {
                Condition = AmqpErrorCode.InternalError,
                Description = "The transaction command failed.",
            });
        }

        try
        {
            link.DisposeMessage(message, response, settled: true);
        }
        catch (Exception exception) when (
            exception is AmqpException or InvalidOperationException or ObjectDisposedException or ArgumentException)
        {
            // The peer detached or the connection closed while replying.
        }
        finally
        {
            try
            {
                message.Dispose();
            }
            catch (Exception)
            {
                // The incoming delivery is already disposed.
            }
        }
    }

    public override void OnClosed(NativeLinkHandle link, Exception? error)
    {
        ArgumentNullException.ThrowIfNull(link);
        RollbackTransactions(link);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        lock (_gate)
        {
            _transactionsByConnection.Clear();
        }
    }

    /// <summary>Declares a local transaction owned by the coordinator link.</summary>
    internal byte[] DeclareTransaction(NativeLinkHandle owner)
    {
        ArgumentNullException.ThrowIfNull(owner);
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new AmqpException(AmqpErrorCode.IllegalState, "The broker is closed.");
            }

            if (!_transactionsByConnection.TryGetValue(owner.ConnectionId, out Dictionary<string, TransactionState>? transactions))
            {
                transactions = [with(StringComparer.Ordinal)];
                _transactionsByConnection.Add(owner.ConnectionId, transactions);
            }

            if (transactions.Count >= MaxPendingTransactionsPerConnection)
            {
                throw new AmqpException(
                    AmqpErrorCode.ResourceLimitExceeded,
                    "Too many pending transactions on this connection.");
            }

            byte[] id;
            string key;
            do
            {
                id = Guid.NewGuid().ToByteArray();
                key = TransactionKey(id);
            }
            while (transactions.ContainsKey(key));

            transactions.Add(key, new TransactionState(owner.ConnectionId, owner.Id));
            return id;
        }
    }

    /// <summary>
    /// Discharges a transaction declared by <paramref name="owner"/>. A failed
    /// discharge discards staged work; a successful discharge commits atomically.
    /// </summary>
    internal Error? DischargeTransaction(byte[] txnId, bool fail, NativeLinkHandle owner)
    {
        ArgumentNullException.ThrowIfNull(owner);
        lock (_gate)
        {
            string key = TransactionKey(txnId);
            if (!_transactionsByConnection.TryGetValue(owner.ConnectionId, out Dictionary<string, TransactionState>? transactions) ||
                !transactions.TryGetValue(key, out TransactionState? transaction) ||
                transaction.OwnerLinkId != owner.Id)
            {
                return UnknownTransaction();
            }

            transactions.Remove(key);
            if (transactions.Count == 0)
            {
                _transactionsByConnection.Remove(owner.ConnectionId);
            }

            if (fail)
            {
                return null;
            }

            if (transaction.Failed)
            {
                return new Error
                {
                    Condition = AmqpErrorCode.ResourceLimitExceeded,
                    Description = "The transaction was rolled back after exceeding a staging limit.",
                };
            }

            try
            {
                if (_grants is { } grants && !IsAuthorizedAtCommit(transaction, grants, _time.GetUtcNow()))
                {
                    return UnauthorizedError();
                }

                CommitTransactionLocked(transaction);
                return null;
            }
            catch (AmqpException exception)
            {
                return exception.Error;
            }
            catch (Microsoft.Data.Sqlite.SqliteException exception)
            {
                return StorageError(exception);
            }
            catch (ObjectDisposedException)
            {
                return new Error
                {
                    Condition = AmqpErrorCode.NotFound,
                    Description = "The messaging entity could not be found.",
                };
            }
            catch (Exception exception) when (
                exception is not (OutOfMemoryException or StackOverflowException))
            {
                return new Error
                {
                    Condition = AmqpErrorCode.InternalError,
                    Description = "The transaction could not be committed.",
                };
            }
        }
    }

    /// <summary>Discards every transaction owned by a coordinator link.</summary>
    internal void RollbackTransactions(NativeLinkHandle owner)
    {
        ArgumentNullException.ThrowIfNull(owner);
        lock (_gate)
        {
            if (!_transactionsByConnection.TryGetValue(owner.ConnectionId, out Dictionary<string, TransactionState>? transactions))
            {
                return;
            }

            foreach (string key in transactions
                         .Where(pair => pair.Value.OwnerLinkId == owner.Id)
                         .Select(pair => pair.Key)
                         .ToArray())
            {
                transactions.Remove(key);
            }

            if (transactions.Count == 0)
            {
                _transactionsByConnection.Remove(owner.ConnectionId);
            }
        }
    }

    /// <summary>Discards every transaction declared on a connection.</summary>
    internal void RollbackConnection(long connectionId)
    {
        lock (_gate)
        {
            _transactionsByConnection.Remove(connectionId);
        }
    }

    /// <summary>
    /// Reads a transaction identifier carried by an inbound transfer, such as a
    /// transactional sender link delivery.
    /// </summary>
    internal static bool TryGetTransactionId(AmqpMessage message, out byte[] txnId)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArraySegment<byte> id = message.TxnId;
        if (id.Array is { } array && id.Count > 0)
        {
            txnId = array.AsSpan(id.Offset, id.Count).ToArray();
            return true;
        }

        txnId = [];
        return false;
    }

    /// <summary>Creates the staged disposition acknowledgement for a transactional send.</summary>
    internal static TransactionalState AcceptedTransactionalState(ReadOnlySpan<byte> txnId)
    {
        byte[] owned = txnId.ToArray();
        return new TransactionalState
        {
            TxnId = new ArraySegment<byte>(owned),
            Outcome = new Accepted(),
        };
    }

    private DeliveryState Execute(NativeLinkHandle link, NativeTransactionCommand command)
    {
        switch (command.Kind)
        {
            case NativeTransactionCommandKind.Declare:
                if (command.HasGlobalId)
                {
                    return Reject(NativeTransactionCommandCodec.GlobalIdsNotSupported());
                }

                return new Declared
                {
                    TxnId = new ArraySegment<byte>(DeclareTransaction(link)),
                };
            case NativeTransactionCommandKind.Discharge:
                Error? error = DischargeTransaction(command.TxnId!, command.Fail, link);
                return error is null ? new Accepted() : Reject(error);
            default:
                return Reject(NativeTransactionCommandCodec.InvalidCommand());
        }
    }

    private static Rejected Reject(Error error) => new() { Error = error };

    private static bool IsAuthorizedAtCommit(TransactionState transaction, NativeGrants grants, DateTimeOffset now)
    {
        foreach (StagedSend send in transaction.Sends)
        {
            if (send.AuthorizationAddress is { Length: > 0 } address &&
                !grants.IsAuthorized(transaction.ConnectionId, address, SasRights.Send, now))
            {
                return false;
            }
        }

        foreach (StagedSettlement settlement in transaction.Settlements)
        {
            if (!grants.IsAuthorized(transaction.ConnectionId, settlement.Queue.Name, SasRights.Listen, now))
            {
                return false;
            }
        }

        return true;
    }

    private static Error UnauthorizedError() =>
        new() { Condition = AmqpErrorCode.UnauthorizedAccess, Description = "Unauthorized." };

    private static Error UnknownTransaction() =>
        new() { Condition = AmqpErrorCode.TransactionUnknownId, Description = "The specified transaction identifier does not exist." };

    private static Error StorageError(Microsoft.Data.Sqlite.SqliteException exception) =>
        exception.SqliteErrorCode is 5 or 6
            ? new Error { Condition = "com.microsoft:server-busy", Description = "Message storage is busy." }
            : new Error { Condition = AmqpErrorCode.InternalError, Description = "Message storage failed." };

    private static Error LockLostError() => new() { Condition = "com.microsoft:message-lock-lost" };

    private static Error SessionLockLostError() =>
        new() { Condition = "com.microsoft:session-lock-lost", Description = "The session lock was lost." };

    private static Error DisabledError() =>
        new() { Condition = "com.microsoft:entity-disabled", Description = "The messaging entity is disabled for this operation." };

    private static string TransactionKey(byte[]? txnId) =>
        txnId is { Length: > 0 } ? Convert.ToHexString(txnId) : string.Empty;

    private sealed class TransactionState(long connectionId, long ownerLinkId)
    {
        internal long ConnectionId { get; } = connectionId;
        internal long OwnerLinkId { get; } = ownerLinkId;
        internal List<StagedSend> Sends { get; } = [];
        internal List<StagedSettlement> Settlements { get; } = [];
        internal int Operations { get; set; }
        internal int Deliveries { get; set; }
        internal long Bytes { get; set; }
        internal bool Failed { get; set; }
    }

    private sealed record StagedSend(
        IReadOnlyList<NativeTransactionSend> Batch,
        IReadOnlyList<MessageQueue> SourceQueues,
        NativeEntityBinding? Owner,
        string? AuthorizationAddress,
        Func<Error?>? ValidateAtCommit);

    private sealed record StagedSettlement(
        MessageQueue Queue,
        string LockToken,
        NativeTransactionSettlementKind Kind,
        string? Reason,
        string? Description,
        string? SessionId = null,
        string? SessionOwner = null);

    private enum NativeTransactionSettlementKind
    {
        Complete,
        Abandon,
        Defer,
        DeadLetter,
    }
}
