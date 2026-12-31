using System.Collections.Concurrent;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;
using ServiceBusLite.Native.Sessions;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transactions;
using ServiceBusLite.Native.Transport;
using BrokerMessage = ServiceBusLite.Broker.Message;
using FaultOperation = global::ServiceBusLite.Management.FaultOperation;
using FaultType = global::ServiceBusLite.Management.FaultType;
using FaultRuleValidation = global::ServiceBusLite.Management.FaultRuleValidation;

namespace ServiceBusLite.Native.QueueDelivery;

/// <summary>
/// Queue delivery implementation for the native AMQP listener. It decodes and
/// atomically enqueues inbound sends and batches, and drives bounded,
/// event-driven outbound delivery per receiver link using the broker's
/// <see cref="MessageQueue"/> state and wait signal.
/// </summary>
internal sealed class QueueDeliveryHook : NativeDeliveryHook, IDisposable
{
    private const string LockLostCondition = "com.microsoft:message-lock-lost";
    private const string ServerBusyCondition = "com.microsoft:server-busy";
    private const string DeadLetterReasonName = "DeadLetterReason";
    private const string DeadLetterDescriptionName = "DeadLetterErrorDescription";

    private readonly ConcurrentDictionary<long, DeliveryLink> _links = new();
    private readonly NativeSessions? _sessions;
    private int _disposed;

    internal QueueDeliveryHook()
    {
    }

    internal QueueDeliveryHook(NativeSessions sessions)
    {
        ArgumentNullException.ThrowIfNull(sessions);
        _sessions = sessions;
    }

    internal NativeTransactions? Transactions { get; init; }

    internal NativeRouting? Routing { get; init; }

    internal NativeFaultManager? Faults { get; init; }

    internal int ActiveLinkCount => _links.Count;

    internal int WaitingLinkCount
    {
        get
        {
            int count = 0;
            foreach (DeliveryLink state in _links.Values)
            {
                lock (state.WaitGate)
                {
                    if (state.WaitCts is not null)
                    {
                        count++;
                    }
                }
            }

            return count;
        }
    }

    public override void OnLinkOpened(NativeLinkHandle link)
    {
        ArgumentNullException.ThrowIfNull(link);
        if (link.IsLocalReceiver)
        {
            return;
        }

        DeliveryLink? state = GetOrCreateLink(link);
        if (state is not null)
        {
            Pump(state, allowWait: true);
        }
    }

    public override async ValueTask<NativeInboundResult> OnInboundMessageAsync(
        NativeLinkHandle link,
        AmqpMessage message,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentNullException.ThrowIfNull(message);

        if (Volatile.Read(ref _disposed) != 0)
        {
            return NativeInboundResult.Reject(
                new AmqpException(AmqpErrorCode.ConnectionForced, "The delivery hook is shutting down."));
        }

        if (cancellationToken.IsCancellationRequested || link.IsClosedForInbound)
        {
            return NativeInboundResult.Release();
        }

        NativeFaultDecision? fault = null;
        if (Faults is { } faults && link.Entity is { IsDeadLetter: false } sendEntity)
        {
            fault = faults.Intercept(FaultOperation.Send, sendEntity.Address);
            if (fault is { Type: FaultType.Latency })
            {
                try
                {
                    await NativeFaultManager.WaitAsync(fault, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return NativeInboundResult.Release();
                }

                if (Volatile.Read(ref _disposed) != 0)
                {
                    return NativeInboundResult.Reject(
                        new AmqpException(AmqpErrorCode.ConnectionForced, "The delivery hook is shutting down."));
                }

                if (cancellationToken.IsCancellationRequested || link.IsClosedForInbound)
                {
                    return NativeInboundResult.Release();
                }

                if (ValidateSendAccess(link, sendEntity) is { } accessRejection)
                {
                    return accessRejection;
                }
            }
        }

        NativeInboundResult result;
        try
        {
            result = EnqueueInbound(link, message, fault);
        }
        catch (Exception exception) when (exception is SqliteException or AmqpException or ObjectDisposedException or InvalidDataException or InvalidOperationException or ArgumentException)
        {
            result = MapInboundException(exception);
        }

        return result;
    }

    public override bool SupportsInboundBatch => true;

    public override async ValueTask OnInboundBatchAsync(
        NativeLinkHandle link,
        IReadOnlyList<AmqpMessage> messages,
        NativeInboundResult[] results,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(results);

        int count = messages.Count;
        if (count == 0)
        {
            return;
        }

        if (Volatile.Read(ref _disposed) != 0)
        {
            var shuttingDown = NativeInboundResult.Reject(
                new AmqpException(AmqpErrorCode.ConnectionForced, "The delivery hook is shutting down."));
            for (int i = 0; i < count; i++)
            {
                results[i] = shuttingDown;
            }

            return;
        }

        if (cancellationToken.IsCancellationRequested || link.IsClosedForInbound)
        {
            var released = NativeInboundResult.Release();
            for (int i = 0; i < count; i++)
            {
                results[i] = released;
            }

            return;
        }

        if (link.Entity is not { } entity || entity.IsDeadLetter)
        {
            var notFound = NativeInboundResult.Reject(new AmqpException(new Error
            {
                Condition = AmqpErrorCode.NotFound,
                Description = link.Entity is { } missing
                    ? $"The messaging entity '{missing.EntityName}' could not be found."
                    : "The messaging entity could not be found.",
            }));
            for (int i = 0; i < count; i++)
            {
                results[i] = notFound;
            }

            return;
        }

        // Preserve exact fault-injection and topic publishing behavior sequentially.
        if (Faults is not null || (Routing is { } routing && routing.IsTopicBinding(entity, out _)))
        {
            for (int i = 0; i < count; i++)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    results[i] = NativeInboundResult.Reject(
                        new AmqpException(AmqpErrorCode.ConnectionForced, "The delivery hook is shutting down."));
                    continue;
                }

                if (cancellationToken.IsCancellationRequested || link.IsClosedForInbound)
                {
                    results[i] = NativeInboundResult.Release();
                    continue;
                }

                if (i > 0 && ValidateSendAccess(link, entity) is { } accessRejection)
                {
                    results[i] = accessRejection;
                    continue;
                }

                results[i] = await OnInboundMessageAsync(link, messages[i], cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        MessageQueue queue = entity.Queue;
        bool captureBodies = queue.History is { CaptureBodies: true };
        var combinedBatch = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>(count);
        var pendingTransfers = new List<(int MessageIndex, int Start, int Length)>(count);
        List<NativeOperation?>? pendingOperations = null;

        void FlushPending()
        {
            if (combinedBatch.Count == 0)
            {
                return;
            }

            try
            {
                MessageQueue.EnqueueBatch(combinedBatch);
                for (int j = 0; j < pendingTransfers.Count; j++)
                {
                    results[pendingTransfers[j].MessageIndex] = NativeInboundResult.Accept();
                    if (pendingOperations is not null && pendingOperations[j] is { } op)
                    {
                        op.Succeed();
                        op.Dispose();
                    }
                }
            }
            catch (Exception exception) when (pendingTransfers.Count > 1 && exception is InvalidOperationException or ArgumentException)
            {
                // Isolate per-transfer queue/forwarding errors so valid transfers still commit.
                for (int j = 0; j < pendingTransfers.Count; j++)
                {
                    (int messageIndex, int start, int length) = pendingTransfers[j];
                    NativeOperation? op = pendingOperations?[j];
                    try
                    {
                        MessageQueue.EnqueueBatch(combinedBatch.GetRange(start, length));
                        results[messageIndex] = NativeInboundResult.Accept();
                        op?.Succeed();
                    }
                    catch (Exception itemException) when (itemException is SqliteException or AmqpException or ObjectDisposedException or InvalidDataException or InvalidOperationException or ArgumentException)
                    {
                        results[messageIndex] = MapInboundException(itemException);
                    }
                    finally
                    {
                        op?.Dispose();
                    }
                }
            }
            catch (Exception exception) when (exception is SqliteException or AmqpException or ObjectDisposedException or InvalidDataException or InvalidOperationException or ArgumentException)
            {
                NativeInboundResult failure = MapInboundException(exception);
                for (int j = 0; j < pendingTransfers.Count; j++)
                {
                    results[pendingTransfers[j].MessageIndex] = failure;
                    pendingOperations?[j]?.Dispose();
                }
            }
            finally
            {
                combinedBatch.Clear();
                pendingTransfers.Clear();
                pendingOperations?.Clear();
            }
        }

        try
        {
            bool awaited = false;
            for (int i = 0; i < count; i++)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    FlushPending();
                    var shuttingDown = NativeInboundResult.Reject(
                        new AmqpException(AmqpErrorCode.ConnectionForced, "The delivery hook is shutting down."));
                    for (int k = i; k < count; k++)
                    {
                        results[k] = shuttingDown;
                    }

                    return;
                }

                if (cancellationToken.IsCancellationRequested || link.IsClosedForInbound)
                {
                    FlushPending();
                    for (int k = i; k < count; k++)
                    {
                        results[k] = NativeInboundResult.Release();
                    }

                    return;
                }

                if (awaited && ValidateSendAccess(link, entity) is { } accessRejection)
                {
                    FlushPending();
                    results[i] = accessRejection;
                    continue;
                }

                AmqpMessage message = messages[i];
                if (message.State is TransactionalState)
                {
                    FlushPending();
                    awaited = true;
                    results[i] = await OnInboundMessageAsync(link, message, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                NativeOperation? operation = NativeTelemetry.StartOperation(
                    "publish",
                    deferTrace: true,
                    targetKind: "queue",
                    targetIdentity: queue.Name);
                int startOffset = combinedBatch.Count;
                try
                {
                    byte[] encoded = ReadEncodedMessage(message);
                    uint format = message.MessageFormat ?? AmqpMessageCodec.MessageFormat;
                    IReadOnlyList<BrokerMessage> decoded = AmqpMessageCodec.DecodeOwnedSend(encoded, format);
                    if (captureBodies)
                    {
                        decoded = [.. decoded.Select(item => NativeReader.StoredQueueMessage(queue, item))];
                    }

                    if (decoded.Count == 0)
                    {
                        throw new InvalidDataException("The AMQP batch must contain at least one message.");
                    }

                    operation?.StartTrace(decoded);

                    NativeInboundResult? rejection = null;
                    foreach (BrokerMessage item in decoded)
                    {
                        if (PartitionKeyValidation.Exception(item.PartitionKey, item.SessionId, requireSessionMatch: true) is { } partitionError)
                        {
                            rejection = NativeInboundResult.Reject(partitionError);
                            break;
                        }

                        if (queue.RequiresSession && string.IsNullOrWhiteSpace(item.SessionId))
                        {
                            rejection = NativeInboundResult.Reject(new AmqpException(new Error
                            {
                                Condition = AmqpErrorCode.InvalidField,
                                Description = "SessionId is required when sending to a session-enabled entity.",
                            }));
                            break;
                        }

                        combinedBatch.Add((queue, item, QueueSendValidation.EffectiveSchedule(queue, item)));
                    }

                    if (rejection is { } rejected)
                    {
                        if (combinedBatch.Count > startOffset)
                        {
                            combinedBatch.RemoveRange(startOffset, combinedBatch.Count - startOffset);
                        }

                        results[i] = rejected;
                        operation?.Dispose();
                        continue;
                    }

                    pendingTransfers.Add((i, startOffset, combinedBatch.Count - startOffset));
                    if (pendingOperations is not null || operation is not null)
                    {
                        if (pendingOperations is null)
                        {
                            pendingOperations = [with(count)];
                            for (int pad = 0; pad < pendingTransfers.Count - 1; pad++)
                            {
                                pendingOperations.Add(null);
                            }
                        }

                        pendingOperations.Add(operation);
                    }
                }
                catch (Exception exception) when (exception is SqliteException or AmqpException or ObjectDisposedException or InvalidDataException or InvalidOperationException or ArgumentException)
                {
                    if (combinedBatch.Count > startOffset)
                    {
                        combinedBatch.RemoveRange(startOffset, combinedBatch.Count - startOffset);
                    }

                    results[i] = MapInboundException(exception);
                    operation?.Dispose();
                }
            }

            FlushPending();
        }
        finally
        {
            if (pendingOperations is not null)
            {
                foreach (NativeOperation? op in pendingOperations)
                {
                    op?.Dispose();
                }
            }
        }
    }

    private static NativeInboundResult? ValidateSendAccess(NativeLinkHandle link, NativeEntityBinding entity)
    {
        if (!link.IsAuthorized)
        {
            return NativeInboundResult.Reject(new AmqpException(new Error
            {
                Condition = AmqpErrorCode.UnauthorizedAccess,
                Description = "Unauthorized.",
            }));
        }

        if (!link.IsEntityCurrent)
        {
            return NativeInboundResult.Reject(new AmqpException(new Error
            {
                Condition = AmqpErrorCode.NotFound,
                Description = $"The messaging entity '{entity.EntityName}' could not be found.",
            }));
        }

        if (!entity.CanSend)
        {
            return NativeInboundResult.Reject(new AmqpException(new Error
            {
                Condition = "com.microsoft:entity-disabled",
                Description = "The messaging entity is disabled for this operation.",
            }));
        }

        return null;
    }

    private static NativeInboundResult MapInboundException(Exception exception) => exception switch
    {
        SqliteException sqlite => NativeInboundResult.Reject(new AmqpException(StorageError(sqlite))),
        AmqpException amqp => NativeInboundResult.Reject(amqp),
        ObjectDisposedException => NativeInboundResult.Reject(new AmqpException(
            new Error { Condition = AmqpErrorCode.NotFound })),
        InvalidDataException => NativeInboundResult.Reject(new AmqpException(
            AmqpErrorCode.DecodeError, "Malformed message or batch.")),
        InvalidOperationException or ArgumentException => NativeInboundResult.Reject(new AmqpException(new Error
        {
            Condition = AmqpErrorCode.InvalidField,
            Description = "The message cannot be forwarded to its target.",
        })),
        _ => NativeInboundResult.Reject(exception),
    };

    public override void OnOutboundCredit(NativeLinkHandle link, bool drain)
    {
        ArgumentNullException.ThrowIfNull(link);
        if (Volatile.Read(ref _disposed) != 0 || link.IsLocalReceiver)
        {
            return;
        }

        DeliveryLink? state = GetOrCreateLink(link);
        if (state is null)
        {
            return;
        }

        if (drain)
        {
            lock (state.Gate)
            {
                state.DrainActive = true;
                state.Drained = true;
                state.PendingAllowWait = false;
                CancelWait(state);
            }
        }
        else
        {
            lock (state.Gate)
            {
                if (!state.DrainActive)
                {
                    state.Drained = false;
                }
            }
        }

        try
        {
            Pump(state, allowWait: !drain, isDrain: drain);
        }
        finally
        {
            if (drain)
            {
                // The library clears remaining credit and sends the drain flow as soon
                // as this callback returns. Never leave an asynchronous waiter behind.
                lock (state.Gate)
                {
                    state.DrainActive = false;
                    CancelWait(state);
                }
            }
        }
    }

    public override void OnOutboundDisposition(NativeLinkHandle link, Delivery delivery)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentNullException.ThrowIfNull(delivery);
        if (!_links.TryGetValue(link.Id, out DeliveryLink? state))
        {
            return;
        }

        if (delivery.Settled && state.Mode == ReceiveMode.ReceiveAndDelete)
        {
            // Settle-on-send links report local send completion through the
            // same disposition callback; there is no peer disposition to ack.
            return;
        }

        // A batch timeout can leave credit on a link with receiver settle mode
        // "second". With no pending receive, the SDK sends a settled Released
        // before the consumer sees the message.
        bool unclaimed = delivery is { Settled: true, State: Released } &&
            link.SettleType == SettleMode.SettleOnDispose;
        DeliveryState requested = delivery.State ?? AmqpConstants.ReleasedOutcome;
        Error? error = null;
        DeliveryState? sessionAcknowledgement = null;
        bool closeLockLost = false;
        bool succeeded = false;
        bool detachFault = false;
        bool closeConnectionFault = false;
        NativeOperation? operation = null;
        try
        {
            lock (state.Gate)
            {
                string key = TagKey(delivery.DeliveryTag);
                if (!state.Outstanding.TryGetValue(key, out Outstanding? outstanding))
                {
                    if (delivery.Settled)
                    {
                        // Settle-on-send links report local send completion through the
                        // same disposition callback; there is no peer disposition to ack.
                        return;
                    }

                    operation = StartSettlementOperation(state);
                    error = new Error { Condition = LockLostCondition };
                }
                else
                {
                    operation = StartSettlementOperation(state);
                    operation?.StartTrace(outstanding.Message.UserProperties);
                    bool retain = false;
                    bool injectedHandled = false;
                    NativeFaultDecision? injectedFault = Faults?.Intercept(FaultOperation.Settle, state.Queue.Name);
                    if (injectedFault is not null)
                    {
                        NativeFaultTelemetry.Mark(operation, injectedFault, "queue", state.Queue.Name);
                        injectedHandled = true;
                        switch (injectedFault.Type)
                        {
                            case FaultType.Latency:
                                NativeFaultManager.Wait(injectedFault, state.Link.Closed);
                                injectedHandled = false;
                                break;
                            case FaultType.ServerBusy:
                                error = NativeFaultErrors.ServerBusyError();
                                state.Outstanding[key] = outstanding;
                                break;
                            case FaultType.MessageLockLost:
                                ReleaseFaultedLock(outstanding);
                                error = NativeFaultErrors.MessageLockLostError();
                                state.Outstanding.Remove(key);
                                break;
                            case FaultType.SessionLockLost:
                                ReleaseFaultedLock(outstanding);
                                error = NativeFaultErrors.SessionLockLostError();
                                closeLockLost = state.IsSession;
                                state.Outstanding.Remove(key);
                                break;
                            case FaultType.DetachLink:
                                detachFault = true;
                                break;
                            case FaultType.CloseConnection:
                                closeConnectionFault = true;
                                break;
                        }
                    }

                    if (!injectedHandled && state.IsSession)
                    {
                        NativeSessionSettlementResult result = _sessions!.Settle(
                            state.Link, outstanding.LockToken, requested, Transactions, unclaimed);
                        error = result.Error;
                        sessionAcknowledgement = result.Acknowledgement;
                        closeLockLost = result.LockLost;
                        // Keep the outstanding lock for transactional dispositions so a
                        // rolled-back transaction can settle the same delivery again.
                        retain = requested is TransactionalState
                            ? !result.LockLost
                            : error is not null && !result.LockLost;
                    }
                    else if (!injectedHandled && requested is TransactionalState transactional)
                    {
                        if (Transactions is not { } transactions)
                        {
                            error = new Error
                            {
                                Condition = AmqpErrorCode.NotAllowed,
                                Description = "Transactions are not enabled.",
                            };
                            retain = true;
                        }
                        else
                        {
                            try
                            {
                                byte[] txnId = [.. transactional.TxnId.AsSpan()];
                                transactions.StageSettlement(
                                    link,
                                    txnId,
                                    outstanding.Queue,
                                    outstanding.LockToken,
                                    transactional);
                                // Keep the outstanding lock so a rolled-back transaction can
                                // settle the same delivery again with its original token.
                                retain = true;
                            }
                            catch (AmqpException exception)
                            {
                                error = exception.Error;
                                retain = true;
                            }
                            catch (SqliteException exception)
                            {
                                error = StorageError(exception);
                                retain = true;
                            }
                            catch (ObjectDisposedException)
                            {
                                error = new Error { Condition = LockLostCondition };
                            }
                            catch (ArgumentException)
                            {
                                error = new Error
                                {
                                    Condition = AmqpErrorCode.InvalidField,
                                    Description = "The disposition is invalid.",
                                };
                                retain = true;
                            }
                        }
                    }
                    else if (!injectedHandled)
                    {
                        try
                        {
                            IReadOnlyDictionary<string, object?>? propertiesToModify = requested switch
                            {
                                Rejected rejected => SettlementProperties(rejected.Error?.Info),
                                Modified modified => SettlementProperties(modified.MessageAnnotations),
                                _ => null,
                            };
                            BrokerMessage? updatedMessage = propertiesToModify is null
                                ? null
                                : AmqpMessageCodec.WithModifiedProperties(outstanding.Message, propertiesToModify);
                            SettlementResult result = requested switch
                            {
                                Accepted => outstanding.Queue.Complete(outstanding.LockToken),
                                Rejected rejected => outstanding.Queue.DeadLetter(
                                    outstanding.LockToken,
                                    DeadLetterInfo(rejected, DeadLetterReasonName) ?? "DeadLettered",
                                    DeadLetterInfo(rejected, DeadLetterDescriptionName),
                                    updatedMessage),
                                Modified { UndeliverableHere: true } => outstanding.Queue.Defer(
                                    outstanding.LockToken, updatedMessage),
                                Released when unclaimed => outstanding.Queue.RollbackUndeliveredLock(outstanding.LockToken),
                                _ => outstanding.Queue.Abandon(outstanding.LockToken, updatedMessage),
                            };
                            error = result switch
                            {
                                SettlementResult.Success => null,
                                SettlementResult.InvalidState => new Error
                                {
                                    Condition = AmqpErrorCode.NotAllowed,
                                    Description = "The message cannot be settled in its current state.",
                                },
                                _ => new Error { Condition = LockLostCondition },
                            };
                            retain = result == SettlementResult.InvalidState;
                        }
                        catch (SqliteException exception)
                        {
                            error = StorageError(exception);
                            retain = true;
                        }
                        catch (ObjectDisposedException)
                        {
                            error = new Error { Condition = LockLostCondition };
                        }
                        catch (ArgumentException)
                        {
                            error = new Error
                            {
                                Condition = AmqpErrorCode.InvalidField,
                                Description = "The disposition is invalid.",
                            };
                            retain = true;
                        }
                        catch (InvalidDataException)
                        {
                            error = new Error
                            {
                                Condition = AmqpErrorCode.InvalidField,
                                Description = "The message properties cannot be modified.",
                            };
                            retain = true;
                        }
                    }

                    if (injectedHandled)
                    {
                        // Fault handling already updated Outstanding or closed the link.
                    }
                    else if (retain)
                    {
                        state.Outstanding[key] = outstanding;
                    }
                    else
                    {
                        state.Outstanding.Remove(key);
                    }
                }

                if (!detachFault && !closeConnectionFault)
                {
                    DeliveryState acknowledgement = sessionAcknowledgement ?? SettlementAcknowledgement(requested, error);
                    bool settled = error is null && requested is not TransactionalState;
                    try
                    {
                        link.SettleOutbound(delivery, acknowledgement, settled);
                    }
                    catch (Exception exception) when (exception is AmqpException or InvalidOperationException or ObjectDisposedException)
                    {
                        // The peer detached or the connection closed while acknowledging.
                    }

                    succeeded = error is null;
                }
            }

            if (detachFault)
            {
                try
                {
                    link.Close(NativeFaultErrors.DetachForced());
                }
                catch (Exception exception) when (exception is AmqpException or InvalidOperationException or ObjectDisposedException)
                {
                    // The link already detached while reporting the injected fault.
                }
            }

            if (closeConnectionFault)
            {
                link.CloseConnection(NativeFaultErrors.ConnectionForced());
            }

            if (closeLockLost)
            {
                try
                {
                    link.Close(NativeSessions.SessionLockLost());
                }
                catch (Exception exception) when (exception is AmqpException or InvalidOperationException or ObjectDisposedException)
                {
                    // The link already detached while reporting the lost session lock.
                }
            }
        }
        finally
        {
            if (succeeded)
            {
                operation?.Succeed();
            }

            operation?.Dispose();
        }
    }

    public override void OnLinkClosed(NativeLinkHandle link, Exception? error)
    {
        ArgumentNullException.ThrowIfNull(link);
        if (link.Kind == NativeLinkKind.Session)
        {
            _sessions?.Release(link);
        }

        if (_links.TryRemove(link.Id, out DeliveryLink? state))
        {
            CloseState(state);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach (long id in _links.Keys.ToArray())
        {
            if (_links.TryRemove(id, out DeliveryLink? state))
            {
                if (state.IsSession)
                {
                    _sessions?.Release(state.Link);
                }

                CloseState(state);
            }
        }
    }

    private NativeInboundResult EnqueueInbound(NativeLinkHandle link, AmqpMessage message,
        NativeFaultDecision? fault)
    {
        if (link.Entity is not { } entity || entity.IsDeadLetter)
        {
            return NativeInboundResult.Reject(new AmqpException(new Error
            {
                Condition = AmqpErrorCode.NotFound,
                Description = link.Entity is { } missing
                    ? $"The messaging entity '{missing.EntityName}' could not be found."
                    : "The messaging entity could not be found.",
            }));
        }

        MessageQueue queue = entity.Queue;
        NativeRouting? routing = Routing;
        NativeTopicRuntime? topic = null;
        if (routing is not null && routing.IsTopicBinding(entity, out NativeTopicRuntime runtime))
        {
            topic = runtime;
        }

        using NativeOperation? operation = NativeTelemetry.StartOperation(
            "publish",
            deferTrace: true,
            targetKind: topic is null ? "queue" : "topic",
            targetIdentity: topic?.Name ?? queue.Name);
        if (fault is not null)
        {
            NativeFaultTelemetry.Mark(operation, fault, topic is null ? "queue" : "topic", topic?.Name ?? queue.Name);
            switch (fault.Type)
            {
                case FaultType.ServerBusy:
                    return NativeInboundResult.Reject(NativeFaultErrors.ServerBusy());
                case FaultType.DetachLink:
                    link.Close(NativeFaultErrors.DetachForced());
                    return NativeInboundResult.Release();
                case FaultType.CloseConnection:
                    link.CloseConnection(NativeFaultErrors.ConnectionForced());
                    return NativeInboundResult.Release();
                case FaultType.Latency:
                case FaultType.MessageLockLost:
                case FaultType.SessionLockLost:
                    break;
                default:
                    break;
            }
        }

        byte[] encoded = ReadEncodedMessage(message);
        uint format = message.MessageFormat ?? AmqpMessageCodec.MessageFormat;
        IReadOnlyList<BrokerMessage> decoded = AmqpMessageCodec.DecodeOwnedSend(encoded, format);
        if (queue.History is { CaptureBodies: true })
        {
            decoded = [.. decoded.Select(item => NativeReader.StoredQueueMessage(queue, item))];
        }
        if (decoded.Count == 0)
        {
            throw new InvalidDataException("The AMQP batch must contain at least one message.");
        }

        operation?.StartTrace(decoded);

        if (NativeTransactions.TryGetTransactionId(message, out byte[] txnId))
        {
            if (Transactions is not { } transactions)
            {
                return NativeInboundResult.Reject(new AmqpException(new Error
                {
                    Condition = AmqpErrorCode.NotAllowed,
                    Description = "Transactions are not enabled.",
                }));
            }

            if (topic is not null)
            {
                transactions.StageTopicSend(link, txnId, entity.Address, routing!, topic, decoded);
            }
            else
            {
                transactions.StageSend(link, txnId, entity, decoded);
            }

            operation?.Succeed();
            return NativeInboundResult.Settle(
                NativeTransactions.AcceptedTransactionalState(txnId), settled: true);
        }

        if (topic is not null)
        {
            topic.Publisher.Publish(decoded);
            operation?.Succeed();
            return NativeInboundResult.Accept();
        }

        var batch = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>(decoded.Count);
        foreach (BrokerMessage item in decoded)
        {
            if (PartitionKeyValidation.Exception(item.PartitionKey, item.SessionId, requireSessionMatch: true) is { } partitionError)
            {
                return NativeInboundResult.Reject(partitionError);
            }

            if (queue.RequiresSession && string.IsNullOrWhiteSpace(item.SessionId))
            {
                return NativeInboundResult.Reject(new AmqpException(new Error
                {
                    Condition = AmqpErrorCode.InvalidField,
                    Description = "SessionId is required when sending to a session-enabled entity.",
                }));
            }

            batch.Add((queue, item, QueueSendValidation.EffectiveSchedule(queue, item)));
        }

        MessageQueue.EnqueueBatch(batch);
        operation?.Succeed();
        return NativeInboundResult.Accept();
    }

    private DeliveryLink? GetOrCreateLink(NativeLinkHandle link)
    {
        if (link.Entity is not { } entity)
        {
            return null;
        }

        bool sessionLink = link.Kind == NativeLinkKind.Session && entity.RequiresSession;
        if ((link.Kind == NativeLinkKind.Session || entity.RequiresSession) &&
            (!sessionLink || _sessions is null))
        {
            // Session-owned links require the session attach hook and its leases.
            return null;
        }

        if (_links.TryGetValue(link.Id, out DeliveryLink? existing))
        {
            return existing;
        }

        if (Volatile.Read(ref _disposed) != 0 || !link.CanDeliver)
        {
            return null;
        }

        var state = new DeliveryLink(
            link,
            entity.Queue,
            link.SettleType == SettleMode.SettleOnSend ? ReceiveMode.ReceiveAndDelete : ReceiveMode.PeekLock,
            sessionLink);
        if (!_links.TryAdd(link.Id, state))
        {
            return _links.TryGetValue(link.Id, out existing) ? existing : null;
        }

        if (Volatile.Read(ref _disposed) != 0 || link.IsClosed)
        {
            _links.TryRemove(link.Id, out _);
            CloseState(state);
            return null;
        }

        return state;
    }

    private void Pump(DeliveryLink state, bool allowWait, bool isDrain = false)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        long version = 0;
        string? waitSessionId = null;
        CancellationTokenSource? waitCts = null;
        bool sessionLockLost = false;
        bool delayStarted = false;
        DelayedDelivery? startedDelay = null;
        CancellationTokenSource? delayCts = null;
        NativeFaultDecision? closeFault = null;
        lock (state.Gate)
        {
            if (state.Closed)
            {
                return;
            }

            // Settle-on-send links can invoke HandleOutboundDisposition -> OnOutboundCredit
            // synchronously on this same thread before TrySendDelivery returns. Coalesce
            // re-entrant requests iteratively so FIFO order, credit, and drain flags stay intact.
            if (state.Pumping)
            {
                state.PumpAgain = true;
                if (allowWait && !state.DrainActive && !state.Drained)
                {
                    state.PendingAllowWait = true;
                }

                return;
            }

            if (!isDrain && state.Drained)
            {
                return;
            }

            if (!state.Link.CanDeliver)
            {
                return;
            }

            state.Pumping = true;
            bool effectiveAllowWait = allowWait && !state.DrainActive && !state.Drained;
            bool needWait = false;
            try
            {
                while (true)
                {
                    state.PumpAgain = false;
                    needWait = false;
                    NativeLinkHandle link = state.Link;

                    if (state.Closed || !link.CanDeliver)
                    {
                        break;
                    }

                    if (state.Delayed is { Ready: true } pendingDelayed)
                    {
                        if (!link.CanDeliver || link.LinkCredit == 0 || !link.HasOutboundCapacity())
                        {
                            break;
                        }

                        state.Delayed = null;
                        if (!SendDelivery(state, pendingDelayed.Received, pendingDelayed.Decision))
                        {
                            break;
                        }
                    }

                    if (state.Delayed is not null)
                    {
                        break;
                    }

                    bool stopOuter = false;
                    while (link.CanDeliver && link.LinkCredit > 0 && link.HasOutboundCapacity())
                    {
                        if (!state.IsSession && Faults is null)
                        {
                            int available = (int)Math.Min(link.LinkCredit, (uint)link.AvailableOutboundCapacity);
                            if (available <= 0)
                            {
                                break;
                            }

                            if (available > 1)
                            {
                                IReadOnlyList<ReceivedMessage> batch;
                                try
                                {
                                    using (MessageQueue.AcquireLock(state.Queue))
                                    {
                                        version = state.Queue.ChangeVersion;
                                        batch = state.Queue.ReceiveBatchForDelivery(state.Mode, Math.Min(available, 256));
                                    }
                                }
                                catch (ObjectDisposedException)
                                {
                                    return;
                                }

                                if (batch.Count == 0)
                                {
                                    needWait = effectiveAllowWait && link.CanDeliver && link.LinkCredit > 0 && link.HasOutboundCapacity();
                                    break;
                                }

                                bool stopBatch = false;
                                for (int i = 0; i < batch.Count; i++)
                                {
                                    if (!link.CanDeliver)
                                    {
                                        ReleaseUndeliveredBatch(state, batch, i);
                                        stopBatch = true;
                                        break;
                                    }

                                    if (!SendDelivery(state, batch[i], injectedFault: null, releaseOnFailure: false))
                                    {
                                        ReleaseUndeliveredBatch(state, batch, i);
                                        stopBatch = true;
                                        break;
                                    }
                                }

                                if (stopBatch)
                                {
                                    stopOuter = true;
                                    break;
                                }

                                continue;
                            }
                        }

                        ReceivedMessage? received = null;
                        bool empty = false;
                        try
                        {
                            if (state.IsSession)
                            {
                                NativeSessionReceiveResult result = _sessions!.TryReceive(link, state.Mode);
                                version = result.Version;
                                if (result.Outcome == NativeSessionReceiveOutcome.Inactive)
                                {
                                    return;
                                }

                                if (result.Outcome == NativeSessionReceiveOutcome.LockLost)
                                {
                                    sessionLockLost = true;
                                    break;
                                }

                                if (result.Outcome == NativeSessionReceiveOutcome.Received &&
                                    result.Message is not null && result.Lease is not null)
                                {
                                    received = result.Message;
                                }
                                else
                                {
                                    waitSessionId = result.Lease?.SessionId;
                                    empty = true;
                                }
                            }
                            else
                            {
                                using (MessageQueue.AcquireLock(state.Queue))
                                {
                                    version = state.Queue.ChangeVersion;
                                    received = state.Queue.ReceiveForDelivery(state.Mode);
                                }

                                empty = received is null;
                            }
                        }
                        catch (ObjectDisposedException)
                        {
                            return;
                        }

                        if (empty)
                        {
                            needWait = effectiveAllowWait && link.CanDeliver && link.LinkCredit > 0 && link.HasOutboundCapacity();
                            break;
                        }

                        NativeFaultDecision? receiveFault = Faults?.Intercept(FaultOperation.Receive, state.Queue.Name);
                        bool stopPumping = false;
                        if (receiveFault is not null)
                        {
                            switch (receiveFault.Type)
                            {
                                case FaultType.Latency:
                                    var delayed = new DelayedDelivery(received!, receiveFault);
                                    var cts = CancellationTokenSource.CreateLinkedTokenSource(link.Closed);
                                    state.Delayed = delayed;
                                    state.DelayCts = cts;
                                    startedDelay = delayed;
                                    delayCts = cts;
                                    delayStarted = true;
                                    stopPumping = true;
                                    break;
                                case FaultType.ServerBusy:
                                case FaultType.DetachLink:
                                case FaultType.CloseConnection:
                                    ReleaseUndelivered(state, received!, delivery: null);
                                    closeFault = receiveFault;
                                    stopPumping = true;
                                    break;
                                default:
                                    stopPumping = !SendDelivery(state, received!, receiveFault);
                                    break;
                            }
                        }
                        else
                        {
                            stopPumping = !SendDelivery(state, received!, injectedFault: null);
                        }

                        if (stopPumping)
                        {
                            stopOuter = true;
                            break;
                        }
                    }

                    if (stopOuter || sessionLockLost || delayStarted || closeFault is not null)
                    {
                        break;
                    }

                    if (!state.PumpAgain)
                    {
                        break;
                    }

                    if (state.PendingAllowWait && !state.DrainActive && !state.Drained)
                    {
                        effectiveAllowWait = true;
                    }

                    state.PendingAllowWait = false;
                }

                if (needWait && effectiveAllowWait && !state.Closed && !state.DrainActive && !state.Drained &&
                    Volatile.Read(ref _disposed) == 0 && state.Link.CanDeliver && state.Link.LinkCredit > 0)
                {
                    waitCts = TryReserveWait(state);
                }
            }
            finally
            {
                state.Pumping = false;
                state.PumpAgain = false;
                state.PendingAllowWait = false;
            }
        }

        if (sessionLockLost)
        {
            CloseSessionLockLost(state);
            return;
        }

        if (delayStarted && startedDelay is not null && delayCts is not null)
        {
            _ = DelayThenPumpAsync(state, startedDelay, delayCts);
            return;
        }

        if (closeFault is not null)
        {
            using NativeOperation? operation = NativeFaultTelemetry.StartForFault(
                closeFault, "receive", "queue", state.Queue.Name);
            try
            {
                switch (closeFault.Type)
                {
                    case FaultType.ServerBusy:
                        state.Link.Close(NativeFaultErrors.ServerBusy());
                        break;
                    case FaultType.DetachLink:
                        state.Link.Close(NativeFaultErrors.DetachForced());
                        break;
                    case FaultType.CloseConnection:
                        state.Link.CloseConnection(NativeFaultErrors.ConnectionForced());
                        break;
                }
            }
            catch (Exception exception) when (exception is AmqpException or InvalidOperationException or ObjectDisposedException)
            {
                // The link already detached while reporting the injected fault.
            }

            return;
        }

        if (waitCts is not null)
        {
            _ = WaitAndPumpAsync(state, version, waitSessionId, waitCts);
        }
    }

    private async Task DelayThenPumpAsync(DeliveryLink state, DelayedDelivery delayed,
        CancellationTokenSource cts)
    {
        try
        {
            var delay = TimeSpan.FromMilliseconds(Math.Min(delayed.Decision.DelayMilliseconds,
                FaultRuleValidation.MaxDelayMilliseconds));
            await Task.Delay(delay, cts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }
        finally
        {
            cts.Dispose();
        }

        lock (state.Gate)
        {
            if (!ReferenceEquals(state.Delayed, delayed))
            {
                return;
            }

            state.DelayCts = null;
            delayed.Ready = true;
        }

        try
        {
            Pump(state, allowWait: true);
        }
        catch (ObjectDisposedException)
        {
            // The queue was disposed while the delayed delivery was completing.
        }
    }

    private void CloseSessionLockLost(DeliveryLink state)
    {
        if (_links.TryGetValue(state.Link.Id, out DeliveryLink? current) && ReferenceEquals(current, state))
        {
            _links.TryRemove(state.Link.Id, out _);
        }

        _sessions?.Release(state.Link);
        CloseState(state);
        try
        {
            state.Link.Close(NativeSessions.SessionLockLost());
        }
        catch (Exception exception) when (exception is AmqpException or InvalidOperationException or ObjectDisposedException)
        {
            // The link already detached while reporting the lost session lock.
        }
    }

    private static bool SendDelivery(
        DeliveryLink state,
        ReceivedMessage received,
        NativeFaultDecision? injectedFault,
        bool releaseOnFailure = true)
    {
        AmqpMessage delivery;
        using (NativeOperation? receive = NativeTelemetry.StartOperation(
            "receive", deferTrace: true, targetKind: "queue", targetIdentity: state.Queue.Name))
        {
            receive?.StartTrace(received.UserProperties);
            if (injectedFault is not null)
            {
                NativeFaultTelemetry.Mark(receive, injectedFault, "queue", state.Queue.Name);
            }

            try
            {
                delivery = AmqpMessageCodec.CreateDelivery(received);
            }
            catch (Exception exception) when (exception is not (OutOfMemoryException or OperationCanceledException))
            {
                if (releaseOnFailure)
                {
                    ReleaseUndelivered(state, received, delivery: null);
                }

                return false;
            }

            receive?.Succeed();
        }

        string? lockToken = received.LockToken;
        string? tagKey = null;
        if (lockToken is not null)
        {
            tagKey = TagKey(delivery.DeliveryTag);
            state.Outstanding.Add(tagKey, new Outstanding(state.Queue, lockToken, received.Message));
        }

        bool sent;
        try
        {
            sent = state.Link.TrySendDelivery(delivery);
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or OperationCanceledException))
        {
            sent = false;
        }

        if (sent)
        {
            return true;
        }

        if (lockToken is not null && tagKey is not null)
        {
            state.Outstanding.Remove(tagKey);
        }

        if (releaseOnFailure)
        {
            ReleaseUndelivered(state, received, delivery);
        }
        else
        {
            delivery.Dispose();
        }

        return false;
    }

    private static void ReleaseUndeliveredBatch(DeliveryLink state, IReadOnlyList<ReceivedMessage> batch, int startIndex)
    {
        if (startIndex >= batch.Count)
        {
            return;
        }

        if (state.Mode == ReceiveMode.PeekLock)
        {
            var tokens = new List<string>(batch.Count - startIndex);
            for (int i = startIndex; i < batch.Count; i++)
            {
                if (batch[i].LockToken is { } lockToken)
                {
                    tokens.Add(lockToken);
                }
            }

            if (tokens.Count == 0)
            {
                return;
            }

            try
            {
                state.Queue.RollbackUndeliveredLocks(tokens);
            }
            catch (Exception exception) when (exception is ObjectDisposedException or InvalidOperationException or SqliteException)
            {
                // The entity or link is already shutting down.
            }

            return;
        }

        var unsent = new List<ReceivedMessage>(batch.Count - startIndex);
        for (int i = startIndex; i < batch.Count; i++)
        {
            unsent.Add(batch[i]);
        }

        try
        {
            state.Queue.RestoreUndeliveredDeleted(unsent);
        }
        catch (Exception exception) when (exception is ObjectDisposedException or InvalidOperationException or SqliteException)
        {
            // The entity or link is already shutting down.
        }
    }

    private static void ReleaseUndelivered(DeliveryLink state, ReceivedMessage received, AmqpMessage? delivery)
    {
        delivery?.Dispose();
        try
        {
            if (received.LockToken is { } lockToken)
            {
                state.Queue.RollbackUndeliveredLock(lockToken);
            }
            else
            {
                // Receive-and-delete already removed the entry; restore it at its original
                // sequence number without re-running duplicate detection.
                state.Queue.RestoreUndeliveredDeleted([received]);
            }
        }
        catch (Exception exception) when (exception is ObjectDisposedException or InvalidOperationException or SqliteException)
        {
            // The entity or link is already shutting down.
        }
    }

    private CancellationTokenSource? TryReserveWait(DeliveryLink state)
    {
        lock (state.WaitGate)
        {
            if (state.Closed || state.DrainActive || state.Drained ||
                Volatile.Read(ref _disposed) != 0 || state.WaitCts is not null)
            {
                return null;
            }

            if (!state.Link.CanDeliver || state.Link.LinkCredit == 0)
            {
                return null;
            }

            var cts = CancellationTokenSource.CreateLinkedTokenSource(state.Link.Closed);
            state.WaitCts = cts;
            return cts;
        }
    }

    private async Task WaitAndPumpAsync(DeliveryLink state, long version, string? sessionId, CancellationTokenSource cts)
    {
        try
        {
            if (cts.IsCancellationRequested)
            {
                return;
            }

            if (sessionId is not null)
            {
                await state.Queue.WaitForSessionChangeAsync(sessionId, version, timeout: null, cts.Token).ConfigureAwait(false);
            }
            else
            {
                await state.Queue.WaitForChangeAsync(version, timeout: null, cts.Token).ConfigureAwait(false);
            }

            if (cts.IsCancellationRequested)
            {
                return;
            }
        }
        catch (OperationCanceledException)
        {
            return;
        }
        catch (ObjectDisposedException)
        {
            return;
        }
        finally
        {
            lock (state.WaitGate)
            {
                if (ReferenceEquals(state.WaitCts, cts))
                {
                    state.WaitCts = null;
                }
            }

            cts.Dispose();
        }

        // WaitForChangeAsync observed a new queue version or deadline. Re-enter the
        // synchronous credit-bounded pump and arm another wait only if still needed.
        try
        {
            Pump(state, allowWait: true);
        }
        catch (ObjectDisposedException)
        {
            // The queue was disposed while the waiter was being scheduled.
        }
    }

    private static void CancelWait(DeliveryLink state)
    {
        CancellationTokenSource? cts;
        lock (state.WaitGate)
        {
            cts = state.WaitCts;
            state.WaitCts = null;
        }

        if (cts is null)
        {
            return;
        }

        try
        {
            cts.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // The waiter completed and disposed its token source concurrently.
        }
    }

    private static void CloseState(DeliveryLink state)
    {
        lock (state.Gate)
        {
            if (state.Closed)
            {
                return;
            }

            state.Closed = true;
            CancelWait(state);
            if (state.Delayed is { } delayed)
            {
                state.Delayed = null;
                if (state.DelayCts is { } delayCts)
                {
                    state.DelayCts = null;
                    try
                    {
                        delayCts.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                        // The delay completed concurrently and disposed its token source.
                    }
                }

                ReleaseUndelivered(state, delayed.Received, delivery: null);
            }

            foreach (Outstanding outstanding in state.Outstanding.Values)
            {
                try
                {
                    outstanding.Queue.ReleaseLock(outstanding.LockToken);
                }
                catch (Exception exception) when (exception is ObjectDisposedException or InvalidOperationException or SqliteException)
                {
                    // Lock release is best effort when the entity or store is gone.
                }
            }

            state.Outstanding.Clear();
        }
    }

    private static byte[] ReadEncodedMessage(AmqpMessage message)
    {
        try
        {
            var stream = message.ToStream();
            long position = stream.Position;
            try
            {
                stream.Position = 0;
                long length = stream.Length;
                if (length > AmqpMessageCodec.MaxMessageSize)
                {
                    throw new AmqpException(AmqpErrorCode.MessageSizeExceeded, "Encoded message exceeds 256 KiB.");
                }

                var owned = new byte[(int)length];
                stream.ReadExactly(owned, 0, owned.Length);
                return owned;
            }
            finally
            {
                stream.Position = position;
            }
        }
        catch (Exception exception) when (exception is InvalidOperationException or NotSupportedException or IOException)
        {
            try
            {
                return AmqpMessageCodec.Encode(message);
            }
            catch (InvalidDataException)
            {
                throw new AmqpException(AmqpErrorCode.MessageSizeExceeded, "Encoded message exceeds 256 KiB.");
            }
        }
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
                entry.Value is string value &&
                !string.IsNullOrEmpty(value))
            {
                return value;
            }
        }

        return null;
    }

    private static Dictionary<string, object?>? SettlementProperties(Fields? fields)
    {
        if (fields is not { Count: > 0 })
        {
            return null;
        }

        Dictionary<string, object?>? properties = null;
        foreach (KeyValuePair<MapKey, object> entry in fields)
        {
            string? key = entry.Key.Key switch
            {
                AmqpSymbol symbol => symbol.Value,
                string text => text,
                _ => null,
            };
            if (string.IsNullOrEmpty(key) ||
                key.StartsWith("x-opt-", StringComparison.Ordinal) ||
                string.Equals(key, DeadLetterReasonName, StringComparison.Ordinal) ||
                string.Equals(key, DeadLetterDescriptionName, StringComparison.Ordinal))
            {
                continue;
            }

            properties ??= [];
            properties[key] = entry.Value;
        }

        return properties;
    }

    private static DeliveryState SettlementAcknowledgement(DeliveryState requested, Error? error)
    {
        if (error is not null)
        {
            return new Rejected { Error = error };
        }

        if (requested is TransactionalState transactional)
        {
            return NativeTransactions.AcceptedTransactionalState(transactional.TxnId.AsSpan());
        }

        // Acknowledge the outcome type while keeping rejection metadata off the
        // acknowledgement. .NET treats a Rejected acknowledgement with error
        // details as a failed DeadLetterMessageAsync even after the broker moved
        // the message; Java and Go still expect the matching outcome type.
        return requested switch
        {
            Accepted => new Accepted(),
            Rejected => new Rejected(),
            Modified modified => new Modified { UndeliverableHere = modified.UndeliverableHere },
            _ => new Released(),
        };
    }

    private static void ReleaseFaultedLock(Outstanding outstanding)
    {
        try
        {
            outstanding.Queue.ReleaseLock(outstanding.LockToken);
        }
        catch (Exception exception) when (exception is ObjectDisposedException or InvalidOperationException or SqliteException)
        {
            // Releasing a simulated lost lock is best effort when the entity is gone.
        }
    }

    private static NativeOperation? StartSettlementOperation(DeliveryLink state) =>
        NativeTelemetry.StartOperation(
            "settlement", deferTrace: true, targetKind: "queue", targetIdentity: state.Queue.Name);

    private static Error StorageError(SqliteException exception) =>
        exception.SqliteErrorCode is 5 or 6
            ? new Error { Condition = ServerBusyCondition, Description = "Message storage is busy." }
            : new Error { Condition = AmqpErrorCode.InternalError, Description = "Message storage failed." };

    private static string TagKey(ArraySegment<byte> tag) =>
        tag.Array is null || tag.Count == 0
            ? string.Empty
            : Convert.ToHexString(tag.Array, tag.Offset, tag.Count);

    private sealed class DeliveryLink
    {
        public DeliveryLink(NativeLinkHandle link, MessageQueue queue, ReceiveMode mode, bool isSession)
        {
            Link = link;
            Queue = queue;
            Mode = mode;
            IsSession = isSession;
        }

        public NativeLinkHandle Link { get; }
        public MessageQueue Queue { get; }
        public ReceiveMode Mode { get; }
        public bool IsSession { get; }
        public Lock Gate { get; } = new();
        public Lock WaitGate { get; } = new();
        public Dictionary<string, Outstanding> Outstanding { get; } = [with(StringComparer.Ordinal)];
        public CancellationTokenSource? WaitCts { get; set; }
        public DelayedDelivery? Delayed { get; set; }
        public CancellationTokenSource? DelayCts { get; set; }
        public bool Closed { get; set; }
        public bool Pumping { get; set; }
        public bool PumpAgain { get; set; }
        public bool PendingAllowWait { get; set; }
        public bool DrainActive { get; set; }
        public bool Drained { get; set; }
    }

    private sealed class DelayedDelivery(ReceivedMessage received, NativeFaultDecision decision)
    {
        public ReceivedMessage Received { get; } = received;
        public NativeFaultDecision Decision { get; } = decision;
        public bool Ready { get; set; }
    }

    private sealed record Outstanding(
        MessageQueue Queue,
        string LockToken,
        BrokerMessage Message);
}
