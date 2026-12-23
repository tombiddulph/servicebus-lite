using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using SettlementResult = ServiceBusLite.Management.SettlementResult;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private sealed partial class ManagementReader : IManagementReceiver
    {
        public IReceiveSession CreateSession() => new ReceiveSession(this, host._timeProvider);

        internal QueueLockScope LockQueue(MessageQueue queue) => host.LockForwardingClosure(queue);

        private sealed class ReceiveSession(ManagementReader reader, TimeProvider clock) : IReceiveSession
        {
            // Access only under the registration lock. Each DLQ has its own instance ID.
            private readonly Lock _gate = new();
            private readonly Dictionary<Guid, (Guid Queue, string Token, DateTimeOffset Until)> _locks = [];
            private bool _disposed;

            public void Dispose()
            {
                lock (_gate)
                {
                    _disposed = true;
                    _locks.Clear();
                }
            }

            private static ReceiveMode Mode(DeliveryMode mode, bool confirm) => (mode, confirm) switch
            {
                (DeliveryMode.PeekLock, false) => ReceiveMode.PeekLock,
                (DeliveryMode.ReceiveAndDelete, true) => ReceiveMode.ReceiveAndDelete,
                _ => throw Invalid()
            };

            private MessageQueue Target(EntityId entity, Subqueue subqueue, int needed = 0)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (entity?.Kind is not (EntityKind.Queue or EntityKind.Subscription))
                {
                    throw Invalid();
                }

                var queue = reader.Resolve(entity, subqueue);
                if (needed > 0 && _locks.Count + needed > 1000)
                {
                    var now = clock.GetUtcNow();
                    foreach (var (handle, owned) in _locks)
                    {
                        if (owned.Until <= now)
                        {
                            _locks.Remove(handle);
                        }
                    }

                    if (_locks.Count + needed > 1000)
                    {
                        throw new ManagementException(ManagementError.Busy, "Too many outstanding deliveries.");
                    }
                }
                return queue;
            }

            private Guid? Track(MessageQueue queue, ReceivedMessage message)
            {
                if (message.LockToken is not { } token)
                {
                    return null;
                }

                var handle = Guid.NewGuid();
                _locks.Add(handle, (queue.InstanceId, token, message.LockedUntil!.Value));
                return handle;
            }

            private static Delivery Decode(EntityId entity, Subqueue subqueue, ReceivedMessage message, Guid? handle)
            {
                // Decode the detached delivery itself: receive-and-delete has already removed it.
                var key = new MessageKey(entity, subqueue, message.SequenceNumber);
                var payload = message.PayloadMemory.ToArray();
                var row = new MessageSnapshot(message.SequenceNumber, message.State, message.DeliveryCount,
                    message.EnqueuedTime, message.ExpiresAt, message.LockedUntil, null, payload.Length,
                    payload, message.MessageId, message.Subject, message.DeadLetterReason,
                    message.DeadLetterDescription, message.ContentType, message.CorrelationId);
                try
                {
                    return new(ManagementEnvelope.Decode(Summary(key, row), row), handle);
                }
                catch (ManagementException)
                {
                    throw new ManagementException(ManagementError.Uncertain, "Receive committed but decoding failed.");
                }
            }

            public async Task<ReceiveResult> ReceiveAsync(ReceiveRequest request, CancellationToken cancellationToken)
            {
                if (request is null || request.MaxMessages is < 1 or > 100 || request.WaitSeconds is < 0 or > 30)
                {
                    throw Invalid();
                }

                var mode = Mode(request.Mode, request.ConfirmDelete);
                var waitMs = request.WaitSeconds * 1000;
                var started = clock.GetTimestamp();
                var items = new List<Delivery>();
                try
                {
                    while (items.Count < request.MaxMessages)
                    {
                        MessageQueue? waitQueue = null;
                        long version = 0;
                        var (message, handle) = reader.WithBroker<(ReceivedMessage?, Guid?)>(() =>
                        {
                            lock (_gate)
                            {
                                var queue = Target(request.Entity, request.Subqueue, mode == ReceiveMode.PeekLock ? 1 : 0);
                                RequireReceive(queue);
                                if (items.Count == 0 && waitMs > 0 &&
                                    (long)clock.GetElapsedTime(started).TotalMilliseconds >= waitMs)
                                {
                                    return default;
                                }

                                using var queueScope = reader.LockQueue(queue);
                                waitQueue = queue;
                                version = queue.ChangeVersion;
                                var received = Commit(() => queue.ReceiveForDelivery(mode));
                                return (received, received is null ? null : Track(queue, received));
                            }
                        }, cancellationToken);
                        if (message is not null)
                        {
                            items.Add(Decode(request.Entity, request.Subqueue, message, handle));
                            if (cancellationToken.IsCancellationRequested)
                            {
                                break;
                            }

                            continue;
                        }
                        if (items.Count > 0)
                        {
                            break;
                        }

                        var remaining = waitMs - (long)clock.GetElapsedTime(started).TotalMilliseconds;
                        if (remaining <= 0)
                        {
                            return new([], TimedOut: true);
                        }

                        if (waitQueue is null)
                        {
                            continue;
                        }

                        try
                        {
                            await waitQueue.WaitForChangeAsync(version, TimeSpan.FromMilliseconds(remaining), cancellationToken)
                                .ConfigureAwait(false);
                        }
                        catch (ObjectDisposedException)
                        {
                            // The entity was deleted or recreated; resolve it again on the next iteration.
                        }
                    }
                }
                catch (ManagementException ex) when (items.Count > 0)
                {
                    return new(items, Error: ex.Error);
                }
                return new(items);
            }

            public Task<ReceiveResult> ReceiveDeferredAsync(DeferredRequest request, CancellationToken cancellationToken)
            {
                if (request?.SequenceNumbers is not { Count: >= 1 and <= 100 })
                {
                    throw Invalid();
                }

                var sequences = request.SequenceNumbers.ToArray();
                if (sequences.Any(n => n <= 0) || sequences.Distinct().Count() != sequences.Length)
                {
                    throw Invalid();
                }

                var mode = Mode(request.Mode, request.ConfirmDelete);
                var batch = reader.WithBroker(() =>
                {
                    lock (_gate)
                    {
                        var queue = Target(request.Entity, request.Subqueue, mode == ReceiveMode.PeekLock ? sequences.Length : 0);
                        RequireReceive(queue);
                        using var queueScope = reader.LockQueue(queue);
                        var messages = Commit(() => queue.RetrieveDeferredForDelivery(sequences, mode));
                        if (messages.Count == 0)
                        {
                            throw new ManagementException(ManagementError.NotFound, "Deferred batch is unavailable.");
                        }

                        return messages.Select(m => (Message: m, Handle: Track(queue, m))).ToArray();
                    }
                }, cancellationToken);
                return Task.FromResult(new ReceiveResult([.. batch.Select(item =>
                    Decode(request.Entity, request.Subqueue, item.Message, item.Handle))]));
            }

            public Task<IReadOnlyList<SettlementResult>> SettleAsync(SettlementRequest request, CancellationToken cancellationToken)
            {
                if (request?.Handles is not { Count: >= 1 and <= 100 } || !Enum.IsDefined(request.Action))
                {
                    throw Invalid();
                }

                if (request.Action == SettlementAction.DeadLetter
                    ? request.Subqueue != Subqueue.Main || string.IsNullOrWhiteSpace(request.Reason)
                        || request.Reason.Length > 128 || request.Description?.Length > 4096
                    : request.Reason is not null || request.Description is not null)
                {
                    throw Invalid();
                }

                var results = new List<SettlementResult>(request.Handles.Count);
                foreach (var handle in request.Handles)
                {
                    try
                    {
                        results.Add(reader.WithBroker(() => Settle(request, handle), cancellationToken));
                    }
                    catch (ManagementException ex) when (ex.Error != ManagementError.InvalidRequest)
                    {
                        results.Add(new(handle, ex.Error switch
                        {
                            ManagementError.StaleTarget => SettlementOutcome.StaleTarget,
                            ManagementError.Busy => SettlementOutcome.Busy,
                            ManagementError.Uncertain => SettlementOutcome.Uncertain,
                            _ => SettlementOutcome.Unavailable
                        }));
                    }
                }
                return Task.FromResult<IReadOnlyList<SettlementResult>>(results);
            }

            private SettlementResult Settle(SettlementRequest request, Guid handle)
            {
                lock (_gate)
                {
                    var queue = Target(request.Entity, request.Subqueue);
                    if (!_locks.TryGetValue(handle, out var owned) || owned.Queue != queue.InstanceId)
                    {
                        return new(handle, SettlementOutcome.LockLost);
                    }

                    using var queueScope = reader.LockQueue(queue);
                    // The queue checks expiry and the current token at mutation time, including after renewal.
                    if (request.Action == SettlementAction.Renew)
                    {
                        if (Commit(() => queue.RenewLock(owned.Token)) is { } until)
                        {
                            _locks[handle] = (owned.Queue, owned.Token, until);
                            return new(handle, SettlementOutcome.Succeeded, until);
                        }
                        _locks.Remove(handle);
                        return new(handle, SettlementOutcome.LockLost);
                    }

                    var result = Commit(() => request.Action switch
                    {
                        SettlementAction.Complete => queue.Complete(owned.Token),
                        SettlementAction.Abandon => queue.Abandon(owned.Token),
                        SettlementAction.Defer => queue.Defer(owned.Token),
                        SettlementAction.DeadLetter => queue.DeadLetter(owned.Token, request.Reason!, request.Description),
                        _ => throw Invalid()
                    });
                    _locks.Remove(handle);
                    return new(handle, result == Broker.SettlementResult.Success
                        ? SettlementOutcome.Succeeded : SettlementOutcome.LockLost);
                }
            }
        }
    }
}
