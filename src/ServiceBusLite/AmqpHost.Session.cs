using Amqp;
using Amqp.Framing;
using Amqp.Listener;
using Amqp.Transactions;
using Amqp.Types;
using ServiceBusLite.Broker;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    internal const string SessionAttachAddress = "/$SESSION";
    private const string SessionFilterKey = "com.microsoft:session-filter";
    private const string NonExclusiveSessionFilterKey = "com.microsoft:non-exclusive-session-filter";
    private const string LockedUntilKey = "com.microsoft:locked-until-utc";
    private const string TimeoutKey = "com.microsoft:timeout";
    private readonly Dictionary<Connection, Dictionary<string, (string OwnerToken, ListenerLink Link)>> _sessionLinks =
        [with(ConnectionIdentityComparer.Instance)];
    private readonly Lock _sessionLinkSync = new();

    internal string? ResolveSessionOwner(Connection? connection, string? linkName)
    {
        if (connection is null || string.IsNullOrWhiteSpace(linkName))
        {
            return null;
        }

        lock (_sessionLinkSync)
        {
            if (!_sessionLinks.TryGetValue(connection, out var links) ||
                !links.TryGetValue(linkName, out var registration) ||
                registration.Link.IsClosed)
            {
                return null;
            }

            return registration.OwnerToken;
        }
    }

    private void RegisterSessionLink(ListenerLink link, string ownerToken)
    {
        lock (_sessionLinkSync)
        {
            var connection = link.Session.Connection;
            if (!_sessionLinks.TryGetValue(connection, out var links))
            {
                _sessionLinks[connection] = links = [with(StringComparer.Ordinal)];
            }

            links[link.Name] = (ownerToken, link);
        }
    }

    private void UnregisterSessionLink(ListenerLink link, string ownerToken)
    {
        lock (_sessionLinkSync)
        {
            var connection = link.Session.Connection;
            if (!_sessionLinks.TryGetValue(connection, out var links) ||
                !links.TryGetValue(link.Name, out var registration) ||
                !string.Equals(registration.OwnerToken, ownerToken, StringComparison.Ordinal))
            {
                return;
            }

            links.Remove(link.Name);
            if (links.Count == 0)
            {
                _sessionLinks.Remove(connection);
            }
        }
    }

    private sealed class HostLinkProcessor(SessionLinkProcessor sessions, CbsLinkProcessor cbs) : ILinkProcessor
    {
        public void Process(AttachContext context)
        {
            var attach = context.Attach;
            if (!attach.Role && attach.Target is Amqp.Transactions.Coordinator)
            {
                cbs.Process(context);
                return;
            }
            var address = attach.Role
                ? (attach.Source as Source)?.Address
                : (attach.Target as Target)?.Address;
            if (address == "$cbs")
            {
                cbs.Process(context);
                return;
            }
            if (attach.Role && attach.Source is Source source && SessionLinkProcessor.HasSessionFilter(source))
            {
                sessions.Process(context);
                return;
            }
            context.Complete(string.IsNullOrWhiteSpace(address)
                ? new Error(ErrorCode.InvalidField) { Description = "The address field cannot be empty." }
                : new Error(ErrorCode.NotFound) { Description = $"No processor was found at {address}." });
        }
    }

    private sealed class SessionLinkProcessor(AmqpHost host) : ILinkProcessor
    {
        public static bool HasSessionFilter(Source source) =>
            source.FilterSet is { } filters &&
            (HasFilter(filters, SessionFilterKey) || HasFilter(filters, NonExclusiveSessionFilterKey));

        private static bool HasFilter(Map filters, string name) =>
            filters.Keys.Any(key => string.Equals(key?.ToString(), name, StringComparison.Ordinal));

        private static bool TryReadExclusiveSessionId(Source source, out string? sessionId, out bool nonExclusive)
        {
            sessionId = null;
            nonExclusive = source.FilterSet is { } filters && HasFilter(filters, NonExclusiveSessionFilterKey);
            if (source.FilterSet is not { } set)
            {
                return false;
            }

            foreach (var pair in set)
            {
                if (!string.Equals(pair.Key?.ToString(), SessionFilterKey, StringComparison.Ordinal))
                {
                    continue;
                }

                if (pair.Value is not null and not string)
                {
                    throw new ArgumentException("Invalid session filter value.");
                }

                sessionId = pair.Value as string;
                return true;
            }
            return false;
        }

        private static bool TrySetSessionFilterValue(Source source, string sessionId)
        {
            if (source.FilterSet is not { } filters)
            {
                return false;
            }

            foreach (var key in filters.Keys.ToArray())
            {
                if (!string.Equals(key?.ToString(), SessionFilterKey, StringComparison.Ordinal))
                {
                    continue;
                }

                filters[key] = sessionId;
                return true;
            }
            return false;
        }

        private static long ReadTimeout(Attach attach)
        {
            if (attach.Properties is { } properties)
            {
                foreach (var pair in properties)
                {
                    if (!string.Equals(pair.Key?.ToString(), TimeoutKey, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    try
                    {
                        return Math.Max(0, Convert.ToInt64(pair.Value, System.Globalization.CultureInfo.InvariantCulture));
                    }
                    catch (Exception ex) when (ex is FormatException or InvalidCastException or OverflowException)
                    {
                        break;
                    }
                }
            }
            return 60_000;
        }

        public void Process(AttachContext context)
        {
            var attach = context.Attach;
            if (attach.Source is not Source source)
            {
                context.Complete(InvalidFilter());
                return;
            }
            string? requested;
            bool nonExclusive;
            try
            {
                if (!TryReadExclusiveSessionId(source, out requested, out nonExclusive) || nonExclusive)
                {
                    context.Complete(InvalidFilter(attach.LinkName));
                    return;
                }
            }
            catch (ArgumentException)
            {
                context.Complete(InvalidFilter(attach.LinkName));
                return;
            }

            var address = ResolveQueueAddress(attach, clientIsReceiver: true);
            MessageQueue? queue;
            var queues = host._queues;
            if (address is null || !queues.TryGetValue(MainQueuePath(address), out var endpoint) || endpoint.Deleted)
            {
                context.Complete(new Error(ErrorCode.NotFound) { Description = "The messaging entity could not be found." });
                return;
            }
            queue = address.EndsWith("/$DEADLETTERQUEUE", StringComparison.Ordinal)
                ? endpoint.DeadLetters!.Queue
                : endpoint.Queue;
            using (host.LockForwardingClosure(queue))
            {
                if (!queue.RequiresSession)
                {
                    context.Complete(new Error(ErrorCode.NotAllowed)
                    {
                        Description = "The messaging entity is not session-enabled."
                    });
                    return;
                }
                if (!queue.CanReceive)
                {
                    context.Complete(DisabledError());
                    return;
                }
            }

            var owner = Guid.NewGuid().ToString("N");
            if (requested is not null)
            {
                SessionAcquisition? lease;
                using (host.LockForwardingClosure(queue))
                {
                    if (!IsRegistered(host, queue))
                    {
                        context.Complete(new Error(ErrorCode.NotFound) { Description = "The messaging entity could not be found." });
                        return;
                    }
                    lease = queue.TryAcquireSession(requested, owner);
                }
                if (lease is null)
                {
                    context.Complete(new Error("com.microsoft:session-cannot-be-locked")
                    {
                        Description = "The session cannot be locked because another receiver holds it."
                    });
                    return;
                }
                CompleteSessionAttach(context, queue, lease, owner);
                return;
            }

            var timeoutMs = ReadTimeout(attach);
            SessionAcquisition? immediate;
            using (host.LockForwardingClosure(queue))
            {
                if (!host.IsReady)
                {
                    context.Complete(new Error(ErrorCode.InternalError) { Description = "Broker is not ready." });
                    return;
                }
                if (!IsRegistered(host, queue))
                {
                    context.Complete(new Error(ErrorCode.NotFound) { Description = "The messaging entity could not be found." });
                    return;
                }
                immediate = queue.AcquireNextSession(owner);
            }
            if (immediate is not null)
            {
                CompleteSessionAttach(context, queue, immediate, owner);
                return;
            }
            _ = WaitForNextSessionAsync(context, queue, owner, timeoutMs);
        }

        private static bool IsRegistered(AmqpHost host, MessageQueue queue)
        {
            var queues = host._queues;
            return queues.Values.Any(endpoint =>
                ReferenceEquals(endpoint.Queue, queue) || ReferenceEquals(endpoint.DeadLetters?.Queue, queue));
        }

        private async Task WaitForNextSessionAsync(AttachContext context, MessageQueue queue, string owner, long timeoutMs)
        {
            var clock = host._timeProvider;
            var started = clock.GetTimestamp();
            using var closed = new CancellationTokenSource();
            try
            {
                context.Link.AddClosedCallback((_, _) =>
                {
                    try
                    {
                        closed.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                });
                while (true)
                {
                    if (host._disposed || !host._started)
                    {
                        return;
                    }

                    if (context.Link.IsClosed)
                    {
                        return;
                    }

                    SessionAcquisition? lease = null;
                    long version = 0;
                    using (host.LockForwardingClosure(queue))
                    {
                        if (host._disposed || !host._started)
                        {
                            return;
                        }

                        version = queue.ChangeVersion;
                        if (IsRegistered(host, queue))
                        {
                            lease = queue.AcquireNextSession(owner);
                        }
                    }
                    if (lease is not null)
                    {
                        CompleteSessionAttach(context, queue, lease, owner);
                        return;
                    }

                    var remaining = timeoutMs - (long)clock.GetElapsedTime(started).TotalMilliseconds;
                    if (remaining <= 0)
                    {
                        context.Complete(new Error("com.microsoft:timeout")
                        {
                            Description = "No unlocked session with active messages is available."
                        });
                        return;
                    }
                    try
                    {
                        await queue.WaitForChangeAsync(version, TimeSpan.FromMilliseconds(remaining), closed.Token)
                            .ConfigureAwait(false);
                    }
                    catch (ObjectDisposedException)
                    {
                        if (context.Link.IsClosed || host._disposed || !host._started)
                        {
                            return;
                        }

                        // The entity was removed while waiting; keep the request bounded by its timeout.
                        try
                        {
                            var retry = Math.Min(remaining, 60_000);
                            await Task.Delay(TimeSpan.FromMilliseconds(retry), closed.Token).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            return;
                        }
                    }
                    catch (OperationCanceledException) when (closed.IsCancellationRequested)
                    {
                        return;
                    }
                }
            }
            catch (Exception ex) when (ex is ObjectDisposedException or AmqpException or InvalidOperationException)
            {
                // The connection or link closed while waiting for a session.
            }
        }

        private void CompleteSessionAttach(AttachContext context, MessageQueue queue, SessionAcquisition lease, string owner)
        {
            var source = new SessionMessageSource(host, queue, lease.SessionId, owner, context.Link);
            try
            {
                if (context.Link.IsClosed)
                {
                    source.Release();
                    return;
                }
                if (context.Attach.Source is Source attachSource)
                {
                    TrySetSessionFilterValue(attachSource, lease.SessionId);
                }

                context.Attach.Properties ??= [];
                context.Attach.Properties[new Symbol(LockedUntilKey)] = lease.LockedUntil.UtcDateTime.Ticks;
                host.RegisterSessionLink(context.Link, owner);
                context.Link.AddClosedCallback((_, _) => source.Release());
                var address = ResolveQueueAddress(context.Attach, clientIsReceiver: true)!;
                var authorized = host.AuthorizeReceiver(source, address, source.Release);
                context.Complete(new DrainableSessionSource(source, authorized, context.Link), 0);
            }
            catch (Exception ex) when (ex is ObjectDisposedException or AmqpException or InvalidOperationException)
            {
                source.Release();
            }
        }

        private static string MainQueuePath(string address)
        {
            const string dlq = "/$DEADLETTERQUEUE";
            var path = address.EndsWith(dlq, StringComparison.Ordinal) ? address[..^dlq.Length] : address;
            return path[1..];
        }

        private static Error InvalidFilter(string? linkName = null) =>
            new(ErrorCode.NotAllowed)
            {
                Description = linkName is null
                    ? "Session filter is required."
                    : $"The link '{linkName}' contains invalid filter type. System only support Jms or Apache selector filter type."
            };

        internal static Error SessionLockLost() =>
            new("com.microsoft:session-lock-lost")
            {
                Description = "The session lock was lost."
            };

        internal static Error SessionCannotBeLocked() =>
            new("com.microsoft:session-cannot-be-locked")
            {
                Description = "The session cannot be locked because another receiver holds it."
            };

        private sealed class DrainableSessionSource(SessionMessageSource source, IMessageSource authorized, ListenerLink link)
            : SourceLinkEndpoint(authorized, link)
        {
            public override void OnFlow(FlowContext context)
            {
                // AMQPNetLite 2.5.5 skips the receive pump when a drain repeats
                // the current delivery limit. Acknowledge even with zero credit.
                source.SetCredit(context.Messages > 0);
                if (context.Link.IsDraining && context.Messages <= 0)
                {
                    context.Link.CompleteDrain();
                }
                else
                {
                    base.OnFlow(context);
                }
            }
        }

        private sealed class SessionMessageSource(
            AmqpHost host,
            MessageQueue queue,
            string sessionId,
            string owner,
            ListenerLink link) : IMessageSource
        {
            private bool _released;
            private bool _paused;

            public void SetCredit(bool hasCredit)
            {
                lock (queue.SyncRoot)
                {
                    if (hasCredit)
                    {
                        _paused = false;
                    }
                    else if (!link.IsClosed)
                    {
                        _paused = true;
                    }

                    queue.NotifyWaiters();
                }
            }

            public void Release()
            {
                using var queueScope = host.LockForwardingClosure(queue);
                lock (queue.SyncRoot)
                {
                    if (_released)
                    {
                        return;
                    }

                    _released = true;
                    try
                    {
                        if (queue.RequiresSession)
                        {
                            queue.ReleaseSessionLock(sessionId, owner);
                        }
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                    finally
                    {
                        host.UnregisterSessionLink(link, owner);
                        queue.NotifyWaiters();
                    }
                }
            }

            public async Task<ReceiveContext> GetMessageAsync(ListenerLink current)
            {
                var mode = current.SettleOnSend ? ReceiveMode.ReceiveAndDelete : ReceiveMode.PeekLock;
                try
                {
                    while (true)
                    {
                        long version;
                        ReceivedMessage? received;
                        bool lockLost;
                        using (host.LockForwardingClosure(queue))
                        {
                            version = queue.ChangeVersion;
                            received = TryReceive(mode, out lockLost);
                            if (!lockLost && received is null &&
                                (current.IsClosed || current.IsDraining || !CanWait(current)))
                            {
                                return null!;
                            }
                        }

                        if (lockLost)
                        {
                            CloseLockLost();
                            return null!;
                        }
                        if (received is not null)
                        {
                            return Delivery(current, received);
                        }

                        await queue.WaitForChangeAsync(version).ConfigureAwait(false);
                    }
                }
                catch (ObjectDisposedException)
                {
                    return null!;
                }
            }

            private bool CanWait(ListenerLink current)
            {
                lock (queue.SyncRoot)
                {
                    return !_released && !_paused && !link.IsClosed && !current.IsClosed;
                }
            }

            private ReceivedMessage? TryReceive(ReceiveMode mode, out bool lockLost)
            {
                // The caller holds the forwarding closure for the whole version/receive/CanWait scope.
                lock (queue.SyncRoot)
                {
                    lockLost = false;
                    if (_released || _paused || link.IsClosed)
                    {
                        return null;
                    }
                    if (!queue.TryReceiveSessionForDelivery(sessionId, owner, mode, out var received))
                    {
                        lockLost = true;
                        return null;
                    }
                    return received;
                }
            }

            private void CloseLockLost()
            {
                try
                {
                    if (!link.IsClosed)
                    {
                        link.Close(TimeSpan.Zero, SessionLockLost());
                    }
                }
                catch (Exception ex) when (ex is ObjectDisposedException or AmqpException or InvalidOperationException)
                {
                }
            }

            public void DisposeMessage(ReceiveContext receiveContext, DispositionContext dispositionContext)
            {
                using var operation = Telemetry.StartOperation("settlement", deferTrace: true, targetKind: "queue", targetIdentity: queue.Name);
                using var message = receiveContext.Message;
                operation?.StartTrace(message);
                var deliveryState = dispositionContext.DeliveryState;
                var outcome = deliveryState ?? new Released();
                Error? error = null;
                var lockLost = false;
                try
                {
                    if (receiveContext.UserToken is string token)
                    {
                        using var queueScope = host.LockForwardingClosure(queue);
                        lock (queue.SyncRoot)
                        {
                            if (deliveryState is TransactionalState)
                            {
                                error = new Error(ErrorCode.NotAllowed)
                                {
                                    Description = "Transactional settlement is not supported for session receivers."
                                };
                            }
                            else if (!queue.ValidateSessionLock(sessionId, owner))
                            {
                                lockLost = true;
                                error = SessionLockLost();
                            }
                            else
                            {
                                var result = outcome switch
                                {
                                    Accepted => queue.Complete(token),
                                    Rejected rejected => queue.DeadLetter(token,
                                        QueueEndpoint.DeadLetterInfo(rejected, "DeadLetterReason") ?? "DeadLettered",
                                        QueueEndpoint.DeadLetterInfo(rejected, "DeadLetterErrorDescription")),
                                    Modified { UndeliverableHere: true } => queue.Defer(token),
                                    _ => queue.Abandon(token)
                                };
                                error = result switch
                                {
                                    Broker.SettlementResult.Success => null,
                                    Broker.SettlementResult.InvalidState => new Error(ErrorCode.NotAllowed)
                                    {
                                        Description = "The message cannot be settled in its current state."
                                    },
                                    _ => SessionLockLost()
                                };
                                lockLost = result is not SettlementResult.Success and
                                    not SettlementResult.InvalidState;
                            }
                        }
                    }
                }
                catch (AmqpException exception)
                {
                    error = exception.Error;
                    lockLost = error.Condition == SessionLockLost().Condition;
                }
                catch (ObjectDisposedException)
                {
                    lockLost = true;
                    error = SessionLockLost();
                }
                catch (Microsoft.Data.Sqlite.SqliteException exception)
                {
                    error = AmqpStorageError.Create(exception);
                }
                var response = error is null && deliveryState is TransactionalState settledTransactional
                    ? new TransactionalState { TxnId = settledTransactional.TxnId, Outcome = new Accepted() }
                    : QueueEndpoint.SettlementAcknowledgement(outcome, error);
                dispositionContext.Link.DisposeMessage(message, response, true);
                if (lockLost)
                {
                    CloseLockLost();
                }

                if (error is null)
                {
                    operation?.Succeed();
                }
            }

            private ReceiveContext Delivery(ListenerLink current, ReceivedMessage received) =>
                CreateDeliveryContext(current, received, queue.Name);
        }
    }

    internal static ReceiveContext CreateDeliveryContext(ListenerLink link, ReceivedMessage received, string targetIdentity)
    {
        using var operation = Telemetry.StartOperation("receive", deferTrace: true, targetKind: "queue", targetIdentity: targetIdentity);
        var message = DecodeDelivery(received);
        operation?.StartTrace(message);
        var context = new ReceiveContext(link, message) { UserToken = received.LockToken };
        operation?.Succeed();
        return context;
    }
}
