using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Sessions;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class SessionHookTests
{
    private static readonly TimeSpan LockDuration = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task Explicit_attach_sets_owner_settings_and_releases_on_close()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var fixture = new SessionListenerFixture(queue, clock);
        AmqpConnection ownerConnection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession ownerSession = await SessionTestSupport.OpenSessionAsync(ownerConnection);
            ReceivingAmqpLink ownerLink = await SessionTestSupport.OpenReceiverLinkAsync(
                ownerSession, "owner-link", "sessions", "alpha");
            try
            {
                long connectionId = fixture.Events
                    .First(e => e.Kind == NativeConnectionEventKind.ConnectionOpened).ConnectionId;
                string? owner = fixture.Sessions.ResolveSessionOwner(connectionId, "owner-link");
                Assert.NotNull(owner);
                Assert.Null(fixture.Sessions.ResolveSessionOwner(connectionId + 1, "owner-link"));
                Assert.Null(fixture.Sessions.ResolveSessionOwner(connectionId, "forged-link"));
                Assert.Null(fixture.Sessions.ResolveSessionOwner(connectionId, null));
                Assert.Null(fixture.Sessions.ResolveSessionOwner(connectionId, " "));
                Assert.True(queue.ValidateSessionLock("alpha", owner!));
                Assert.Equal(1, fixture.Sessions.ActiveLeaseCount);

                Source responseSource = Assert.IsType<Source>(ownerLink.Settings.Source);
                Assert.Equal("alpha", SessionFilterValue(responseSource));
                Assert.NotNull(ownerLink.Settings.Properties);
                Assert.True(ownerLink.Settings.Properties.TryGetValue(
                    new AmqpSymbol(NativeSessions.LockedUntilKey), out object? lockedUntil));
                Assert.Equal(
                    SessionTestSupport.Now.Add(LockDuration).UtcDateTime.Ticks,
                    Convert.ToInt64(lockedUntil, System.Globalization.CultureInfo.InvariantCulture));

                AmqpConnection conflictConnection = await SessionTestSupport.ConnectAsync(fixture.Port);
                try
                {
                    AmqpSession conflictSession = await SessionTestSupport.OpenSessionAsync(conflictConnection);
                    AmqpException conflict = await Assert.ThrowsAsync<AmqpException>(() =>
                        SessionTestSupport.OpenReceiverLinkAsync(
                            conflictSession, "conflict-link", "sessions", "alpha"));
                    Assert.Equal(NativeSessions.SessionCannotBeLockedCondition, conflict.Error.Condition.Value);
                }
                finally
                {
                    await SessionTestSupport.CloseConnectionAsync(conflictConnection);
                }

                await SessionTestSupport.CloseLinkAsync(ownerLink);
                await SessionTestSupport.WaitUntilAsync(
                    () => fixture.Sessions.ActiveLeaseCount == 0, "session lease release");
                Assert.Null(fixture.Sessions.ResolveSessionOwner(connectionId, "owner-link"));
                Assert.False(queue.ValidateSessionLock("alpha", owner!));

                AmqpConnection nextConnection = await SessionTestSupport.ConnectAsync(fixture.Port);
                try
                {
                    AmqpSession nextSession = await SessionTestSupport.OpenSessionAsync(nextConnection);
                    ReceivingAmqpLink reacquired = await SessionTestSupport.OpenReceiverLinkAsync(
                        nextSession, "next-link", "sessions", "alpha");
                    Assert.Equal(1, fixture.Sessions.ActiveLeaseCount);
                    await SessionTestSupport.CloseLinkAsync(reacquired);
                }
                finally
                {
                    await SessionTestSupport.CloseConnectionAsync(nextConnection);
                }
            }
            finally
            {
                await SessionTestSupport.CloseLinkAsync(ownerLink);
            }
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(ownerConnection);
        }
    }

    [Fact]
    public async Task Next_available_waits_for_message_cancels_on_close_and_times_out()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var fixture = new SessionListenerFixture(queue, clock);
        AmqpConnection connection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await SessionTestSupport.OpenSessionAsync(connection);

            AmqpException timeout = await Assert.ThrowsAsync<AmqpException>(() =>
                SessionTestSupport.OpenReceiverLinkAsync(
                    session, "timeout-link", "sessions", null, timeoutMs: 250));
            Assert.Equal(NativeSessions.TimeoutCondition, timeout.Error.Condition.Value);
            Assert.Equal("No unlocked session with active messages is available.", timeout.Error.Description);
            Assert.Equal(0, fixture.Sessions.ActiveLeaseCount);

            Task<ReceivingAmqpLink> pending = SessionTestSupport.OpenReceiverLinkAsync(
                session, "wait-link", "sessions", null, timeoutMs: 5000);
            await Task.Delay(100);
            Assert.False(pending.IsCompleted);
            queue.Enqueue(SessionTestSupport.CreateMessage("late", "alpha"));
            ReceivingAmqpLink waited = await pending;
            try
            {
                Source source = Assert.IsType<Source>(waited.Settings.Source);
                Assert.Equal("alpha", SessionFilterValue(source));
                long connectionId = fixture.Events
                    .First(e => e.Kind == NativeConnectionEventKind.ConnectionOpened).ConnectionId;
                string? owner = fixture.Sessions.ResolveSessionOwner(connectionId, "wait-link");
                Assert.NotNull(owner);
                Assert.True(queue.ValidateSessionLock("alpha", owner!));
                Assert.True(waited.Settings.Properties!.TryGetValue(
                    new AmqpSymbol(NativeSessions.LockedUntilKey), out object? lockedUntil));
                Assert.Equal(
                    SessionTestSupport.Now.Add(LockDuration).UtcDateTime.Ticks,
                    Convert.ToInt64(lockedUntil, System.Globalization.CultureInfo.InvariantCulture));
            }
            finally
            {
                await SessionTestSupport.CloseLinkAsync(waited);
            }

            await SessionTestSupport.WaitUntilAsync(
                () => fixture.Sessions.ActiveLeaseCount == 0, "wait-link lease release");
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Next_available_cancels_when_the_link_connection_closes()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var fixture = new SessionListenerFixture(queue, clock);
        AmqpConnection connection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await SessionTestSupport.OpenSessionAsync(connection);
            ReceivingAmqpLink cancelLink = SessionTestSupport.CreateReceiverLink(
                session, "cancel-link", "sessions", null, timeoutMs: 5000);
            Task cancelOpen = cancelLink.OpenAsync(SessionTestSupport.CallTimeout);
            await Task.Delay(100);
            Assert.False(cancelOpen.IsCompleted);
            await SessionTestSupport.CloseConnectionAsync(connection);
            await Assert.ThrowsAnyAsync<Exception>(() => cancelOpen);
            Assert.Equal(0, fixture.Sessions.ActiveLeaseCount);

            queue.Enqueue(SessionTestSupport.CreateMessage("after-cancel", "alpha"));
            AmqpConnection nextConnection = await SessionTestSupport.ConnectAsync(fixture.Port);
            try
            {
                AmqpSession nextSession = await SessionTestSupport.OpenSessionAsync(nextConnection);
                ReceivingAmqpLink link = await SessionTestSupport.OpenReceiverLinkAsync(
                    nextSession, "after-cancel-link", "sessions", "alpha");
                Assert.Equal(1, fixture.Sessions.ActiveLeaseCount);
                await SessionTestSupport.CloseLinkAsync(link);
            }
            finally
            {
                await SessionTestSupport.CloseConnectionAsync(nextConnection);
            }
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Attach_enforces_ready_filter_and_session_enabled_errors()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var fixture = new SessionListenerFixture(queue, clock, isReady: () => false);
        AmqpConnection connection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await SessionTestSupport.OpenSessionAsync(connection);

            AmqpException notReady = await Assert.ThrowsAsync<AmqpException>(() =>
                SessionTestSupport.OpenReceiverLinkAsync(
                    session, "not-ready", "sessions", null, timeoutMs: 5000));
            Assert.Equal("amqp:internal-error", readyCondition(notReady));
            Assert.Equal("Broker is not ready.", notReady.Error.Description);

            AmqpException emptyFilter = await Assert.ThrowsAsync<AmqpException>(() =>
                SessionTestSupport.OpenReceiverLinkAsync(session, "empty-filter", "sessions", ""));
            Assert.Equal("amqp:not-allowed", emptyFilter.Error.Condition.Value);
            Assert.Equal("The link contains an invalid session filter.", emptyFilter.Error.Description);

            // Explicit acquisition does not depend on next-session readiness.
            ReceivingAmqpLink explicitLink = await SessionTestSupport.OpenReceiverLinkAsync(
                session, "explicit-ready", "sessions", "alpha");
            await SessionTestSupport.CloseLinkAsync(explicitLink);
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(connection);
        }

        using var plain = new MessageQueue("plain");
        using var plainFixture = new SessionListenerFixture(plain, clock);
        AmqpConnection plainConnection = await SessionTestSupport.ConnectAsync(plainFixture.Port);
        try
        {
            AmqpSession plainSession = await SessionTestSupport.OpenSessionAsync(plainConnection);
            AmqpException notSession = await Assert.ThrowsAsync<AmqpException>(() =>
                SessionTestSupport.OpenReceiverLinkAsync(
                    plainSession, "plain-link", "plain", "alpha"));
            Assert.Equal("amqp:not-allowed", notSession.Error.Condition.Value);
            Assert.Equal("The messaging entity is not session-enabled.", notSession.Error.Description);
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(plainConnection);
        }

        static string? readyCondition(AmqpException exception) => exception.Error.Condition.Value;
    }

    [Fact]
    public async Task Session_expiry_renewal_state_and_reacquisition_stay_owner_bound()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var fixture = new SessionListenerFixture(queue, clock);
        AmqpConnection firstConnection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession firstSession = await SessionTestSupport.OpenSessionAsync(firstConnection);
            ReceivingAmqpLink firstLink = await SessionTestSupport.OpenReceiverLinkAsync(
                firstSession, "alpha-owner", "sessions", "alpha", credit: 0);
            long firstConnectionId = fixture.Events
                .First(e => e.Kind == NativeConnectionEventKind.ConnectionOpened).ConnectionId;
            string firstOwner = fixture.Sessions.ResolveSessionOwner(firstConnectionId, "alpha-owner")!;
            Assert.NotNull(firstOwner);

            Assert.True(queue.TryGetSessionState("alpha", firstOwner, out byte[]? initial));
            Assert.Null(initial);
            byte[] state = [1, 2, 3];
            Assert.True(queue.TrySetSessionState("alpha", firstOwner, state));
            Assert.False(queue.TrySetSessionState("alpha", firstOwner + "-forged", state));
            Assert.True(queue.TryGetSessionState("alpha", firstOwner, out byte[]? stored));
            Assert.Equal(state, stored);

            clock.Advance(TimeSpan.FromSeconds(10));
            DateTimeOffset renewed = queue.RenewSessionLock("alpha", firstOwner)!.Value;
            Assert.Equal(SessionTestSupport.Now.AddSeconds(10).Add(LockDuration), renewed);
            Assert.Equal(renewed, queue.RenewSessionLock("alpha", firstOwner));

            clock.Advance(LockDuration + TimeSpan.FromSeconds(1));
            Assert.False(queue.ValidateSessionLock("alpha", firstOwner));
            Assert.Null(queue.RenewSessionLock("alpha", firstOwner));
            Assert.False(queue.TryGetSessionState("alpha", firstOwner, out _));
            Assert.False(queue.TrySetSessionState("alpha", firstOwner, state));
            // Owner resolution remains link-bound until close; the broker rejects
            // expired owner tokens with lock loss.
            Assert.Equal(firstOwner, fixture.Sessions.ResolveSessionOwner(firstConnectionId, "alpha-owner"));

            queue.Enqueue(SessionTestSupport.CreateMessage("after-expiry", "alpha"));
            await SessionTestSupport.WaitUntilAsync(
                () => fixture.Delivery.LastSessionLink is not null, "first session link");
            NativeSessionReceiveResult expiredReceive = fixture.Sessions.TryReceive(
                fixture.Delivery.LastSessionLink!, ReceiveMode.PeekLock);
            Assert.Equal(NativeSessionReceiveOutcome.LockLost, expiredReceive.Outcome);
            Assert.NotNull(expiredReceive.Lease);
            Assert.True(expiredReceive.Version > 0);

            AmqpConnection secondConnection = await SessionTestSupport.ConnectAsync(fixture.Port);
            try
            {
                AmqpSession secondSession = await SessionTestSupport.OpenSessionAsync(secondConnection);
                ReceivingAmqpLink secondLink = await SessionTestSupport.OpenReceiverLinkAsync(
                    secondSession, "alpha-next", "sessions", "alpha", credit: 0);
                try
                {
                    long secondConnectionId = fixture.Events
                        .Where(e => e.Kind == NativeConnectionEventKind.ConnectionOpened)
                        .Last().ConnectionId;
                    string secondOwner = fixture.Sessions.ResolveSessionOwner(secondConnectionId, "alpha-next")!;
                    Assert.NotNull(secondOwner);
                    Assert.NotEqual(firstOwner, secondOwner);
                    Assert.True(queue.ValidateSessionLock("alpha", secondOwner));
                    Assert.Equal(2, fixture.Sessions.ActiveLeaseCount);

                    await SessionTestSupport.CloseLinkAsync(firstLink);
                    await SessionTestSupport.WaitUntilAsync(
                        () => fixture.Sessions.ActiveLeaseCount == 1, "old lease release");
                    Assert.True(queue.ValidateSessionLock("alpha", secondOwner));
                    Assert.Equal(secondOwner, fixture.Sessions.ResolveSessionOwner(secondConnectionId, "alpha-next"));
                }
                finally
                {
                    await SessionTestSupport.CloseLinkAsync(secondLink);
                }
            }
            finally
            {
                await SessionTestSupport.CloseConnectionAsync(secondConnection);
            }
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(firstConnection);
        }
    }

    [Fact]
    public async Task Session_receive_and_settlement_preserve_outcomes_and_lock_loss()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
            MaxDeliveryCount = 5,
        }, clock);
        using var fixture = new SessionListenerFixture(queue, clock);
        AmqpConnection connection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await SessionTestSupport.OpenSessionAsync(connection);
            ReceivingAmqpLink link = await SessionTestSupport.OpenReceiverLinkAsync(
                session, "receive-owner", "sessions", "alpha", credit: 0);
            try
            {
                await SessionTestSupport.WaitUntilAsync(
                    () => fixture.Delivery.LastSessionLink is not null, "session link");
                NativeLinkHandle handle = fixture.Delivery.LastSessionLink!;
                Assert.True(fixture.Sessions.TryGetLease(handle, out NativeSessionLease lease));
                Assert.Equal("alpha", lease.SessionId);
                Assert.Equal("sessions", lease.EntityPath);

                NativeSessionReceiveResult empty = fixture.Sessions.TryReceive(handle, ReceiveMode.PeekLock);
                Assert.Equal(NativeSessionReceiveOutcome.Empty, empty.Outcome);
                Assert.Same(lease, empty.Lease);

                queue.Enqueue(SessionTestSupport.CreateMessage("m1", "alpha"));
                queue.Enqueue(SessionTestSupport.CreateMessage("m2", "alpha"));
                queue.Enqueue(SessionTestSupport.CreateMessage("m3", "alpha"));
                queue.Enqueue(SessionTestSupport.CreateMessage("m4", "alpha"));

                ReceivedMessage m1 = Receive(fixture.Sessions, handle, "m1");
                NativeSessionSettlementResult accepted = fixture.Sessions.Settle(
                    handle, m1.LockToken!, new Accepted());
                Assert.True(accepted.Success);
                Assert.IsType<Accepted>(accepted.Acknowledgement);

                ReceivedMessage m2 = Receive(fixture.Sessions, handle, "m2");
                var rejectedError = new Error
                {
                    Condition = "com.test:rejected",
                    Description = "session rejection",
                    Info = new Fields
                    {
                        [new AmqpSymbol("DeadLetterReason")] = "session-rejected",
                        [new AmqpSymbol("DeadLetterErrorDescription")] = "bad session message",
                    },
                };
                NativeSessionSettlementResult rejected = fixture.Sessions.Settle(
                    handle, m2.LockToken!, new Rejected { Error = rejectedError });
                Assert.True(rejected.Success);
                Assert.IsType<Rejected>(rejected.Acknowledgement);
                IReadOnlyList<ReceivedMessage> deadLetters = queue.DeadLetterQueue.Peek(10, 0, "alpha");
                ReceivedMessage dead = Assert.Single(deadLetters);
                Assert.Equal("m2", BodyValue(dead));
                Assert.Equal("session-rejected", dead.DeadLetterReason);
                Assert.Equal("bad session message", dead.DeadLetterDescription);

                ReceivedMessage m3 = Receive(fixture.Sessions, handle, "m3");
                NativeSessionSettlementResult deferred = fixture.Sessions.Settle(
                    handle, m3.LockToken!, new Modified { UndeliverableHere = true });
                Assert.True(deferred.Success);
                Modified deferredAck = Assert.IsType<Modified>(deferred.Acknowledgement);
                Assert.True(deferredAck.UndeliverableHere);
                IReadOnlyList<ReceivedMessage>? retrieved =
                    queue.RetrieveDeferredSession("alpha", lease.Owner, [m3.SequenceNumber], ReceiveMode.PeekLock);
                Assert.NotNull(retrieved);
                Assert.Equal("m3", BodyValue(Assert.Single(retrieved)));

                ReceivedMessage m4 = Receive(fixture.Sessions, handle, "m4");
                NativeSessionSettlementResult released = fixture.Sessions.Settle(
                    handle, m4.LockToken!, new Released());
                Assert.True(released.Success);
                Assert.IsType<Released>(released.Acknowledgement);
                ReceivedMessage redelivered = Receive(fixture.Sessions, handle, "m4");
                Assert.Equal(2, redelivered.DeliveryCount);
                Assert.True(fixture.Sessions.Settle(handle, redelivered.LockToken!, new Accepted()).Success);

                queue.Enqueue(SessionTestSupport.CreateMessage("m5", "alpha"));
                ReceivedMessage m5 = Receive(fixture.Sessions, handle, "m5");
                var transactional = new TransactionalState
                {
                    TxnId = new ArraySegment<byte>([1, 2]),
                    Outcome = new Accepted(),
                };
                NativeSessionSettlementResult unsupported = fixture.Sessions.Settle(
                    handle, m5.LockToken!, transactional);
                Assert.False(unsupported.Success);
                Assert.False(unsupported.LockLost);
                Assert.Equal("amqp:not-allowed", unsupported.Error!.Condition.Value);
                Assert.Equal(
                    "Transactional settlement is not supported for session receivers.",
                    unsupported.Error.Description);
                Assert.IsType<Rejected>(unsupported.Acknowledgement);
                NativeSessionSettlementResult afterReject = fixture.Sessions.Settle(
                    handle, m5.LockToken!, new Accepted());
                Assert.True(afterReject.Success);

                queue.Enqueue(SessionTestSupport.CreateMessage("m6", "alpha"));
                ReceivedMessage m6 = Receive(fixture.Sessions, handle, "m6");
                clock.Advance(LockDuration + TimeSpan.FromSeconds(1));
                NativeSessionSettlementResult lockLost = fixture.Sessions.Settle(
                    handle, m6.LockToken!, new Accepted());
                Assert.True(lockLost.LockLost);
                Assert.Equal(NativeSessions.SessionLockLostCondition, lockLost.Error!.Condition.Value);
                Assert.Equal("The session lock was lost.", lockLost.Error.Description);
                Assert.IsType<Rejected>(lockLost.Acknowledgement);
            }
            finally
            {
                await SessionTestSupport.CloseLinkAsync(link);
            }

            await SessionTestSupport.WaitUntilAsync(
                () => fixture.Sessions.ActiveLeaseCount == 0, "settlement link release");
            NativeLinkHandle? closedHandle = fixture.Delivery.LastSessionLink;
            if (closedHandle is not null)
            {
                // The last link handle is removed when closed; release is idempotent.
                Assert.False(fixture.Sessions.Release(closedHandle));
            }
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Session_delivery_is_fifo_per_session_and_disconnect_releases_messages()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        queue.Enqueue(SessionTestSupport.CreateMessage("a1", "alpha"));
        queue.Enqueue(SessionTestSupport.CreateMessage("b1", "beta"));
        queue.Enqueue(SessionTestSupport.CreateMessage("a2", "alpha"));
        using var fixture = new SessionListenerFixture(queue, clock);
        AmqpConnection connection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await SessionTestSupport.OpenSessionAsync(connection);
            ReceivingAmqpLink alpha = await SessionTestSupport.OpenReceiverLinkAsync(
                session, "alpha-link", "sessions", "alpha");
            using (AmqpMessage first = await SessionTestSupport.ReceiveAsync(alpha))
            {
                Assert.Equal("a1", AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(first)).Body.Value);
            }

            using (AmqpMessage second = await SessionTestSupport.ReceiveAsync(alpha))
            {
                Assert.Equal("a2", AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(second)).Body.Value);
            }

            long connectionId = fixture.Events
                .First(e => e.Kind == NativeConnectionEventKind.ConnectionOpened).ConnectionId;
            string alphaOwner = fixture.Sessions.ResolveSessionOwner(connectionId, "alpha-link")!;
            Assert.NotNull(alphaOwner);
            await SessionTestSupport.CloseConnectionAsync(connection);
            await SessionTestSupport.WaitUntilAsync(
                () => fixture.Sessions.ActiveLeaseCount == 0, "disconnect lease release");
            Assert.False(queue.ValidateSessionLock("alpha", alphaOwner));

            AmqpConnection nextConnection = await SessionTestSupport.ConnectAsync(fixture.Port);
            try
            {
                AmqpSession nextSession = await SessionTestSupport.OpenSessionAsync(nextConnection);
                ReceivingAmqpLink reacquired = await SessionTestSupport.OpenReceiverLinkAsync(
                    nextSession, "alpha-again", "sessions", "alpha");
                try
                {
                    using AmqpMessage redelivered = await SessionTestSupport.ReceiveAsync(reacquired);
                    AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(
                        AmqpMessageCodec.Encode(redelivered));
                    Assert.Equal("a1", envelope.Body.Value);
                }
                finally
                {
                    await SessionTestSupport.CloseLinkAsync(reacquired);
                }

                ReceivingAmqpLink beta = await SessionTestSupport.OpenReceiverLinkAsync(
                    nextSession, "beta-link", "sessions", "beta");
                try
                {
                    using AmqpMessage first = await SessionTestSupport.ReceiveAsync(beta);
                    Assert.Equal(
                        "b1",
                        AmqpMessageCodec.DecodeEnvelope(AmqpMessageCodec.Encode(first)).Body.Value);
                }
                finally
                {
                    await SessionTestSupport.CloseLinkAsync(beta);
                }
            }
            finally
            {
                await SessionTestSupport.CloseConnectionAsync(nextConnection);
            }
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Dispose_releases_active_session_leases()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var fixture = new SessionListenerFixture(queue, clock);
        AmqpConnection connection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await SessionTestSupport.OpenSessionAsync(connection);
            ReceivingAmqpLink link = await SessionTestSupport.OpenReceiverLinkAsync(
                session, "dispose-owner", "sessions", "alpha", credit: 0);
            long connectionId = fixture.Events
                .First(e => e.Kind == NativeConnectionEventKind.ConnectionOpened).ConnectionId;
            string owner = fixture.Sessions.ResolveSessionOwner(connectionId, "dispose-owner")!;
            Assert.NotNull(owner);
            Assert.True(queue.ValidateSessionLock("alpha", owner));

            fixture.Sessions.Dispose();
            Assert.Equal(0, fixture.Sessions.ActiveLeaseCount);
            Assert.Null(fixture.Sessions.ResolveSessionOwner(connectionId, "dispose-owner"));
            Assert.False(queue.ValidateSessionLock("alpha", owner));
            await SessionTestSupport.CloseLinkAsync(link);
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(connection);
        }
    }

    private static ReceivedMessage Receive(
        NativeSessions sessions,
        NativeLinkHandle handle,
        string expectedBody)
    {
        NativeSessionReceiveResult result = sessions.TryReceive(handle, ReceiveMode.PeekLock);
        Assert.Equal(NativeSessionReceiveOutcome.Received, result.Outcome);
        Assert.NotNull(result.Message);
        Assert.Equal(expectedBody, BodyValue(result.Message!));
        return result.Message!;
    }

    private static string? BodyValue(ReceivedMessage message) =>
        AmqpMessageCodec.DecodeEnvelope(message.Payload).Body.Value as string;

    private static string? SessionFilterValue(Source source)
    {
        Assert.NotNull(source.FilterSet);
        foreach (KeyValuePair<MapKey, object> pair in source.FilterSet)
        {
            if (string.Equals(pair.Key.ToString(), NativeSessions.SessionFilterKey, StringComparison.Ordinal))
            {
                return pair.Value as string;
            }
        }

        return null;
    }
}
