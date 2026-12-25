using System.Collections.Concurrent;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Sessions;
using ServiceBusLite.Native.Transactions;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class SessionTransactionSettlementTests
{
    private static readonly TimeSpan LockDuration = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task Session_transactional_outcomes_commit_and_roll_back_via_native_sessions()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
            MaxDeliveryCount = 5,
        }, clock);
        using var destination = new MessageQueue("destination");
        using var fixture = SessionTransactionFixture.Start(clock, queue, destination);
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        AmqpConnection receiverConnection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession amqpSession = await SessionTestSupport.OpenSessionAsync(receiverConnection);
            ReceivingAmqpLink link = await SessionTestSupport.OpenReceiverLinkAsync(
                amqpSession, "tx-owner", "sessions", "alpha", credit: 0);
            try
            {
                await SessionTestSupport.WaitUntilAsync(
                    () => fixture.Delivery.LastSessionLink is not null, "session link");
                NativeLinkHandle handle = fixture.Delivery.LastSessionLink!;
                // Attach transactions on the coordinator connection via a sender handle.
                await client.OpenSenderAsync("destination");
                NativeLinkHandle txHandle = await fixture.Delivery.WaitForHandleAsync(
                    item => item.Kind == NativeLinkKind.Entity && item.ConnectionId != handle.ConnectionId);
                Assert.True(fixture.Sessions.TryGetLease(handle, out NativeSessionLease lease));
                Assert.True(fixture.Registry.TryGet("destination", out NativeEntityBinding destBinding));

                queue.Enqueue(SessionTestSupport.CreateMessage("complete-me", "alpha"));
                queue.Enqueue(SessionTestSupport.CreateMessage("abandon-me", "alpha"));
                queue.Enqueue(SessionTestSupport.CreateMessage("defer-me", "alpha"));
                queue.Enqueue(SessionTestSupport.CreateMessage("dlq-me", "alpha"));

                ReceivedMessage mComplete = Receive(fixture.Sessions, handle, "complete-me");
                ReceivedMessage mAbandon = Receive(fixture.Sessions, handle, "abandon-me");
                ReceivedMessage mDefer = Receive(fixture.Sessions, handle, "defer-me");
                ReceivedMessage mDlq = Receive(fixture.Sessions, handle, "dlq-me");

                var rejected = new Rejected
                {
                    Error = new Error
                    {
                        Condition = AmqpErrorCode.InternalError,
                        Info = new Fields
                        {
                            [new AmqpSymbol("DeadLetterReason")] = "tx-reason",
                            [new AmqpSymbol("DeadLetterErrorDescription")] = "tx-details",
                        },
                    },
                };

                // Stage on the same connection as the coordinator (txHandle).
                byte[] rollbackTxn = TxnId(await client.DeclareAsync());
                fixture.Transactions.StageSettlement(txHandle, rollbackTxn, queue, mComplete.LockToken!, Wrap(rollbackTxn, new Accepted()), lease.SessionId, lease.Owner);
                fixture.Transactions.StageSettlement(txHandle, rollbackTxn, queue, mAbandon.LockToken!, Wrap(rollbackTxn, new Released()), lease.SessionId, lease.Owner);
                fixture.Transactions.StageSettlement(txHandle, rollbackTxn, queue, mDefer.LockToken!, Wrap(rollbackTxn, new Modified { UndeliverableHere = true }), lease.SessionId, lease.Owner);
                fixture.Transactions.StageSettlement(txHandle, rollbackTxn, queue, mDlq.LockToken!, Wrap(rollbackTxn, rejected), lease.SessionId, lease.Owner);
                fixture.Transactions.StageSend(txHandle, rollbackTxn, destBinding, [SessionTestSupport.CreateMessage("rolled-back", "alpha")]);
                Assert.IsType<Accepted>(await client.DischargeAsync(rollbackTxn, fail: true));

                Assert.Equal(4, queue.Inspect().Counts.Locked);
                Assert.Empty(queue.DeadLetterQueue.Peek());
                Assert.Empty(destination.Peek());

                // Same lock tokens can be staged in a new transaction and committed atomically.
                byte[] commitTxn = TxnId(await client.DeclareAsync());
                fixture.Transactions.StageSettlement(txHandle, commitTxn, queue, mComplete.LockToken!, Wrap(commitTxn, new Accepted()), lease.SessionId, lease.Owner);
                fixture.Transactions.StageSettlement(txHandle, commitTxn, queue, mAbandon.LockToken!, Wrap(commitTxn, new Released()), lease.SessionId, lease.Owner);
                fixture.Transactions.StageSettlement(txHandle, commitTxn, queue, mDefer.LockToken!, Wrap(commitTxn, new Modified { UndeliverableHere = true }), lease.SessionId, lease.Owner);
                fixture.Transactions.StageSettlement(txHandle, commitTxn, queue, mDlq.LockToken!, Wrap(commitTxn, rejected), lease.SessionId, lease.Owner);
                fixture.Transactions.StageSend(txHandle, commitTxn, destBinding, [SessionTestSupport.CreateMessage("committed", "alpha")]);
                Assert.IsType<Accepted>(await client.DischargeAsync(commitTxn, fail: false));

                Assert.Equal(1, destination.Inspect().Counts.Active);
                ReceivedMessage sent = destination.Receive(ReceiveMode.PeekLock)!;
                Assert.Equal("committed", BodyValue(sent));
                Assert.Equal(SettlementResult.Success, destination.Complete(sent.LockToken!));

                ReceivedMessage redelivered = Receive(fixture.Sessions, handle, "abandon-me");
                Assert.Equal(2, redelivered.DeliveryCount);
                Assert.True(fixture.Sessions.Settle(handle, redelivered.LockToken!, new Accepted()).Success);

                IReadOnlyList<ReceivedMessage>? deferred =
                    queue.RetrieveDeferredSession("alpha", lease.Owner, [mDefer.SequenceNumber], ReceiveMode.PeekLock);
                Assert.NotNull(deferred);
                ReceivedMessage deferredMsg = Assert.Single(deferred);
                Assert.Equal("defer-me", BodyValue(deferredMsg));
                Assert.True(fixture.Sessions.Settle(handle, deferredMsg.LockToken!, new Accepted()).Success);

                ReceivedMessage dead = Assert.Single(queue.DeadLetterQueue.Peek(10, 0, "alpha"));
                Assert.Equal("dlq-me", BodyValue(dead));
                Assert.Equal("tx-reason", dead.DeadLetterReason);
                Assert.Equal("tx-details", dead.DeadLetterDescription);
                Assert.Equal(0, queue.Inspect().Counts.Active);
                Assert.Equal(0, queue.Inspect().Counts.Locked);
            }
            finally
            {
                await SessionTestSupport.CloseLinkAsync(link);
            }
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(receiverConnection);
        }
    }

    [Fact]
    public async Task NativeSessions_settle_stages_transactional_disposition_on_owning_connection()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var fixture = SessionTransactionFixture.Start(clock, queue);
        AmqpConnection connection = await SessionTestSupport.ConnectAsync(fixture.Port);
        try
        {
            AmqpSession session = await SessionTestSupport.OpenSessionAsync(connection);
            var coordinator = new SendingAmqpLink(session, new AmqpLinkSettings
            {
                LinkName = "coord-" + Guid.NewGuid().ToString("N"),
                Role = false,
                Source = new Source(),
                Target = new Coordinator(),
                InitialDeliveryCount = 0,
            });
            await coordinator.OpenAsync(SessionTestSupport.CallTimeout);
            ReceivingAmqpLink link = await SessionTestSupport.OpenReceiverLinkAsync(
                session, "same-conn-owner", "sessions", "alpha", credit: 0);
            try
            {
                await SessionTestSupport.WaitUntilAsync(
                    () => fixture.Delivery.LastSessionLink is not null, "session link");
                NativeLinkHandle handle = fixture.Delivery.LastSessionLink!;
                Declared declared = Assert.IsType<Declared>(
                    await TransactionTestClient.SendCommandAsync(coordinator, 49UL, [null]));
                byte[] txnId = TxnId(declared);

                queue.Enqueue(SessionTestSupport.CreateMessage("m1", "alpha"));
                ReceivedMessage m1 = Receive(fixture.Sessions, handle, "m1");

                // Passing null transactions fails closed with NotAllowed.
                NativeSessionSettlementResult disabled = fixture.Sessions.Settle(
                    handle, m1.LockToken!, Wrap(txnId, new Accepted()), transactions: null);
                Assert.False(disabled.Success);
                Assert.False(disabled.LockLost);
                Assert.Equal("amqp:not-allowed", disabled.Error!.Condition.Value);

                // Passing transactions stages on the owning connection and returns TransactionalState(Accepted).
                NativeSessionSettlementResult staged = fixture.Sessions.Settle(
                    handle, m1.LockToken!, Wrap(txnId, new Accepted()), fixture.Transactions);
                AssertStaged(staged, txnId);
                Assert.Equal(1, queue.Inspect().Counts.Locked);

                Assert.IsType<Accepted>(
                    await TransactionTestClient.SendCommandAsync(coordinator, 50UL, [txnId, false]));
                Assert.Equal(0, queue.Inspect().Counts.Active);
                Assert.Equal(0, queue.Inspect().Counts.Locked);
            }
            finally
            {
                await SessionTestSupport.CloseLinkAsync(link);
                await SessionTestSupport.CloseLinkAsync(coordinator);
            }
        }
        finally
        {
            await SessionTestSupport.CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Validation_rejects_wrong_session_owner_stale_token_and_expired_lock_at_stage_and_commit()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var destination = new MessageQueue("destination");
        using var fixture = SessionTransactionFixture.Start(clock, queue, destination);
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("destination");
        NativeLinkHandle txHandle = await fixture.Delivery.WaitForHandleAsync(
            item => item.Kind == NativeLinkKind.Entity);
        Assert.True(fixture.Registry.TryGet("destination", out NativeEntityBinding destBinding));

        queue.Enqueue(SessionTestSupport.CreateMessage("alpha-msg", "alpha"));
        queue.Enqueue(SessionTestSupport.CreateMessage("beta-msg", "beta"));
        Assert.NotNull(queue.TryAcquireSession("alpha", "owner-alpha"));
        Assert.NotNull(queue.TryAcquireSession("beta", "owner-beta"));
        Assert.True(queue.TryReceiveSession("alpha", "owner-alpha", ReceiveMode.PeekLock, out ReceivedMessage? alphaMsg));
        Assert.True(queue.TryReceiveSession("beta", "owner-beta", ReceiveMode.PeekLock, out ReceivedMessage? betaMsg));
        Assert.NotNull(alphaMsg);
        Assert.NotNull(betaMsg);

        byte[] stageTxn = TxnId(await client.DeclareAsync());

        // Missing owner/sessionId rejected.
        AmqpException missingOwner = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSettlement(txHandle, stageTxn, queue, alphaMsg.LockToken!, Wrap(stageTxn, new Accepted())));
        Assert.Equal(NativeSessions.SessionLockLostCondition, missingOwner.Error.Condition.Value);

        // Wrong owner rejected.
        AmqpException wrongOwner = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSettlement(txHandle, stageTxn, queue, alphaMsg.LockToken!, Wrap(stageTxn, new Accepted()), "alpha", "forged-owner"));
        Assert.Equal(NativeSessions.SessionLockLostCondition, wrongOwner.Error.Condition.Value);

        // Valid beta session lock with alpha message lock token rejected as message-lock-lost.
        AmqpException wrongSession = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSettlement(txHandle, stageTxn, queue, alphaMsg.LockToken!, Wrap(stageTxn, new Accepted()), "beta", "owner-beta"));
        Assert.Equal("com.microsoft:message-lock-lost", wrongSession.Error.Condition.Value);

        // Duplicate staging of the same lock token rejected.
        fixture.Transactions.StageSettlement(txHandle, stageTxn, queue, alphaMsg.LockToken!, Wrap(stageTxn, new Accepted()), "alpha", "owner-alpha");
        AmqpException dup = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSettlement(txHandle, stageTxn, queue, alphaMsg.LockToken!, Wrap(stageTxn, new Accepted()), "alpha", "owner-alpha"));
        Assert.Equal("amqp:illegal-state", dup.Error.Condition.Value);

        // Stage a send alongside the settlement, then expire the session lock before commit.
        fixture.Transactions.StageSend(txHandle, stageTxn, destBinding, [SessionTestSupport.CreateMessage("must-rollback", "alpha")]);
        clock.Advance(LockDuration + TimeSpan.FromSeconds(1));

        Rejected commitFailure = Assert.IsType<Rejected>(await client.DischargeAsync(stageTxn, fail: false));
        Assert.Equal(NativeSessions.SessionLockLostCondition, commitFailure.Error.Condition.Value);
        Assert.Empty(destination.Peek());
        Assert.Equal(2, queue.Inspect().Counts.Active);
        Assert.Equal(0, queue.Inspect().Counts.Locked);

        // Staging after expiry also fails closed.
        byte[] afterExpiryTxn = TxnId(await client.DeclareAsync());
        AmqpException expiredStage = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSettlement(txHandle, afterExpiryTxn, queue, alphaMsg.LockToken!, Wrap(afterExpiryTxn, new Accepted()), "alpha", "owner-alpha"));
        Assert.Equal(NativeSessions.SessionLockLostCondition, expiredStage.Error.Condition.Value);
        Assert.IsType<Accepted>(await client.DischargeAsync(afterExpiryTxn, fail: true));
    }

    [Fact]
    public async Task Coordinator_close_rolls_back_staged_session_settlement_and_preserves_lock()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var destination = new MessageQueue("destination");
        using var fixture = SessionTransactionFixture.Start(clock, queue, destination);
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("destination");
        NativeLinkHandle handle = await fixture.Delivery.WaitForHandleAsync(
            item => item.Kind == NativeLinkKind.Entity);
        Assert.True(fixture.Registry.TryGet("destination", out NativeEntityBinding destBinding));

        queue.Enqueue(SessionTestSupport.CreateMessage("held", "alpha"));
        Assert.NotNull(queue.TryAcquireSession("alpha", "owner-alpha"));
        Assert.True(queue.TryReceiveSession("alpha", "owner-alpha", ReceiveMode.PeekLock, out ReceivedMessage? msg));
        Assert.NotNull(msg);

        byte[] txn = TxnId(await client.DeclareAsync());
        fixture.Transactions.StageSettlement(handle, txn, queue, msg.LockToken!, Wrap(txn, new Accepted()), "alpha", "owner-alpha");
        fixture.Transactions.StageSend(handle, txn, destBinding, [SessionTestSupport.CreateMessage("discarded", "alpha")]);
        Assert.Equal(1, fixture.Transactions.PendingTransactionCount);

        await client.CloseCoordinatorAsync();
        await SessionTestSupport.WaitUntilAsync(() => fixture.Transactions.PendingTransactionCount == 0, "coordinator rollback");

        Assert.Empty(destination.Peek());
        Assert.Equal(1, queue.Inspect().Counts.Locked);
        Assert.True(queue.ValidateSessionMessageToken("alpha", "owner-alpha", msg.LockToken!));
        Assert.Equal(SettlementResult.Success, queue.Complete(msg.LockToken!));
    }

    [Fact]
    public async Task Session_settlement_respects_operation_limit_and_leaves_locks_intact()
    {
        var clock = new FixedTimeProvider(SessionTestSupport.Now);
        using var queue = new MessageQueue("sessions", new QueueOptions
        {
            RequiresSession = true,
            LockDuration = LockDuration,
        }, clock);
        using var fixture = SessionTransactionFixture.Start(clock, queue);
        await using var client = await TransactionTestClient.ConnectAsync(fixture.Port);
        await client.OpenSenderAsync("sessions");
        NativeLinkHandle handle = await fixture.Delivery.WaitForHandleAsync(
            item => item.Kind == NativeLinkKind.Entity);

        int count = NativeTransactions.MaxStagedOperationsPerTransaction + 1;
        var tokens = new List<string>(count);
        Assert.NotNull(queue.TryAcquireSession("alpha", "owner-alpha"));
        for (int index = 0; index < count; index++)
        {
            queue.Enqueue(SessionTestSupport.CreateMessage($"m-{index}", "alpha"));
            Assert.True(queue.TryReceiveSession("alpha", "owner-alpha", ReceiveMode.PeekLock, out ReceivedMessage? received));
            Assert.NotNull(received);
            tokens.Add(received.LockToken!);
        }

        byte[] txn = TxnId(await client.DeclareAsync());
        for (int index = 0; index < count - 1; index++)
        {
            fixture.Transactions.StageSettlement(
                handle, txn, queue, tokens[index], Wrap(txn, new Accepted()), "alpha", "owner-alpha");
        }

        AmqpException limit = Assert.Throws<AmqpException>(() =>
            fixture.Transactions.StageSettlement(
                handle, txn, queue, tokens[count - 1], Wrap(txn, new Accepted()), "alpha", "owner-alpha"));
        Assert.Equal("amqp:resource-limit-exceeded", limit.Error.Condition.Value);

        Rejected rejectedCommit = Assert.IsType<Rejected>(await client.DischargeAsync(txn, fail: false));
        Assert.Equal("amqp:resource-limit-exceeded", rejectedCommit.Error.Condition.Value);
        Assert.Equal(count, queue.Inspect().Counts.Locked);
    }

    private static TransactionalState Wrap(byte[] txnId, Outcome outcome) =>
        new() { TxnId = new ArraySegment<byte>(txnId), Outcome = outcome };

    private static void AssertStaged(NativeSessionSettlementResult result, byte[] txnId)
    {
        Assert.True(result.Success, result.Error?.Description);
        Assert.False(result.LockLost);
        TransactionalState ack = Assert.IsType<TransactionalState>(result.Acknowledgement);
        Assert.Equal(txnId, ack.TxnId.ToArray());
        Assert.IsType<Accepted>(ack.Outcome);
    }

    private static ReceivedMessage Receive(NativeSessions sessions, NativeLinkHandle handle, string expectedBody)
    {
        NativeSessionReceiveResult result = sessions.TryReceive(handle, ReceiveMode.PeekLock);
        Assert.Equal(NativeSessionReceiveOutcome.Received, result.Outcome);
        Assert.NotNull(result.Message);
        Assert.Equal(expectedBody, BodyValue(result.Message!));
        return result.Message!;
    }

    private static byte[] TxnId(Declared declared) => [.. declared.TxnId];

    private static string? BodyValue(ReceivedMessage message) =>
        AmqpMessageCodec.DecodeEnvelope(message.Payload).Body.Value as string;

    private sealed class SessionTxDeliveryHook(NativeSessions sessions) : NativeDeliveryHook
    {
        private readonly ConcurrentQueue<NativeLinkHandle> _handles = new();
        public NativeLinkHandle? LastSessionLink { get; private set; }

        public override void OnLinkOpened(NativeLinkHandle link)
        {
            _handles.Enqueue(link);
            if (link.Kind == NativeLinkKind.Session)
            {
                LastSessionLink = link;
            }
        }

        public override void OnLinkClosed(NativeLinkHandle link, Exception? error)
        {
            if (link.Kind == NativeLinkKind.Session)
            {
                sessions.Release(link);
            }
        }

        public override ValueTask<NativeInboundResult> OnInboundMessageAsync(
            NativeLinkHandle link,
            AmqpMessage message,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(NativeInboundResult.Reject(new AmqpException(
                AmqpErrorCode.NotImplemented, "Direct inbound delivery is not used in this test.")));

        public async Task<NativeLinkHandle> WaitForHandleAsync(Func<NativeLinkHandle, bool> predicate)
        {
            NativeLinkHandle? found = null;
            await SessionTestSupport.WaitUntilAsync(() =>
            {
                found = _handles.FirstOrDefault(h => !h.IsClosed && predicate(h));
                return found is not null;
            }, "link handle");
            return found!;
        }
    }

    private sealed class SessionTransactionFixture : IDisposable
    {
        private SessionTransactionFixture(
            int port,
            NativeEntityRegistry registry,
            NativeSessions sessions,
            NativeTransactions transactions,
            SessionTxDeliveryHook delivery,
            NativeListener listener)
        {
            Port = port;
            Registry = registry;
            Sessions = sessions;
            Transactions = transactions;
            Delivery = delivery;
            Listener = listener;
        }

        public int Port { get; }
        public NativeEntityRegistry Registry { get; }
        public NativeSessions Sessions { get; }
        public NativeTransactions Transactions { get; }
        public SessionTxDeliveryHook Delivery { get; }
        public NativeListener Listener { get; }

        public static SessionTransactionFixture Start(TimeProvider clock, params MessageQueue[] queues)
        {
            int port = SessionTestSupport.FreePort();
            var registry = new NativeEntityRegistry();
            foreach (MessageQueue queue in queues)
            {
                registry.Register(queue.Name, queue);
            }

            var sessions = new NativeSessions(registry, clock);
            var transactions = new NativeTransactions(new NativeTransactionOptions
            {
                TimeProvider = clock,
                Registry = registry,
            });
            var delivery = new SessionTxDeliveryHook(sessions);
            var listener = new NativeListener(
                new NativeListenerOptions
                {
                    Port = port,
                    ShutdownTimeout = TimeSpan.FromSeconds(2),
                    OperationTimeout = SessionTestSupport.CallTimeout,
                    TimeProvider = clock,
                },
                registry,
                new NativeListenerHooks
                {
                    SessionAttach = sessions,
                    Delivery = delivery,
                    Coordinator = transactions,
                });
            listener.Start();
            return new SessionTransactionFixture(port, registry, sessions, transactions, delivery, listener);
        }

        public void Dispose()
        {
            Listener.Dispose();
            Transactions.Dispose();
            Sessions.Dispose();
        }
    }
}
