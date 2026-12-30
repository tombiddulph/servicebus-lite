using System.Collections.Concurrent;
using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Transport;
using Xunit;
using static ServiceBusLite.Native.Tests.QueueDeliveryClient;

namespace ServiceBusLite.Native.Tests;

public sealed class TransportConcurrencyAndDeliveryRegressionTests
{
    [Fact]
    public async Task ReceiveAndDelete_500_credit_delivers_exact_FIFO_order_without_reentrant_pump_reordering()
    {
        const int messageCount = 500;
        using var queue = new MessageQueue("orders");
        for (int i = 0; i < messageCount; i++)
        {
            queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage($"rad-{i:D4}", $"payload-{i:D4}")));
        }

        using var fixture = QueueDeliveryFixture.Start(
            registry => registry.Register("orders", queue),
            maxOutboundInFlight: 500);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var receiver = new ReceivingAmqpLink(
                session,
                ReceiverSettings("orders", credit: messageCount, settleMode: SettleMode.SettleOnSend, autoSendFlow: false));
            var delivered = new ConcurrentQueue<AmqpMessage>();
            receiver.RegisterMessageListener(msg => delivered.Enqueue(msg));
            await receiver.OpenAsync(TimeSpan.FromSeconds(5));

            await UntilAsync(() => delivered.Count == messageCount, "all 500 ReceiveAndDelete deliveries");
            AmqpMessage[] messages = [.. delivered];
            Assert.Equal(messageCount, messages.Length);

            int outOfOrder = 0;
            for (int i = 0; i < messageCount; i++)
            {
                string body = ReadBody(messages[i]);
                if (body != $"payload-{i:D4}")
                {
                    outOfOrder++;
                }

                messages[i].Dispose();
            }

            Assert.Equal(0, outOfOrder);
            Assert.Equal(0, queue.Count);
            await UntilAsync(
                () => fixture.Listener.GetSnapshot().Links.All(l => l.UnsettledCount == 0),
                "settled outbound count drops back to zero");

            await receiver.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReceiveAndDelete_600_messages_with_duplicate_detection_and_drain_delivers_all_in_exact_FIFO_order(bool useSqlite)
    {
        const int totalCount = 600;
        DirectoryInfo? tempDir = useSqlite ? Directory.CreateTempSubdirectory("sbl-rad-dedup-") : null;
        try
        {
            var options = new QueueOptions
            {
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10),
            };
            using var queue = tempDir is null
                ? new MessageQueue("orders", options)
                : new MessageQueue("orders", Path.Combine(tempDir.FullName, "broker.db"), options);

            for (int i = 0; i < totalCount; i++)
            {
                long seq = queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage($"dedup-{i:D4}", $"body-{i:D4}")));
                Assert.Equal(i + 1, seq);
            }

            // Use a smaller MaxOutboundInFlight than credit (300) so batching & credit/drain boundaries are exercised.
            using var fixture = QueueDeliveryFixture.Start(
                registry => registry.Register("orders", queue),
                maxOutboundInFlight: 500);
            var connection = await ConnectAsync(fixture.Port);
            try
            {
                var session = await OpenSessionAsync(connection);
                var receiver = new ReceivingAmqpLink(
                    session,
                    ReceiverSettings("orders", credit: 0, settleMode: SettleMode.SettleOnSend, autoSendFlow: false));
                var delivered = new ConcurrentQueue<AmqpMessage>();
                receiver.RegisterMessageListener(msg => delivered.Enqueue(msg));
                await receiver.OpenAsync(TimeSpan.FromSeconds(5));

                // First 300 with drain=true
                receiver.IssueCredit(300, drain: true, AmqpConstants.NullBinary);
                await UntilAsync(() => delivered.Count == 300, "first 300 ReceiveAndDelete deliveries");
                Assert.Equal(0, fixture.Hook.WaitingLinkCount);
                Assert.Equal(300, queue.Count);

                // Second 300 with drain=true
                receiver.IssueCredit(300, drain: true, AmqpConstants.NullBinary);
                await UntilAsync(() => delivered.Count == totalCount, "second 300 ReceiveAndDelete deliveries");
                Assert.Equal(0, fixture.Hook.WaitingLinkCount);
                Assert.Equal(0, queue.Count);

                AmqpMessage[] messages = [.. delivered];
                Assert.Equal(totalCount, messages.Length);
                for (int i = 0; i < totalCount; i++)
                {
                    AmqpEnvelope envelope = Envelope(messages[i]);
                    Assert.Equal($"dedup-{i:D4}", envelope.MessageId);
                    Assert.Equal($"body-{i:D4}", Encoding.UTF8.GetString(envelope.Body.DataBytes.Span));
                    Assert.Equal((long)(i + 1), envelope.MessageAnnotations!["x-opt-sequence-number"]);
                    messages[i].Dispose();
                }

                await receiver.CloseAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                await connection.CloseAsync(TimeSpan.FromSeconds(5));
            }
        }
        finally
        {
            tempDir?.Delete(recursive: true);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RestoreUndeliveredDeleted_preserves_original_sequence_numbers_and_bypasses_duplicate_detection(bool useSqlite)
    {
        DirectoryInfo? tempDir = useSqlite ? Directory.CreateTempSubdirectory("sbl-restore-del-") : null;
        try
        {
            string? dbPath = tempDir is null ? null : Path.Combine(tempDir.FullName, "broker.db");
            var options = new QueueOptions
            {
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10),
            };

            using (var queue = dbPath is null
                ? new MessageQueue("orders", options)
                : new MessageQueue("orders", dbPath, options))
            {
                for (int i = 0; i < 10; i++)
                {
                    long seq = queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage($"id-{i}", $"payload-{i}")));
                    Assert.Equal(i + 1, seq);
                }

                IReadOnlyList<ReceivedMessage> batch = queue.ReceiveBatchForDelivery(ReceiveMode.ReceiveAndDelete, 5);
                Assert.Equal(5, batch.Count);
                Assert.Equal(5, queue.Count);

                // Simulate messages 0 and 1 sent on the wire while 2, 3, 4 could not be transmitted.
                queue.RestoreUndeliveredDeleted([batch[2], batch[3], batch[4]]);
                Assert.Equal(8, queue.Count);

                IReadOnlyList<ReceivedMessage> peeked = queue.Peek(10);
                Assert.Equal(8, peeked.Count);
                for (int i = 0; i < 8; i++)
                {
                    int expectedOriginal = i + 2;
                    Assert.Equal(expectedOriginal + 1, peeked[i].SequenceNumber);
                    Assert.Equal($"id-{expectedOriginal}", peeked[i].MessageId);
                }
            }

            if (dbPath is not null)
            {
                // Verify restored rows and exact sequence numbers survive SQLite reload.
                using var reopened = new MessageQueue("orders", dbPath, options);
                Assert.Equal(8, reopened.Count);
                IReadOnlyList<ReceivedMessage> reloaded = reopened.Peek(10);
                Assert.Equal(8, reloaded.Count);
                for (int i = 0; i < 8; i++)
                {
                    int expectedOriginal = i + 2;
                    Assert.Equal(expectedOriginal + 1, reloaded[i].SequenceNumber);
                    Assert.Equal($"id-{expectedOriginal}", reloaded[i].MessageId);
                }
            }
        }
        finally
        {
            tempDir?.Delete(recursive: true);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MaxDeliveryCount_1_PeekLock_RollbackUndeliveredLocks_restores_DeliveryCount_zero_without_dead_lettering(bool useSqlite)
    {
        DirectoryInfo? tempDir = useSqlite ? Directory.CreateTempSubdirectory("sbl-rollback-lock-") : null;
        try
        {
            string? dbPath = tempDir is null ? null : Path.Combine(tempDir.FullName, "broker.db");
            var options = new QueueOptions { MaxDeliveryCount = 1 };

            using (var queue = dbPath is null
                ? new MessageQueue("orders", options)
                : new MessageQueue("orders", dbPath, options))
            {
                for (int i = 0; i < 8; i++)
                {
                    queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage($"m-{i}", $"body-{i}")));
                }

                IReadOnlyList<ReceivedMessage> batch = queue.ReceiveBatchForDelivery(ReceiveMode.PeekLock, 8);
                Assert.Equal(8, batch.Count);
                Assert.All(batch, m => Assert.Equal(1, m.DeliveryCount));

                // Roll back batch[2..7] as unsent; batch[0..1] are completed normally.
                Assert.Equal(SettlementResult.Success, queue.Complete(batch[0].LockToken!));
                Assert.Equal(SettlementResult.Success, queue.Complete(batch[1].LockToken!));
                queue.RollbackUndeliveredLocks([.. batch.Skip(2).Select(m => m.LockToken!)]);

                Assert.Equal(6, queue.Count);
                Assert.Equal(0, queue.DeadLetterQueue.Count);

                IReadOnlyList<ReceivedMessage> peeked = queue.Peek(10);
                Assert.Equal(6, peeked.Count);
                for (int i = 0; i < 6; i++)
                {
                    Assert.Equal($"m-{i + 2}", peeked[i].MessageId);
                    Assert.Equal(0, peeked[i].DeliveryCount);
                    Assert.Equal(MessageState.Active, peeked[i].State);
                }
            }

            if (dbPath is not null)
            {
                using var reopened = new MessageQueue("orders", dbPath, options);
                Assert.Equal(6, reopened.Count);
                Assert.Equal(0, reopened.DeadLetterQueue.Count);
                IReadOnlyList<ReceivedMessage> reloaded = reopened.Peek(10);
                Assert.All(reloaded, m => Assert.Equal(0, m.DeliveryCount));
            }
        }
        finally
        {
            tempDir?.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Sleeping_receiver_wakes_promptly_when_retrieved_deferred_PeekLock_message_lock_expires()
    {
        var options = new QueueOptions
        {
            LockDuration = TimeSpan.FromMilliseconds(200),
            MaxDeliveryCount = 5,
            DefaultTimeToLive = null,
        };
        using var queue = new MessageQueue("orders", options);
        long seq = queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage("deferred-1", "deferred-body")));

        // Receive and defer, then let the initial stale lock deadline drain so _deadlines is truly empty.
        ReceivedMessage initial = queue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(seq, initial.SequenceNumber);
        Assert.Equal(SettlementResult.Success, queue.Defer(initial.LockToken!));
        await Task.Delay(250);
        Assert.Equal(0, queue.Count);
        Assert.Equal((0, 0), queue.DeadlineCounts);

        // Also start a direct WaitForChangeAsync watcher on the deadline-free queue.
        long observedVersion = queue.ChangeVersion;
        Task directWait = queue.WaitForChangeAsync(observedVersion);

        using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("orders", queue));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var receiver = (ReceivingAmqpLink)await OpenLinkAsync(session, ReceiverSettings("orders", credit: 1));
            await UntilAsync(() => fixture.Hook.WaitingLinkCount == 1, "receiver link waiting on empty deadline-free queue");

            // Retrieve deferred message in PeekLock mode and leave it unsettled so its lock expires.
            ReceivedMessage? deferredLocked = queue.RetrieveDeferred(seq, ReceiveMode.PeekLock);
            Assert.NotNull(deferredLocked);
            Assert.Equal(MessageState.Locked, deferredLocked.State);

            // Direct WaitForChangeAsync must have been pulsed immediately by RetrieveDeferredLocked.
            await directWait.WaitAsync(TimeSpan.FromSeconds(2));

            // The sleeping AMQP receiver must recompute its deadline timeout and receive the message
            // promptly after the 200ms lock expires.
            using AmqpMessage redelivered = await ReceiveAsync(receiver, timeoutMilliseconds: 3000);
            Assert.Equal("deferred-body", ReadBody(redelivered));
            Assert.IsType<Accepted>(await DisposeAsync(receiver, redelivered, new Accepted()));
            Assert.Equal(0, queue.Count);

            await receiver.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Pipelined_transactional_send_and_coordinator_discharge_commit_reliably_without_unknown_id()
    {
        int port = QueueDeliveryFixture.FreePort();
        using var host = new AmqpHost(port);
        host.Start();

        Assert.True(host.Registry.TryGet("orders", out NativeEntityBinding? binding));
        MessageQueue queue = binding.RootQueue;

        await using var client = await TransactionTestClient.ConnectAsync(port);
        SendingAmqpLink sender = await client.OpenSenderAsync("orders");

        const int iterations = 40;
        const int sendsPerTxn = 3;
        for (int iter = 0; iter < iterations; iter++)
        {
            Declared declared = await client.DeclareAsync();
            byte[] txnId = [.. declared.TxnId.AsSpan()];

            // Pipeline multiple transactional TRANSFERs on the entity sender link immediately
            // followed by Discharge on the $coordinator link without awaiting the sends first.
            var sendTasks = new Task<Outcome>[sendsPerTxn];
            var messages = new AmqpMessage[sendsPerTxn];
            try
            {
                for (int j = 0; j < sendsPerTxn; j++)
                {
                    byte[] wire = TransactionTestClient.CreateDataMessage($"txn-{iter}-{j}", $"id-{iter}-{j}");
                    messages[j] = TransactionTestClient.MessageFromWire(wire);
                    sendTasks[j] = sender.SendMessageAsync(
                        messages[j],
                        new ArraySegment<byte>(Guid.NewGuid().ToByteArray()),
                        new ArraySegment<byte>(txnId),
                        TimeSpan.FromSeconds(5));
                }

                Task<Outcome> dischargeTask = client.DischargeAsync(txnId, fail: false);

                Outcome[] sendOutcomes = await Task.WhenAll(sendTasks);
                Outcome dischargeOutcome = await dischargeTask;

                foreach (Outcome sendOutcome in sendOutcomes)
                {
                    Assert.IsType<Accepted>(sendOutcome);
                }

                Assert.IsType<Accepted>(dischargeOutcome);
            }
            finally
            {
                for (int j = 0; j < sendsPerTxn; j++)
                {
                    messages[j]?.Dispose();
                }
            }
        }

        Assert.Equal(iterations * sendsPerTxn, queue.Count);
        IReadOnlyList<ReceivedMessage> all = queue.Peek(iterations * sendsPerTxn);
        Assert.Equal(iterations * sendsPerTxn, all.Count);
    }

    [Fact]
    public async Task Unsettled_transactional_disposition_does_not_drop_link_UnsettledCount_to_zero()
    {
        int port = QueueDeliveryFixture.FreePort();
        using var host = new AmqpHost(port);
        host.Start();

        Assert.True(host.Registry.TryGet("orders", out NativeEntityBinding? binding));
        MessageQueue queue = binding.RootQueue;
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage("tx-settle-1", "payload")));

        var connection = await ConnectAsync(port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var coordinator = (SendingAmqpLink)await OpenLinkAsync(session, new AmqpLinkSettings
            {
                LinkName = "coord-" + Guid.NewGuid().ToString("N"),
                Role = false,
                Source = new Source(),
                Target = new Coordinator(),
                InitialDeliveryCount = 0,
            });
            var receiver = (ReceivingAmqpLink)await OpenLinkAsync(
                session,
                ReceiverSettings("orders", credit: 1, settleMode: SettleMode.SettleOnDispose));

            Declared declared = Assert.IsType<Declared>(
                await TransactionTestClient.SendCommandAsync(coordinator, 49UL, [null]));
            byte[] txnId = [.. declared.TxnId.AsSpan()];

            using AmqpMessage delivered = await ReceiveAsync(receiver);
            NativeLinkInfo receiverInfoBefore = Assert.Single(
                host.Snapshot().Links,
                l => l.ClientRole == NativeClientRole.Receiver && l.Kind == NativeLinkKind.Entity);
            Assert.Equal(1, receiverInfoBefore.UnsettledCount);

            // Send unsettled TransactionalState(Accepted) disposition.
            var txState = new TransactionalState
            {
                TxnId = new ArraySegment<byte>(txnId),
                Outcome = new Accepted(),
            };
            receiver.DisposeMessage(delivered, txState, settled: false, batchable: false);
            // Round-trip on the same connection so the broker has processed the disposition frame.
            Declared barrier = Assert.IsType<Declared>(
                await TransactionTestClient.SendCommandAsync(coordinator, 49UL, [null]));
            byte[] barrierTxnId = [.. barrier.TxnId.AsSpan()];
            Assert.IsType<Accepted>(await TransactionTestClient.SendCommandAsync(
                coordinator, 50UL, [barrierTxnId, true]));

            // Delivery is still unsettled until the transaction discharges and final settlement occurs.
            NativeLinkInfo receiverInfoDuringTx = Assert.Single(
                host.Snapshot().Links,
                l => l.ClientRole == NativeClientRole.Receiver && l.Kind == NativeLinkKind.Entity);
            Assert.Equal(1, receiverInfoDuringTx.UnsettledCount);

            // Roll back transaction and settle non-transactionally to verify count returns to 0.
            Assert.IsType<Accepted>(await TransactionTestClient.SendCommandAsync(coordinator, 50UL, [txnId, true]));
            Assert.IsType<Accepted>(await DisposeAsync(receiver, delivered, new Accepted()));

            await UntilAsync(
                () => host.Snapshot().Links
                    .Single(l => l.ClientRole == NativeClientRole.Receiver && l.Kind == NativeLinkKind.Entity)
                    .UnsettledCount == 0,
                "receiver UnsettledCount reaches 0 after final settlement");

            await receiver.CloseAsync(TimeSpan.FromSeconds(5));
            await coordinator.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Clean_peer_detach_on_sender_link_drains_queued_settled_sends_before_closing()
    {
        using var queue = new MessageQueue("orders");
        using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("orders", queue));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var settings = SenderSettings("orders");
            settings.SettleType = SettleMode.SettleOnSend;
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, settings);

            const int count = 20;
            await UntilAsync(() => sender.LinkCredit >= count, "sender link credit");
            for (int i = 0; i < count; i++)
            {
                using AmqpMessage msg = MessageFromWire(EncodeMessage($"settled-{i}", $"body-{i}"));
                msg.Settled = true;
                msg.DeliveryTag = new ArraySegment<byte>(Guid.NewGuid().ToByteArray());
                Assert.True(sender.TrySendDelivery(msg));
            }

            // Cleanly detach immediately after writing settled frames.
            await sender.CloseAsync(TimeSpan.FromSeconds(5));

            await UntilAsync(() => queue.Count == count, "all 20 settled sends drained across clean peer detach");
            Assert.Equal(count, queue.Count);
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }
}
