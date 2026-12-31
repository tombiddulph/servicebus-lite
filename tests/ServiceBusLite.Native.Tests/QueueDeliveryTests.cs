using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.QueueDelivery;
using ServiceBusLite.Native.Transport;
using Xunit;
using static ServiceBusLite.Native.Tests.QueueDeliveryClient;

namespace ServiceBusLite.Native.Tests;

public sealed class QueueDeliveryTests
{
    [Fact]
    public async Task Send_single_and_batch_preserves_payloads_and_rejects_malformed_batch_atomically()
    {
        using var queue = new MessageQueue("orders");
        using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("orders", queue));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("orders"));
            byte[] single = EncodeMessage("single", "hello", new Dictionary<string, object?>
            {
                ["custom"] = "value",
                ["binary"] = new byte[] { 1, 2, 3 },
            });
            byte[] first = EncodeMessage("first", "one");
            byte[] second = EncodeMessage("second", "two");

            Outcome accepted = await SendAsync(sender, single);
            Assert.Equal(Accepted.Code, accepted.DescriptorCode);

            Outcome batchOutcome = await SendBatchAsync(sender, first, second);
            Assert.Equal(Accepted.Code, batchOutcome.DescriptorCode);

            IReadOnlyList<ReceivedMessage> stored = queue.Peek(10);
            Assert.Equal(3, stored.Count);
            Assert.Equal(single, stored[0].Payload);
            Assert.Equal(first, stored[1].Payload);
            Assert.Equal(second, stored[2].Payload);
            Assert.Equal("single", stored[0].MessageId);
            Assert.Equal("value", stored[0].UserProperties["custom"]);
            Assert.Equal(new byte[] { 1, 2, 3 }, Assert.IsType<byte[]>(stored[0].UserProperties["binary"]));

            byte[] malformed = [0x00, 0x53, 0x75, 0xa0, 0x05, 0x61];
            Outcome rejected = await SendBatchAsync(sender, EncodeMessage("third", "three"), malformed);
            var rejection = Assert.IsType<Rejected>(rejected);
            Assert.Equal(AmqpErrorCode.DecodeError.ToString(), rejection.Error!.Condition.ToString());
            Assert.Equal(3, queue.Count);
            Assert.Equal(3, queue.Peek(10).Count);

            var receiver = (ReceivingAmqpLink)await OpenLinkAsync(session, ReceiverSettings("orders", credit: 3));
            var receivedMessages = new List<AmqpMessage>();
            try
            {
                for (int index = 0; index < 3; index++)
                {
                    AmqpMessage message = await ReceiveAsync(receiver);
                    receivedMessages.Add(message);
                    AmqpEnvelope envelope = Envelope(message);
                    Assert.Equal(index == 0 ? "hello" : index == 1 ? "one" : "two", ReadBody(message));
                    Assert.Equal(stored[index].SequenceNumber, envelope.MessageAnnotations!["x-opt-sequence-number"]);
                    Assert.Equal(0u, envelope.Header!.DeliveryCount);
                    Assert.True(envelope.MessageAnnotations.ContainsKey("x-opt-enqueued-time"));
                    Assert.True(envelope.MessageAnnotations.ContainsKey("x-opt-locked-until"));
                    Assert.Equal(16, message.DeliveryTag.Count);
                    Assert.Equal(16, message.DeliveryTag.Count);
                    Outcome settled = await DisposeAsync(receiver, message, new Accepted());
                    Assert.IsType<Accepted>(settled);
                }
            }
            finally
            {
                foreach (AmqpMessage message in receivedMessages)
                {
                    message.Dispose();
                }

                await receiver.CloseAsync(TimeSpan.FromSeconds(5));
                await sender.CloseAsync(TimeSpan.FromSeconds(5));
            }

            Assert.Equal(0, queue.Count);
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Settlement_modes_complete_abandon_defer_and_dead_letter_including_dlq_receiver()
    {
        using var queue = new MessageQueue("orders");
        using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("orders", queue));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("orders"));
            foreach (string id in new[] { "complete", "abandon", "defer", "dead" })
            {
                Outcome outcome = await SendAsync(sender, EncodeMessage(id, id));
                Assert.Equal(Accepted.Code, outcome.DescriptorCode);
            }

            var receiver = (ReceivingAmqpLink)await OpenLinkAsync(session, ReceiverSettings("orders", credit: 1));

            AmqpMessage complete = await ReceiveAsync(receiver);
            Assert.Equal("complete", ReadBody(complete));
            Assert.IsType<Accepted>(await DisposeAsync(receiver, complete, new Accepted()));
            complete.Dispose();

            AmqpMessage abandon = await ReceiveAsync(receiver);
            Assert.Equal("abandon", ReadBody(abandon));
            byte[] firstTag = [.. abandon.DeliveryTag];
            Assert.IsType<Released>(await DisposeAsync(receiver, abandon, new Released()));
            abandon.Dispose();

            AmqpMessage redelivered = await ReceiveAsync(receiver);
            Assert.Equal("abandon", ReadBody(redelivered));
            Assert.False(firstTag.AsSpan().SequenceEqual(redelivered.DeliveryTag));
            Assert.Equal(1u, Envelope(redelivered).Header!.DeliveryCount);
            Assert.IsType<Accepted>(await DisposeAsync(receiver, redelivered, new Accepted()));
            redelivered.Dispose();

            AmqpMessage deferred = await ReceiveAsync(receiver);
            Assert.Equal("defer", ReadBody(deferred));
            long deferredSequence = (long)Envelope(deferred).MessageAnnotations!["x-opt-sequence-number"]!;
            Outcome modified = await DisposeAsync(
                receiver,
                deferred,
                new Modified { UndeliverableHere = true });
            var modifiedAck = Assert.IsType<Modified>(modified);
            Assert.True(modifiedAck.UndeliverableHere);
            deferred.Dispose();
            Assert.Single(queue.Inspect(MessageState.Deferred).Messages);
            ReceivedMessage? retrieved = queue.RetrieveDeferred(deferredSequence, ReceiveMode.PeekLock);
            Assert.NotNull(retrieved);
            Assert.Equal(SettlementResult.Success, queue.Complete(retrieved!.LockToken!));

            AmqpMessage dead = await ReceiveAsync(receiver);
            Assert.Equal("dead", ReadBody(dead));
            var rejected = new Rejected
            {
                Error = new Error
                {
                    Condition = new AmqpSymbol("com.microsoft:dead-letter"),
                    Info = new Fields
                    {
                        [new AmqpSymbol("DeadLetterReason")] = "BadOrder",
                        [new AmqpSymbol("DeadLetterErrorDescription")] = "invalid payload",
                    },
                },
            };
            Outcome rejectedAck = await DisposeAsync(receiver, dead, rejected);
            var rejectedAckState = Assert.IsType<Rejected>(rejectedAck);
            Assert.Null(rejectedAckState.Error);
            dead.Dispose();

            var deadLetters = (ReceivingAmqpLink)await OpenLinkAsync(
                session,
                ReceiverSettings("orders/$deadletterqueue", credit: 5));
            AmqpMessage deadDelivery = await ReceiveAsync(deadLetters);
            Assert.Equal("dead", ReadBody(deadDelivery));
            AmqpEnvelope deadEnvelope = Envelope(deadDelivery);
            Assert.Equal("BadOrder", deadEnvelope.ApplicationProperties!["DeadLetterReason"]);
            Assert.Equal("invalid payload", deadEnvelope.ApplicationProperties["DeadLetterErrorDescription"]);
            Assert.Equal(0u, deadEnvelope.Header!.DeliveryCount);
            Assert.True(deadEnvelope.MessageAnnotations!.TryGetValue("x-opt-sequence-number", out _));
            Assert.Equal(16, deadDelivery.DeliveryTag.Count);

            // String-keyed DLQ error info (Java/Go) is accepted as well.
            var stringKeys = new Fields
            {
                [new MapKey("DeadLetterReason")] = "SecondReject",
                [new MapKey("DeadLetterErrorDescription")] = "string keys",
            };
            Outcome dlqReject = await DisposeAsync(
                deadLetters,
                deadDelivery,
                new Rejected { Error = new Error { Condition = new AmqpSymbol("rejected"), Info = stringKeys } });
            var dlqRejectState = Assert.IsType<Rejected>(dlqReject);
            Assert.NotNull(dlqRejectState.Error);
            Assert.Equal(AmqpErrorCode.NotAllowed.ToString(), dlqRejectState.Error!.Condition.ToString());
            Assert.Contains("cannot be settled", dlqRejectState.Error.Description, StringComparison.Ordinal);
            Assert.IsType<Accepted>(await DisposeAsync(deadLetters, deadDelivery, new Accepted()));
            deadDelivery.Dispose();
            Assert.Equal(0, queue.DeadLetterQueue.Count);

            // Send another message and reject with string-keyed info on the main link.
            Assert.Equal(Accepted.Code, (await SendAsync(sender, EncodeMessage("second", "string-keys"))).DescriptorCode);
            AmqpMessage second = await ReceiveAsync(receiver);
            Assert.Equal("string-keys", ReadBody(second));
            Outcome secondAck = await DisposeAsync(
                receiver,
                second,
                new Rejected { Error = new Error { Condition = new AmqpSymbol("rejected"), Info = stringKeys } });
            Assert.Null(Assert.IsType<Rejected>(secondAck).Error);
            second.Dispose();
            AmqpMessage secondDead = await ReceiveAsync(deadLetters);
            AmqpEnvelope secondEnvelope = Envelope(secondDead);
            Assert.Equal("SecondReject", secondEnvelope.ApplicationProperties!["DeadLetterReason"]);
            Assert.Equal("string keys", secondEnvelope.ApplicationProperties["DeadLetterErrorDescription"]);
            Assert.IsType<Accepted>(await DisposeAsync(deadLetters, secondDead, new Accepted()));
            secondDead.Dispose();

            await deadLetters.CloseAsync(TimeSpan.FromSeconds(5));
            await receiver.CloseAsync(TimeSpan.FromSeconds(5));
            await sender.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Unclaimed_deliveries_between_batch_receives_do_not_consume_delivery_attempts(bool requiresSession)
    {
        using var queue = new MessageQueue("replies", new QueueOptions
        {
            RequiresSession = requiresSession,
            MaxDeliveryCount = 2,
        });
        using var fixture = new SessionDeliveryFixture(queue);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var receiver = requiresSession
                ? await SessionDeliveryClient.OpenSessionReceiverAsync(session, "replies-link", "replies", "alpha", credit: 0)
                : (ReceivingAmqpLink)await OpenLinkAsync(session, ReceiverSettings("replies", credit: 0, autoSendFlow: false));

            // Leave credit outstanding with no receive pending, as after a batch timeout.
            // The on-demand AMQP receiver returns each transfer with a settled Released.
            receiver.IssueCredit(3, drain: false, AmqpConstants.NullBinary);
            await UntilAsync(() => fixture.Hook.WaitingLinkCount == 1, "credit on the empty queue");
            long sequence = queue.Enqueue(requiresSession
                ? SessionDeliveryClient.CreateMessage("reply", "alpha")
                : AmqpMessageCodec.DecodeSingle(EncodeMessage("reply", "reply")));
            await UntilAsync(() => queue.DeadLetterQueue.Count > 0 || (receiver.LinkCredit == 0 && queue.Count == 1),
                "unclaimed transfers returned to the queue");
            Assert.Equal(0, queue.DeadLetterQueue.Count);

            using var first = await ReceiveAsync(receiver);
            Assert.Equal(sequence, Envelope(first).MessageAnnotations!["x-opt-sequence-number"]);
            Assert.Equal(0u, Envelope(first).Header!.DeliveryCount);
            Assert.IsType<Modified>(await DisposeAsync(receiver, first, new Modified()));
            using var retry = await ReceiveAsync(receiver);
            Assert.Equal(1u, Envelope(retry).Header!.DeliveryCount);
            Assert.IsType<Accepted>(await DisposeAsync(receiver, retry, new Accepted()));
            Assert.Equal(0, queue.Count);
            Assert.Equal(0, queue.DeadLetterQueue.Count);
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Receive_and_delete_removes_without_settlement_and_uses_random_tags()
    {
        using var queue = new MessageQueue("orders");
        using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("orders", queue));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("orders"));
            Assert.Equal(Accepted.Code, (await SendAsync(sender, EncodeMessage("rad", "receive-and-delete"))).DescriptorCode);

            var receiver = (ReceivingAmqpLink)await OpenLinkAsync(
                session,
                ReceiverSettings("orders", credit: 2, settleMode: SettleMode.SettleOnSend));
            AmqpMessage message = await ReceiveAsync(receiver);
            Assert.True(message.Settled);
            Assert.Equal(16, message.DeliveryTag.Count);
            Assert.Equal("receive-and-delete", ReadBody(message));
            Assert.Equal(0, queue.Count);
            Assert.Empty(queue.Inspect().Messages);
            byte[] firstTag = [.. message.DeliveryTag];
            message.Dispose();

            Assert.Equal(Accepted.Code, (await SendAsync(sender, EncodeMessage("rad2", "second"))).DescriptorCode);
            AmqpMessage second = await ReceiveAsync(receiver);
            Assert.Equal("second", ReadBody(second));
            Assert.False(firstTag.AsSpan().SequenceEqual(second.DeliveryTag));
            second.Dispose();
            Assert.Equal(0, queue.Count);

            await receiver.CloseAsync(TimeSpan.FromSeconds(5));
            await sender.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Waiting_receiver_wakes_on_arrival_without_polling_and_closes_without_leaked_waiters()
    {
        var time = new CountingTimeProvider();
        using var queue = new MessageQueue("orders", timeProvider: time);
        using var fixture = QueueDeliveryFixture.Start(
            registry => registry.Register("orders", queue),
            timeProvider: time);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var receiver = (ReceivingAmqpLink)await OpenLinkAsync(session, ReceiverSettings("orders", credit: 1));
            await UntilAsync(() => fixture.Hook.WaitingLinkCount == 1, "one queue waiter for the idle receiver");
            int timers = time.TimerCount;
            await Task.Delay(150);
            Assert.Equal(timers, time.TimerCount);

            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("orders"));
            var receiving = ReceiveAsync(receiver);
            await Task.Delay(50);
            Outcome outcome = await SendAsync(sender, EncodeMessage("wake", "woken"));
            Assert.Equal(Accepted.Code, outcome.DescriptorCode);
            using AmqpMessage message = await receiving.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal("woken", ReadBody(message));
            Assert.Equal(0, fixture.Hook.WaitingLinkCount);
            Assert.IsType<Accepted>(await DisposeAsync(receiver, message, new Accepted()));

            await UntilAsync(() => fixture.Hook.WaitingLinkCount == 1, "waiter re-armed after settlement");
            await receiver.CloseAsync(TimeSpan.FromSeconds(5));
            await UntilAsync(() => fixture.Hook.WaitingLinkCount == 0, "waiter removed on receiver close");
            await sender.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Drain_delivers_synchronously_up_to_credit_then_reports_zero_credit()
    {
        using var queue = new MessageQueue("orders");
        for (int index = 0; index < 3; index++)
        {
            queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage($"m{index}", $"body-{index}")));
        }

        using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("orders", queue));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var receiver = new ReceivingAmqpLink(
                session,
                ReceiverSettings("orders", credit: 0, autoSendFlow: false));
            var delivered = new ConcurrentQueue<AmqpMessage>();
            receiver.RegisterMessageListener(message => delivered.Enqueue(message));
            await receiver.OpenAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0u, receiver.LinkCredit);

            receiver.IssueCredit(2, drain: true, AmqpConstants.NullBinary);
            await UntilAsync(() => delivered.Count == 2, "drain delivers two messages synchronously");

            AmqpMessage[] messages = [.. delivered];
            Assert.Equal("body-0", ReadBody(messages[0]));
            Assert.Equal("body-1", ReadBody(messages[1]));
            Assert.Equal(0u, receiver.LinkCredit);
            Assert.Equal(0, fixture.Hook.WaitingLinkCount);
            Assert.Equal(1, queue.Count);
            Assert.All(messages, message => Assert.True(message.DeliveryTag.Count == 16));

            foreach (AmqpMessage message in messages)
            {
                Assert.IsType<Accepted>(await DisposeAsync(receiver, message, new Accepted()));
                message.Dispose();
            }

            Assert.Equal(1, queue.Count);
            await receiver.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Max_outbound_in_flight_bounds_peek_lock_deliveries_until_settlement()
    {
        using var queue = new MessageQueue("orders");
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage("one", "one")));
        queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage("two", "two")));
        using var fixture = QueueDeliveryFixture.Start(
            registry => registry.Register("orders", queue),
            maxOutboundInFlight: 1);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var receiver = new ReceivingAmqpLink(session, ReceiverSettings("orders", credit: 5));
            var delivered = new ConcurrentQueue<AmqpMessage>();
            receiver.RegisterMessageListener(message => delivered.Enqueue(message));
            await receiver.OpenAsync(TimeSpan.FromSeconds(5));
            await UntilAsync(() => delivered.Count == 1, "one bounded delivery");
            await Task.Delay(100);
            Assert.Single(delivered);

            AmqpMessage first = Assert.Single(delivered);
            Assert.Equal("one", ReadBody(first));
            Assert.IsType<Accepted>(await DisposeAsync(receiver, first, new Accepted()));
            first.Dispose();
            await UntilAsync(() => delivered.Count == 2, "next delivery after settlement");

            AmqpMessage second = delivered.Last();
            Assert.Equal("two", ReadBody(second));
            Assert.IsType<Accepted>(await DisposeAsync(receiver, second, new Accepted()));
            second.Dispose();
            Assert.Equal(0, queue.Count);
            await receiver.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Close_and_disposal_release_outstanding_locks_and_isolate_queues()
    {
        using var firstQueue = new MessageQueue("first");
        using var secondQueue = new MessageQueue("second");
        using var fixture = QueueDeliveryFixture.Start(registry =>
        {
            registry.Register("first", firstQueue);
            registry.Register("second", secondQueue);
        });
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            firstQueue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage("first-1", "one")));
            firstQueue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage("first-2", "two")));
            secondQueue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage("second-1", "other")));

            var firstReceiver = (ReceivingAmqpLink)await OpenLinkAsync(
                session,
                ReceiverSettings("first", credit: 1));
            var secondReceiver = (ReceivingAmqpLink)await OpenLinkAsync(
                session,
                ReceiverSettings("second", credit: 1));

            AmqpMessage first = await ReceiveAsync(firstReceiver);
            AmqpMessage second = await ReceiveAsync(secondReceiver);
            Assert.Equal("one", ReadBody(first));
            Assert.Equal("other", ReadBody(second));
            Assert.Equal(1, firstQueue.Count); // one active, one locked
            Assert.Equal(0, secondQueue.Count); // locked only
            Assert.Single(secondQueue.Inspect(MessageState.Locked).Messages);

            // Closing the first receiver releases only its outstanding lock; the unrelated
            // second queue and its locked delivery are unaffected.
            first.Dispose();
            second.Dispose();
            await firstReceiver.CloseAsync(TimeSpan.FromSeconds(5));
            await UntilAsync(() => firstQueue.Count == 2, "first queue lock abandoned on close");
            Assert.Single(secondQueue.Inspect(MessageState.Locked).Messages);

            var replacement = (ReceivingAmqpLink)await OpenLinkAsync(
                session,
                ReceiverSettings("first", credit: 1));
            AmqpMessage redelivered = await ReceiveAsync(replacement);
            Assert.Equal("one", ReadBody(redelivered));
            Assert.Equal(1u, Envelope(redelivered).Header!.DeliveryCount);
            redelivered.Dispose();
            await replacement.CloseAsync(TimeSpan.FromSeconds(5));
            await UntilAsync(() => firstQueue.Count == 2, "replacement close abandons lock");

            // Disposing the hook releases remaining locks and removes all queue waiters.
            fixture.Hook.Dispose();
            await UntilAsync(() => secondQueue.Count == 1, "hook disposal abandons remaining lock");
            Assert.Equal(0, fixture.Hook.WaitingLinkCount);
            Assert.Equal(0, fixture.Hook.WaitingLinkCount);

            await secondReceiver.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Disabled_or_deleted_entities_reject_sends_and_new_attaches_without_blocking_other_queues()
    {
        using var active = new MessageQueue("active");
        using var disabled = new MessageQueue("disabled");
        using var fixture = QueueDeliveryFixture.Start(registry =>
        {
            registry.Register("active", active);
            registry.Register("disabled", disabled);
        });
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("active"));
            Assert.Equal(Accepted.Code, (await SendAsync(sender, EncodeMessage("ok", "still works"))).DescriptorCode);

            Assert.Null(await TryOpenLinkAsync(session, SenderSettings("missing")));
            Assert.Null(await TryOpenLinkAsync(session, SenderSettings("disabled/$deadletterqueue")));

            // Session-enabled queues reject messages without SessionId atomically.
            using var sessionQueue = new MessageQueue("sessioned", new QueueOptions { RequiresSession = true });
            using var sessionHook = new QueueDeliveryHook();
            var sessionRegistry = new NativeEntityRegistry();
            sessionRegistry.Register("sessioned", sessionQueue);
            using var sessionListener = new NativeListener(new NativeListenerOptions
            {
                Port = QueueDeliveryFixture.FreePort(),
                OperationTimeout = TimeSpan.FromSeconds(5),
            }, sessionRegistry, new NativeListenerHooks { Delivery = sessionHook });
            sessionListener.Start();
            var sessionConnection = await ConnectAsync(sessionListener.Options.Port);
            try
            {
                var session2 = await OpenSessionAsync(sessionConnection);
                var sessionSender = (SendingAmqpLink)await OpenLinkAsync(session2, SenderSettings("sessioned"));
                Outcome rejected = await SendAsync(sessionSender, EncodeMessage("no-session", "missing"));
                var rejection = Assert.IsType<Rejected>(rejected);
                Assert.Equal(AmqpErrorCode.InvalidField.ToString(), rejection.Error!.Condition.ToString());
                Assert.Equal(0, sessionQueue.Count);

                Outcome accepted = await SendAsync(
                    sessionSender,
                    EncodeMessage("with-session", "present", sessionId: "s1"));
                Assert.Equal(Accepted.Code, accepted.DescriptorCode);
                Assert.Equal(1, sessionQueue.Count);
                await sessionSender.CloseAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                await sessionConnection.CloseAsync(TimeSpan.FromSeconds(5));
            }

            await sender.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Lock_expiry_redelivers_to_an_open_credit_receiver_and_stale_settlement_fails()
    {
        using var queue = new MessageQueue("orders", new QueueOptions
        {
            LockDuration = TimeSpan.FromMilliseconds(150),
        });
        using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("orders", queue));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var receiver = (ReceivingAmqpLink)await OpenLinkAsync(session, ReceiverSettings("orders", credit: 2));

            queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage("expiry", "expires")));
            AmqpMessage first = await ReceiveAsync(receiver);
            Assert.Equal("expires", ReadBody(first));
            byte[] staleTag = [.. first.DeliveryTag];
            long firstSequence = (long)Envelope(first).MessageAnnotations!["x-opt-sequence-number"]!;

            AmqpMessage second = await ReceiveAsync(receiver, timeoutMilliseconds: 3000);
            Assert.Equal("expires", ReadBody(second));
            Assert.Equal(firstSequence, (long)Envelope(second).MessageAnnotations!["x-opt-sequence-number"]!);
            Assert.Equal(1u, Envelope(second).Header!.DeliveryCount);
            Assert.False(staleTag.AsSpan().SequenceEqual(second.DeliveryTag));

            Outcome stale = await DisposeAsync(receiver, first, new Accepted());
            var staleRejected = Assert.IsType<Rejected>(stale);
            Assert.Equal("com.microsoft:message-lock-lost", staleRejected.Error!.Condition.ToString());
            first.Dispose();

            Assert.IsType<Accepted>(await DisposeAsync(receiver, second, new Accepted()));
            second.Dispose();
            Assert.Equal(0, queue.Count);
            await receiver.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Scheduled_send_annotation_keeps_message_scheduled_until_due()
    {
        var clock = new FixedTimeProvider(new DateTimeOffset(2026, 3, 2, 12, 0, 0, TimeSpan.Zero));
        using var queue = new MessageQueue("orders", timeProvider: clock);
        using var fixture = QueueDeliveryFixture.Start(
            registry => registry.Register("orders", queue),
            timeProvider: clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("orders"));
            Outcome outcome = await SendAsync(
                sender,
                EncodeMessage(
                    "scheduled",
                    "later",
                    scheduledEnqueueTime: clock.GetUtcNow().UtcDateTime.AddMinutes(1)));
            Assert.Equal(Accepted.Code, outcome.DescriptorCode);
            Assert.Equal(0, queue.Count);
            Assert.Single(queue.Inspect(MessageState.Scheduled).Messages);
            Assert.Empty(queue.Peek(10));

            clock.Advance(TimeSpan.FromMinutes(1));
            ReceivedMessage due = Assert.Single(queue.Peek(10));
            Assert.Equal("scheduled", due.MessageId);
            Assert.Equal(1, queue.Count);
            await sender.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-120)]
    public async Task Past_or_default_scheduled_send_annotation_enqueues_active_immediately(int offsetMinutes)
    {
        var clock = new FixedTimeProvider(new DateTimeOffset(2026, 3, 2, 12, 0, 0, TimeSpan.Zero));
        using var queue = new MessageQueue(
            "orders", new QueueOptions { DefaultTimeToLive = TimeSpan.FromHours(1) }, clock);
        using var fixture = QueueDeliveryFixture.Start(
            registry => registry.Register("orders", queue),
            timeProvider: clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("orders"));
            DateTime scheduled = offsetMinutes == 0
                ? default // 0001-01-01T00:00:00Z
                : clock.GetUtcNow().UtcDateTime.AddMinutes(offsetMinutes);
            Outcome outcome = await SendAsync(
                sender,
                EncodeMessage("active", "now", scheduledEnqueueTime: scheduled));
            Assert.Equal(Accepted.Code, outcome.DescriptorCode);
            Assert.Equal(1, queue.Count);
            MessageSnapshot only = Assert.Single(queue.Inspect().Messages);
            Assert.Equal(MessageState.Active, only.State);
            Assert.Equal(clock.GetUtcNow(), only.EnqueuedTime);
            Assert.Null(only.ScheduledFor);
            Assert.Equal(clock.GetUtcNow() + TimeSpan.FromHours(1), only.ExpiresAt);
            Assert.Equal("active", Assert.Single(queue.Peek(10)).MessageId);
            await sender.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Future_scheduled_send_remains_scheduled_while_a_past_send_activates()
    {
        var clock = new FixedTimeProvider(new DateTimeOffset(2026, 3, 2, 12, 0, 0, TimeSpan.Zero));
        using var queue = new MessageQueue(
            "orders", new QueueOptions { DefaultTimeToLive = TimeSpan.FromHours(1) }, clock);
        using var fixture = QueueDeliveryFixture.Start(
            registry => registry.Register("orders", queue),
            timeProvider: clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("orders"));
            DateTimeOffset due = clock.GetUtcNow().AddMinutes(5);
            Assert.Equal(Accepted.Code, (await SendAsync(
                sender,
                EncodeMessage("future", "later", scheduledEnqueueTime: due.UtcDateTime))).DescriptorCode);
            Assert.Equal(Accepted.Code, (await SendAsync(
                sender,
                EncodeMessage("past", "now", scheduledEnqueueTime: clock.GetUtcNow().AddHours(-2).UtcDateTime))).DescriptorCode);

            QueueCounts counts = queue.Inspect().Counts;
            Assert.Equal(1, counts.Active);
            Assert.Equal(1, counts.Scheduled);
            MessageSnapshot future = Assert.Single(queue.Inspect(MessageState.Scheduled).Messages);
            Assert.Equal("future", future.MessageId);
            Assert.Equal(due, future.ScheduledFor);
            Assert.Equal("past", Assert.Single(queue.Inspect(MessageState.Active).Messages).MessageId);

            clock.Advance(TimeSpan.FromMinutes(5));
            Assert.Equal(2, queue.Count);
            await sender.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Past_scheduled_send_to_a_forwarding_queue_is_routed_as_immediate()
    {
        using var routing = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"source","Properties":{"ForwardTo":"sink"}},
              {"Name":"sink"}]}]}}
            """);
        MessageQueue source = routing.Queue("source");
        using var fixture = QueueDeliveryFixture.Start(
            registry => registry.Register("source", source),
            timeProvider: new FixedTimeProvider(RoutingFixture.Origin));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("source"));
            Outcome outcome = await SendAsync(
                sender,
                EncodeMessage(
                    "forwarded",
                    "body",
                    scheduledEnqueueTime: RoutingFixture.Origin.AddHours(-2).UtcDateTime));
            Assert.Equal(Accepted.Code, outcome.DescriptorCode);
            Assert.Equal(0, source.Count);
            Assert.Equal("forwarded", Assert.Single(routing.Queue("sink").Peek(10)).MessageId);
            await sender.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Future_scheduled_send_to_a_forwarding_queue_is_still_rejected()
    {
        using var routing = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"source","Properties":{"ForwardTo":"sink"}},
              {"Name":"sink"}]}]}}
            """);
        MessageQueue source = routing.Queue("source");
        using var fixture = QueueDeliveryFixture.Start(
            registry => registry.Register("source", source),
            timeProvider: new FixedTimeProvider(RoutingFixture.Origin));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("source"));
            Outcome outcome = await SendAsync(
                sender,
                EncodeMessage(
                    "future",
                    "body",
                    scheduledEnqueueTime: RoutingFixture.Origin.AddMinutes(5).UtcDateTime));
            Rejected rejected = Assert.IsType<Rejected>(outcome);
            Assert.Equal(AmqpErrorCode.NotAllowed.ToString(), rejected.Error!.Condition.ToString());
            Assert.Equal(0, source.Count);
            Assert.Equal(0, routing.Queue("sink").Count);
            await sender.CloseAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Failing_durable_send_and_settlement_are_not_acknowledged_as_success()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-native-delivery-");
        try
        {
            string path = Path.Combine(directory.FullName, "broker.db");
            using var queue = new MessageQueue("orders", path);
            using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("orders", queue));
            var connection = await ConnectAsync(fixture.Port);
            try
            {
                var session = await OpenSessionAsync(connection);
                var sender = (SendingAmqpLink)await OpenLinkAsync(session, SenderSettings("orders"));

                using (var database = OpenDatabase(path))
                {
                    using var sql = database.CreateCommand();
                    sql.CommandText = """
                        CREATE TRIGGER fail_insert BEFORE INSERT ON queue_messages
                        WHEN NEW.message_id = 'fail-send'
                        BEGIN
                            SELECT RAISE(ABORT, 'forced insert failure');
                        END;
                        """;
                    sql.ExecuteNonQuery();
                }

                Outcome failedSend = await SendAsync(sender, EncodeMessage("fail-send", "failed"));
                var sendRejection = Assert.IsType<Rejected>(failedSend);
                Assert.Equal(AmqpErrorCode.InternalError.ToString(), sendRejection.Error!.Condition.ToString());
                Assert.Contains("storage failed", sendRejection.Error.Description, StringComparison.OrdinalIgnoreCase);
                Assert.Equal(0, queue.Count);

                using (var database = OpenDatabase(path))
                {
                    using var sql = database.CreateCommand();
                    sql.CommandText = "DROP TRIGGER fail_insert;";
                    sql.ExecuteNonQuery();
                }

                Assert.Equal(Accepted.Code, (await SendAsync(sender, EncodeMessage("ok", "stored"))).DescriptorCode);
                var receiver = (ReceivingAmqpLink)await OpenLinkAsync(session, ReceiverSettings("orders", credit: 1));
                AmqpMessage received = await ReceiveAsync(receiver);
                Assert.Equal("stored", ReadBody(received));

                using (var database = OpenDatabase(path))
                {
                    using var sql = database.CreateCommand();
                    sql.CommandText = """
                        CREATE TRIGGER fail_delete BEFORE DELETE ON queue_messages
                        BEGIN
                            SELECT RAISE(ABORT, 'forced delete failure');
                        END;
                        """;
                    sql.ExecuteNonQuery();
                }

                Outcome failedComplete = await DisposeAsync(receiver, received, new Accepted());
                var completeRejection = Assert.IsType<Rejected>(failedComplete);
                Assert.Equal(AmqpErrorCode.InternalError.ToString(), completeRejection.Error!.Condition.ToString());
                Assert.Contains("storage failed", completeRejection.Error.Description, StringComparison.OrdinalIgnoreCase);
                Assert.Single(queue.Inspect(MessageState.Locked).Messages);

                // The failed settlement did not remove the durable row.
                using (var database = OpenDatabase(path))
                {
                    using var sql = database.CreateCommand();
                    sql.CommandText = "SELECT COUNT(*) FROM queue_messages WHERE queue_name = 'ORDERS';";
                    Assert.Equal(1L, sql.ExecuteScalar());
                }

                // The failed acknowledgement left the delivery unsettled, so the same
                // delivery can be settled again once storage recovers.
                using (var database = OpenDatabase(path))
                {
                    using var sql = database.CreateCommand();
                    sql.CommandText = "DROP TRIGGER fail_delete;";
                    sql.ExecuteNonQuery();
                }

                Assert.IsType<Accepted>(await DisposeAsync(receiver, received, new Accepted()));
                received.Dispose();
                Assert.Equal(0, queue.Count);
                await receiver.CloseAsync(TimeSpan.FromSeconds(5));
                await sender.CloseAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                await connection.CloseAsync(TimeSpan.FromSeconds(5));
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Batched_multi_credit_delivery_delivers_and_releases_unsettled_locks_on_close()
    {
        DirectoryInfo directory = Directory.CreateTempSubdirectory("sbl-batch-delivery-");
        try
        {
            string path = Path.Combine(directory.FullName, "broker.db");
            using var queue = new MessageQueue("orders", path);
            for (int i = 0; i < 20; i++)
            {
                queue.Enqueue(AmqpMessageCodec.DecodeSingle(EncodeMessage($"m-{i}", $"body-{i}")));
            }

            using var fixture = QueueDeliveryFixture.Start(registry => registry.Register("orders", queue));
            var connection = await ConnectAsync(fixture.Port);
            try
            {
                var session = await OpenSessionAsync(connection);
                var receiver = (ReceivingAmqpLink)await OpenLinkAsync(session, ReceiverSettings("orders", credit: 10));
                var received = new List<AmqpMessage>(10);
                for (int i = 0; i < 10; i++)
                {
                    received.Add(await ReceiveAsync(receiver));
                }

                // Settle first 5, leave remaining 5 unsettled when closing link.
                for (int i = 0; i < 5; i++)
                {
                    Assert.IsType<Accepted>(await DisposeAsync(receiver, received[i], new Accepted()));
                }

                foreach (AmqpMessage message in received)
                {
                    message.Dispose();
                }

                await receiver.CloseAsync(TimeSpan.FromSeconds(5));

                // Wait for close handler to release the 5 unsettled locks back to Active.
                DateTime deadline = DateTime.UtcNow.AddSeconds(5);
                while (queue.Inspect(maxMessages: 0).Counts.Locked > 0 && DateTime.UtcNow < deadline)
                {
                    await Task.Delay(20);
                }

                QueueCounts counts = queue.Inspect(maxMessages: 0).Counts;
                Assert.Equal(15, counts.Active);
                Assert.Equal(0, counts.Locked);
            }
            finally
            {
                await connection.CloseAsync(TimeSpan.FromSeconds(5));
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static SqliteConnection OpenDatabase(string path)
    {
        var database = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = path,
            Pooling = false,
        }.ToString());
        database.Open();
        return database;
    }
}
