using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Management;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ManagementEndpointTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private static readonly DateTimeOffset Now = new(2026, 3, 2, 12, 0, 0, TimeSpan.Zero);

    private sealed class AdvancingClock : TimeProvider
    {
        private long _ticks = Now.UtcTicks;
        internal volatile bool Running;
        public override DateTimeOffset GetUtcNow() =>
            new(Running ? Interlocked.Increment(ref _ticks) : Interlocked.Read(ref _ticks), TimeSpan.Zero);
    }

    [Fact]
    public async Task Peek_with_advancing_clock_updates_idle_metadata_once()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            var clock = new AdvancingClock();
            using var metadata = new ServiceBusLite.Administration.QueueMetadataStore(path);
            using var queues = new NativeQueues(metadata, clock);
            Assert.True(metadata.TryAdd(new ServiceBusLite.Administration.QueueMetadata("orders",
                """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><AutoDeleteOnIdle>PT5M</AutoDeleteOnIdle></QueueDescription>""")));
            using var observer = new Microsoft.Data.Sqlite.SqliteConnection(
                new Microsoft.Data.Sqlite.SqliteConnectionStringBuilder { DataSource = path, Pooling = false }.ToString());
            observer.Open();
            using var command = observer.CreateCommand();
            command.CommandText = """
                CREATE TABLE touches (ticks INTEGER);
                CREATE TRIGGER count_touches AFTER UPDATE OF last_activity_at ON queue_metadata
                BEGIN INSERT INTO touches VALUES (NEW.last_activity_at); END;
                """;
            command.ExecuteNonQuery();
            using var endpoint = new NativeManagementEndpoint(queues.Registry, (_, _, _) => clock.Running = true);
            using var fixture = new ListenerFixture(endpoint, queues.Registry, clock);
            var connection = await ConnectAsync(fixture.Port);
            try
            {
                var session = await OpenSessionAsync(connection);
                var response = await OpenResponseLinkAsync(session, "orders/$management", "reply", credit: 1);
                var request = await OpenRequestLinkAsync(session, "orders/$management");
                using var peek = CreateRequest(Map(("from-sequence-number", 1L), ("message-count", 1)),
                    "com.microsoft:peek-message", "reply", messageId: 42UL);
                Assert.IsType<Accepted>(await SendRequestAsync(request, peek));
                var (reply, _) = await ReceiveResponseAsync(response);
                AssertStatus(reply, 204);
                command.CommandText = "SELECT COUNT(*) FROM touches;";
                Assert.Equal(1L, command.ExecuteScalar());
            }
            finally
            {
                await CloseConnectionAsync(connection);
            }
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Fact]
    public async Task Queue_operations_preserve_managed_wire_semantics_and_typed_correlations()
    {
        var clock = new FixedClock(Now);
        var calls = new ConcurrentQueue<AuthorizationCall>();
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue("orders", new QueueOptions(), clock);
        registry.Register("orders", queue);
        using var endpoint = new NativeManagementEndpoint(
            registry,
            (connectionId, entityPath, operation) =>
            {
                calls.Enqueue(new AuthorizationCall(connectionId, entityPath, operation));
                return true;
            });
        using var fixture = new ListenerFixture(endpoint, registry, clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            const string replyTo = "reply-orders";
            var responseLink = await OpenResponseLinkAsync(session, "orders/$management", replyTo, credit: 100);
            var requestLink = await OpenRequestLinkAsync(session, "orders/$management");

            using var emptyPeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 10)),
                "com.microsoft:peek-message",
                replyTo,
                messageId: 42UL);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, emptyPeek));
            (AmqpEnvelope emptyResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(emptyResponse, 204);
            Assert.Equal(42UL, emptyResponse.CorrelationId);
            Assert.Empty(Messages(emptyResponse));
            var firstCall = Assert.Single(calls);
            Assert.True(firstCall.ConnectionId > 0);
            Assert.Equal("orders", firstCall.EntityPath);
            Assert.Equal("com.microsoft:peek-message", firstCall.Operation);

            Enqueue(queue, "peeked", messageId: "stored-1");
            var guidId = Guid.Parse("11111111-2222-3333-4444-555555555555");
            using var peek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 10)),
                "com.microsoft:peek-message",
                replyTo,
                messageId: guidId);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, peek));
            (AmqpEnvelope peekResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(peekResponse, 200);
            Assert.Equal(guidId, peekResponse.CorrelationId);
            byte[] peekedBytes = MessageBytes(Assert.Single(Messages(peekResponse)));
            AmqpEnvelope peekedEnvelope = AmqpMessageCodec.DecodeEnvelope(peekedBytes);
            Assert.Equal("peeked", peekedEnvelope.Body.Value);
            Assert.Equal("stored-1", peekedEnvelope.MessageId);
            Assert.NotNull(peekedEnvelope.MessageAnnotations);
            Assert.True(peekedEnvelope.MessageAnnotations!.ContainsKey("x-opt-sequence-number"));
            Assert.Equal(0, Assert.IsType<int>(peekedEnvelope.MessageAnnotations["x-opt-message-state"]));

            var binaryId = new byte[] { 0, 1, 2, 255 };
            using var binaryPeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyTo,
                messageId: binaryId);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, binaryPeek));
            (AmqpEnvelope binaryResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(binaryResponse, 200);
            Assert.Equal(binaryId, Assert.IsType<byte[]>(binaryResponse.CorrelationId));

            DateTimeOffset due = Now.AddMinutes(5);
            byte[] scheduledWire = EncodeScheduledMessage("scheduled", due, ttl: 30_000u);
            using var schedule = CreateRequest(
                Map(("messages", new List<AmqpMap> { Map(("message", scheduledWire)) })),
                "com.microsoft:schedule-message",
                replyTo,
                messageId: "schedule-id");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, schedule));
            (AmqpEnvelope scheduleResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(scheduleResponse, 200);
            Assert.Equal("schedule-id", scheduleResponse.CorrelationId);
            long scheduledSequence = Convert.ToInt64(Assert.Single(Values(scheduleResponse, "sequence-numbers")),
                CultureInfo.InvariantCulture);
            Assert.True(scheduledSequence > 0);
            Assert.Equal(1, queue.Inspect().Counts.Scheduled);
            MessageSnapshot scheduledSnapshot = Assert.Single(queue.Inspect(MessageState.Scheduled).Messages);
            Assert.Equal(due, scheduledSnapshot.ScheduledFor);

            using var peekScheduled = CreateRequest(
                Map(("from-sequence-number", scheduledSequence), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyTo,
                messageId: "peek-scheduled-id");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, peekScheduled));
            (AmqpEnvelope peekScheduledResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(peekScheduledResponse, 200);
            AmqpEnvelope peekScheduledEnvelope = AmqpMessageCodec.DecodeEnvelope(
                MessageBytes(Assert.Single(Messages(peekScheduledResponse))));
            Assert.Equal(2, Assert.IsType<int>(peekScheduledEnvelope.MessageAnnotations!["x-opt-message-state"]));

            using var cancel = CreateRequest(
                Map(("sequence-numbers", new List<long> { scheduledSequence })),
                "com.microsoft:cancel-scheduled-message",
                replyTo,
                messageId: "cancel-id");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, cancel));
            (AmqpEnvelope cancelResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(cancelResponse, 200);
            Assert.Equal("cancel-id", cancelResponse.CorrelationId);
            Assert.Empty(Body(cancelResponse));
            Assert.Equal(0, queue.Inspect().Counts.Scheduled);

            while (queue.Count > 0)
            {
                ReceivedMessage existing = queue.Receive(ReceiveMode.PeekLock)!;
                Assert.Equal(SettlementResult.Success, queue.Complete(existing.LockToken!));
            }

            long deferredSequence = Enqueue(queue, "deferred", messageId: "deferred-1");
            ReceivedMessage held = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(deferredSequence, held.SequenceNumber);
            Assert.Equal(SettlementResult.Success, queue.Defer(held.LockToken!));
            using var receiveDeferred = CreateRequest(
                Map(("sequence-numbers", new List<long> { deferredSequence }), ("receiver-settle-mode", 1u)),
                "com.microsoft:receive-by-sequence-number",
                replyTo,
                messageId: 90210UL);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, receiveDeferred));
            (AmqpEnvelope deferredResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(deferredResponse, 200);
            Assert.Equal(90210UL, deferredResponse.CorrelationId);
            AmqpMap deferredEntry = Assert.Single(Messages(deferredResponse));
            AmqpEnvelope deferredEnvelope = AmqpMessageCodec.DecodeEnvelope(MessageBytes(deferredEntry));
            Assert.Equal("deferred", deferredEnvelope.Body.Value);
            Assert.Equal(1, Assert.IsType<int>(deferredEnvelope.MessageAnnotations!["x-opt-message-state"]));
            Assert.True(TryGetMapValue(deferredEntry, "lock-token", out object? rawLockToken));
            Guid lockToken = Assert.IsType<Guid>(rawLockToken);
            Assert.True(TryGetMapValue(deferredEntry, "lock-token", out _));

            using var completeDeferred = CreateRequest(
                Map(
                    ("lock-tokens", new List<Guid> { lockToken }),
                    ("disposition-status", "completed")),
                "com.microsoft:update-disposition",
                replyTo,
                messageId: 77UL);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, completeDeferred));
            (AmqpEnvelope completeResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(completeResponse, 200);
            Assert.Equal(77UL, completeResponse.CorrelationId);
            Assert.Empty(Body(completeResponse));
            Assert.Equal(0, queue.Count);

            using var missingDeferred = CreateRequest(
                Map(("sequence-numbers", new List<long> { deferredSequence }), ("receiver-settle-mode", 1u)),
                "com.microsoft:receive-by-sequence-number",
                replyTo,
                messageId: "missing-deferred");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, missingDeferred));
            (AmqpEnvelope missingResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(missingResponse, 404);
            Assert.Equal("missing-deferred", missingResponse.CorrelationId);
            Assert.Equal("The deferred message was not found.", missingResponse.ApplicationProperties!["statusDescription"]);
            Assert.Equal("com.microsoft:message-not-found",
                Assert.IsType<AmqpSymbol>(missingResponse.ApplicationProperties["errorCondition"]).Value);
            Assert.Empty(Messages(missingResponse));

            long radDeferredSequence = Enqueue(queue, "deferred-rad", messageId: "deferred-rad-1");
            ReceivedMessage heldRad = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(radDeferredSequence, heldRad.SequenceNumber);
            Assert.Equal(SettlementResult.Success, queue.Defer(heldRad.LockToken!));
            using var peekDeferred = CreateRequest(
                Map(("from-sequence-number", radDeferredSequence), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyTo,
                messageId: "peek-deferred-id");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, peekDeferred));
            (AmqpEnvelope peekDeferredResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(peekDeferredResponse, 200);
            AmqpEnvelope peekDeferredEnvelope = AmqpMessageCodec.DecodeEnvelope(
                MessageBytes(Assert.Single(Messages(peekDeferredResponse))));
            Assert.Equal(1, Assert.IsType<int>(peekDeferredEnvelope.MessageAnnotations!["x-opt-message-state"]));

            using var receiveDeferredRad = CreateRequest(
                Map(("sequence-numbers", new List<long> { radDeferredSequence }), ("receiver-settle-mode", 0u)),
                "com.microsoft:receive-by-sequence-number",
                replyTo,
                messageId: "deferred-rad-req");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, receiveDeferredRad));
            (AmqpEnvelope deferredRadResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(deferredRadResponse, 200);
            AmqpMap deferredRadEntry = Assert.Single(Messages(deferredRadResponse));
            AmqpEnvelope deferredRadEnvelope = AmqpMessageCodec.DecodeEnvelope(MessageBytes(deferredRadEntry));
            Assert.Equal("deferred-rad", deferredRadEnvelope.Body.Value);
            Assert.Equal(1, Assert.IsType<int>(deferredRadEnvelope.MessageAnnotations!["x-opt-message-state"]));
            Assert.False(TryGetMapValue(deferredRadEntry, "lock-token", out _));

            Enqueue(queue, "renew", messageId: "renew-1");
            ReceivedMessage locked = queue.Receive(ReceiveMode.PeekLock)!;
            Assert.NotNull(locked.LockToken);
            Guid renewToken = new(Convert.FromHexString(locked.LockToken!));
            using var renew = CreateRequest(
                Map(("lock-tokens", new List<Guid> { renewToken })),
                "com.microsoft:renew-lock",
                replyTo,
                messageId: 12UL);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, renew));
            (AmqpEnvelope renewResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(renewResponse, 200);
            Assert.Equal(12UL, renewResponse.CorrelationId);
            DateTime expiration = Assert.IsType<DateTime>(Assert.Single(Values(renewResponse, "expirations")));
            Assert.Equal(Now.AddMinutes(1).UtcDateTime, expiration);
            Assert.Equal(Now.AddMinutes(1), queue.Inspect(MessageState.Locked).Messages[0].LockedUntil);

            using var abandon = CreateRequest(
                Map(
                    ("lock-tokens", new List<Guid> { renewToken }),
                    ("disposition-status", "abandoned")),
                "com.microsoft:update-disposition",
                replyTo,
                messageId: "abandon");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, abandon));
            (AmqpEnvelope abandonResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(abandonResponse, 200);
            Assert.Equal(1, queue.Count);

            using var lostLock = CreateRequest(
                Map(
                    ("lock-tokens", new List<Guid> { renewToken }),
                    ("disposition-status", "completed")),
                "com.microsoft:update-disposition",
                replyTo,
                messageId: "lost");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, lostLock));
            (AmqpEnvelope lostResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(lostResponse, 410);
            Assert.Equal("lost", lostResponse.CorrelationId);
            Assert.Equal("Message lock was lost.", lostResponse.ApplicationProperties!["statusDescription"]);
            Assert.Empty(Body(lostResponse));

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Schedule_assigns_stable_ids_to_missing_ids_and_preserves_typed_ids()
    {
        var clock = new FixedClock(Now);
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue("orders", new QueueOptions(), clock);
        registry.Register("orders", queue);
        using var endpoint = new NativeManagementEndpoint(registry, (_, _, _) => true);
        using var fixture = new ListenerFixture(endpoint, registry, clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            const string replyTo = "reply-schedule-ids";
            var responseLink = await OpenResponseLinkAsync(session, "orders/$management", replyTo, credit: 10);
            var requestLink = await OpenRequestLinkAsync(session, "orders/$management");

            DateTimeOffset due = Now.AddMinutes(5);
            var typedId = Guid.Parse("11111111-2222-3333-4444-555555555555");
            byte[] missingWire = EncodeScheduledMessage("missing-id", due, ttl: null, sessionId: null, messageId: null);
            byte[] typedWire = EncodeScheduledMessage("typed-id", due, ttl: null, sessionId: null, messageId: typedId);
            using var schedule = CreateRequest(
                Map(("messages", new List<AmqpMap>
                {
                    Map(("message", missingWire)),
                    Map(("message", typedWire)),
                })),
                "com.microsoft:schedule-message",
                replyTo,
                messageId: "schedule-ids");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, schedule));
            (AmqpEnvelope response, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(response, 200);
            Assert.Equal(2, Values(response, "sequence-numbers").Count);

            IReadOnlyList<MessageSnapshot> scheduled =
                queue.Inspect(MessageState.Scheduled).Messages;
            Assert.Equal(2, scheduled.Count);
            MessageSnapshot missing = scheduled.Single(message => message.MessageId != typedId.ToString());
            MessageSnapshot typed = scheduled.Single(message => message.MessageId == typedId.ToString());
            Assert.Equal(typedId.ToString(), typed.MessageId);
            Assert.Equal(typedWire, typed.Payload);
            AmqpEnvelope typedEnvelope = AmqpMessageCodec.DecodeEnvelope(typed.Payload!);
            Assert.Equal(typedId, Assert.IsType<Guid>(typedEnvelope.MessageId));
            Assert.Equal("typed-id", typedEnvelope.Body.Value);

            string generated = Assert.IsType<string>(missing.MessageId);
            Assert.True(Guid.TryParseExact(generated, "N", out _), $"Unexpected generated id '{generated}'.");
            Assert.NotEqual(missingWire, missing.Payload);
            AmqpEnvelope missingEnvelope = AmqpMessageCodec.DecodeEnvelope(missing.Payload!);
            Assert.Equal(generated, Assert.IsType<string>(missingEnvelope.MessageId));
            Assert.Equal("missing-id", missingEnvelope.Body.Value);
            Assert.Equal(due.UtcDateTime, missingEnvelope.MessageAnnotations!["x-opt-scheduled-enqueue-time"]);

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Errors_authorization_and_bounds_fail_closed()
    {
        const string secret = "secret-credential-must-not-be-echoed";
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue("orders", new QueueOptions(), new FixedClock(Now));
        registry.Register("orders", queue);
        using var endpoint = new NativeManagementEndpoint(
            registry,
            (connectionId, entityPath, operation) =>
            {
                Assert.True(connectionId > 0);
                Assert.Equal("orders", entityPath);
                if (operation == "com.microsoft:renew-lock")
                {
                    throw new InvalidOperationException(secret);
                }

                return operation != "com.microsoft:cancel-scheduled-message";
            });
        using var fixture = new ListenerFixture(endpoint, registry, new FixedClock(Now));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            const string replyTo = "reply-errors";
            var responseLink = await OpenResponseLinkAsync(session, "orders/$management", replyTo, credit: 20);
            var requestLink = await OpenRequestLinkAsync(session, "orders/$management");

            using var denied = CreateRequest(Map(), "com.microsoft:cancel-scheduled-message", replyTo, messageId: 42UL);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, denied));
            (AmqpEnvelope deniedResponse, byte[] deniedWire) = await ReceiveResponseAsync(responseLink);
            AssertStatus(deniedResponse, 401);
            Assert.Equal(42UL, deniedResponse.CorrelationId);
            Assert.Equal("Unauthorized", deniedResponse.ApplicationProperties!["statusDescription"]);
            Assert.Equal("amqp:unauthorized-access",
                Assert.IsType<AmqpSymbol>(deniedResponse.ApplicationProperties["errorCondition"]).Value);
            Assert.Empty(Body(deniedResponse));

            using var throwing = CreateRequest(
                Map(("lock-tokens", new List<Guid>())),
                "com.microsoft:renew-lock",
                replyTo,
                messageId: "throw");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, throwing));
            (AmqpEnvelope throwingResponse, byte[] throwingWire) = await ReceiveResponseAsync(responseLink);
            AssertStatus(throwingResponse, 401);
            Assert.Equal("throw", throwingResponse.CorrelationId);
            Assert.Equal(-1, throwingWire.AsSpan().IndexOf(Encoding.UTF8.GetBytes(secret)));
            Assert.Equal(-1, deniedWire.AsSpan().IndexOf(Encoding.UTF8.GetBytes(secret)));

            using var badBody = AmqpMessage.Create(new AmqpValue { Value = "not-a-map" });
            badBody.Properties.MessageId = (MessageId)"bad-body";
            badBody.Properties.ReplyTo = replyTo;
            badBody.ApplicationProperties.Map["operation"] = "com.microsoft:peek-message";
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, badBody));
            (AmqpEnvelope badBodyResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(badBodyResponse, 400);
            Assert.Equal("bad-body", badBodyResponse.CorrelationId);
            Assert.Equal("Invalid or unsupported management request.",
                badBodyResponse.ApplicationProperties!["statusDescription"]);
            Assert.Empty(Body(badBodyResponse));

            using var unknown = CreateRequest(Map(), "com.microsoft:not-a-real-operation", replyTo, messageId: "unknown");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, unknown));
            (AmqpEnvelope unknownResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(unknownResponse, 400);
            Assert.Equal("unknown", unknownResponse.CorrelationId);
            Assert.Empty(Body(unknownResponse));

            using var missingOperation = AmqpMessage.Create(new AmqpValue { Value = Map() });
            missingOperation.Properties.MessageId = (MessageId)"missing-op";
            missingOperation.Properties.ReplyTo = replyTo;
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, missingOperation));
            (AmqpEnvelope missingOperationResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(missingOperationResponse, 400);
            Assert.Empty(Body(missingOperationResponse));

            DateTimeOffset due = Now.AddMinutes(5);
            byte[] invalidSchedulePayload = AmqpMessageCodec.Encode(new AmqpMessageContent
            {
                Body = AmqpBody.FromValue("missing scheduled time"),
            });
            foreach (byte[] payload in new[] { [], invalidSchedulePayload })
            {
                using var invalidSchedule = CreateRequest(
                    Map(("messages", new List<AmqpMap> { Map(("message", payload)) })),
                    "com.microsoft:schedule-message",
                    replyTo,
                    messageId: "bad-schedule");
                Assert.IsType<Accepted>(await SendRequestAsync(requestLink, invalidSchedule));
                (AmqpEnvelope invalidScheduleResponse, _) = await ReceiveResponseAsync(responseLink);
                AssertStatus(invalidScheduleResponse, 400);
                Assert.Empty(Body(invalidScheduleResponse));
            }

            for (int index = 0; index < 2; index++)
            {
                byte[] largeWire = AmqpMessageCodec.Encode(new AmqpMessageContent
                {
                    Body = AmqpBody.FromData([new byte[200 * 1024]]),
                });
                queue.Enqueue(AmqpMessageCodec.DecodeSingle(largeWire));
            }

            using var oversizedPeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 2)),
                "com.microsoft:peek-message",
                replyTo,
                messageId: 88UL);
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, oversizedPeek));
            (AmqpEnvelope oversizedPeekResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(oversizedPeekResponse, 400);
            Assert.Equal(88UL, oversizedPeekResponse.CorrelationId);
            Assert.Empty(Body(oversizedPeekResponse));

            registry.Update("orders", new QueueOptions { Status = MessagingStatus.Disabled });
            byte[] scheduledWire = EncodeScheduledMessage("disabled", due);
            using var disabledSchedule = CreateRequest(
                Map(("messages", new List<AmqpMap> { Map(("message", scheduledWire)) })),
                "com.microsoft:schedule-message",
                replyTo,
                messageId: "disabled");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, disabledSchedule));
            (AmqpEnvelope disabledResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(disabledResponse, 400);
            Assert.Equal("disabled", disabledResponse.CorrelationId);
            Assert.Equal("com.microsoft:entity-disabled",
                Assert.IsType<AmqpSymbol>(disabledResponse.ApplicationProperties!["errorCondition"]).Value);
            Assert.Equal("The messaging entity is disabled for this operation.",
                disabledResponse.ApplicationProperties["statusDescription"]);
            Assert.Empty(Body(disabledResponse));

            using var disabledReceive = CreateRequest(
                Map(("sequence-numbers", new List<long> { 1L }), ("receiver-settle-mode", 1u)),
                "com.microsoft:receive-by-sequence-number",
                replyTo,
                messageId: "disabled-receive");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, disabledReceive));
            (AmqpEnvelope disabledReceiveResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(disabledReceiveResponse, 400);
            Assert.Equal("com.microsoft:entity-disabled",
                Assert.IsType<AmqpSymbol>(disabledReceiveResponse.ApplicationProperties!["errorCondition"]).Value);

            await Assert.ThrowsAsync<AmqpException>(() => OpenRequestLinkAsync(session, "missing/$management"));
            await Assert.ThrowsAsync<AmqpException>(() => OpenRequestLinkAsync(session, "$management"));

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Links_pair_per_connection_reply_to_and_bound_pending_work()
    {
        int authorized = 0;
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue("orders", new QueueOptions(), new FixedClock(Now));
        registry.Register("orders", queue);
        using var endpoint = new NativeManagementEndpoint(
            registry,
            (connectionId, entityPath, operation) =>
            {
                Interlocked.Increment(ref authorized);
                return entityPath == "orders" && operation == "com.microsoft:peek-message";
            });
        using var fixture = new ListenerFixture(endpoint, registry, new FixedClock(Now));
        var connectionA = await ConnectAsync(fixture.Port, "management-a");
        var connectionB = await ConnectAsync(fixture.Port, "management-b");
        try
        {
            var sessionA = await OpenSessionAsync(connectionA);
            const string replyA = "reply-a";
            var requestA = await OpenRequestLinkAsync(sessionA, "orders/$management");
            for (int index = 0; index < NativeManagementEndpoint.MaxPendingResponsesPerConnection; index++)
            {
                using var request = CreateRequest(
                    Map(("from-sequence-number", 1L), ("message-count", 1)),
                    "com.microsoft:peek-message",
                    replyA,
                    messageId: (ulong)index);
                Assert.IsType<Accepted>(await SendRequestAsync(requestA, request));
            }

            Assert.Equal(NativeManagementEndpoint.MaxPendingResponsesPerConnection, Volatile.Read(ref authorized));
            using var overflow = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyA,
                messageId: 1000UL);
            Outcome overflowOutcome = await SendRequestAsync(requestA, overflow);
            Rejected rejected = Assert.IsType<Rejected>(overflowOutcome);
            Assert.Equal("amqp:resource-limit-exceeded", rejected.Error?.Condition.ToString());
            Assert.Equal(NativeManagementEndpoint.MaxPendingResponsesPerConnection, Volatile.Read(ref authorized));

            var responseA = await OpenResponseLinkAsync(
                sessionA,
                "orders/$management",
                replyA,
                credit: NativeManagementEndpoint.MaxPendingResponsesPerConnection);
            for (int index = 0; index < NativeManagementEndpoint.MaxPendingResponsesPerConnection; index++)
            {
                (AmqpEnvelope response, _) = await ReceiveResponseAsync(responseA);
                AssertStatus(response, 204);
                Assert.Equal((ulong)index, response.CorrelationId);
            }

            Assert.Null(await responseA.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));
            using var afterDrain = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyA,
                messageId: "after-drain");
            Assert.IsType<Accepted>(await SendRequestAsync(requestA, afterDrain));
            (AmqpEnvelope afterDrainResponse, _) = await ReceiveResponseAsync(responseA);
            AssertStatus(afterDrainResponse, 204);
            Assert.Equal("after-drain", afterDrainResponse.CorrelationId);

            var sessionB = await OpenSessionAsync(connectionB);
            const string sharedReply = "reply-shared";
            var responseB = await OpenResponseLinkAsync(sessionB, "orders/$management", sharedReply, credit: 5);
            using var crossScope = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                sharedReply,
                messageId: "cross-scope");
            Assert.IsType<Accepted>(await SendRequestAsync(requestA, crossScope));
            Assert.Null(await responseB.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));

            var sessionA2 = await OpenSessionAsync(connectionA);
            var responseA2 = await OpenResponseLinkAsync(sessionA2, "orders/$management", sharedReply, credit: 5);
            (AmqpEnvelope crossScopeResponse, _) = await ReceiveResponseAsync(responseA2);
            AssertStatus(crossScopeResponse, 204);
            Assert.Equal("cross-scope", crossScopeResponse.CorrelationId);
            Assert.Null(await responseB.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));

            var requestB = await OpenRequestLinkAsync(sessionB, "orders/$management");
            using var connectionBRequest = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                sharedReply,
                messageId: "connection-b");
            Assert.IsType<Accepted>(await SendRequestAsync(requestB, connectionBRequest));
            (AmqpEnvelope connectionBResponse, _) = await ReceiveResponseAsync(responseB);
            AssertStatus(connectionBResponse, 204);
            Assert.Equal("connection-b", connectionBResponse.CorrelationId);

            const string replyOne = "reply-one";
            const string replyTwo = "reply-two";
            var responseOne = await OpenResponseLinkAsync(sessionA, "orders/$management", replyOne, credit: 5);
            var responseTwo = await OpenResponseLinkAsync(sessionA, "orders/$management", replyTwo, credit: 5);
            using var requestOne = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyOne,
                messageId: "one");
            using var requestTwo = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyTwo,
                messageId: "two");
            Assert.IsType<Accepted>(await SendRequestAsync(requestA, requestOne));
            Assert.IsType<Accepted>(await SendRequestAsync(requestA, requestTwo));
            (AmqpEnvelope responseOneEnvelope, _) = await ReceiveResponseAsync(responseOne);
            (AmqpEnvelope responseTwoEnvelope, _) = await ReceiveResponseAsync(responseTwo);
            Assert.Equal("one", responseOneEnvelope.CorrelationId);
            Assert.Equal("two", responseTwoEnvelope.CorrelationId);
            Assert.Null(await responseOne.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));
            Assert.Null(await responseTwo.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));

            const string closedReply = "reply-closed";
            var closingResponse = await OpenResponseLinkAsync(sessionA, "orders/$management", closedReply, credit: 0);
            using var dropped = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                closedReply,
                messageId: "dropped");
            Assert.IsType<Accepted>(await SendRequestAsync(requestA, dropped));
            await closingResponse.CloseAsync(CallTimeout);

            var reopenedResponse = await OpenResponseLinkAsync(sessionA, "orders/$management", closedReply, credit: 5);
            Assert.Null(await reopenedResponse.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));
            using var fresh = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                closedReply,
                messageId: "fresh");
            Assert.IsType<Accepted>(await SendRequestAsync(requestA, fresh));
            (AmqpEnvelope freshResponse, _) = await ReceiveResponseAsync(reopenedResponse);
            Assert.Equal("fresh", freshResponse.CorrelationId);
        }
        finally
        {
            await CloseConnectionAsync(connectionA);
            await CloseConnectionAsync(connectionB);
        }
    }

    [Theory]
    [InlineData("com.microsoft:schedule-message")]
    [InlineData("com.microsoft:cancel-scheduled-message")]
    public async Task Subscription_rejects_schedule_and_cancel_without_mutating_messages(string operation)
    {
        const string path = "events/Subscriptions/all";
        const string address = path + "/$management";
        const string replyTo = "reply-sub";
        var clock = new FixedClock(Now);
        var registry = new NativeEntityRegistry();
        using var subscription = new MessageQueue(path, new QueueOptions(), clock);
        registry.Register(path, subscription, allowSend: false);
        var due = Now.AddMinutes(5);
        long sequence = subscription.Schedule(
            AmqpMessageCodec.DecodeSingle(EncodeScheduledMessage("existing", due)), due);
        using var endpoint = new NativeManagementEndpoint(registry, (_, _, _) => true);
        using var fixture = new ListenerFixture(endpoint, registry, clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            var responseLink = await OpenResponseLinkAsync(session, address, replyTo, credit: 1);
            var requestLink = await OpenRequestLinkAsync(session, address);
            AmqpMap body = operation == "com.microsoft:schedule-message"
                ? Map(("messages", new List<AmqpMap> { Map(("message", EncodeScheduledMessage("direct", due))) }))
                : Map(("sequence-numbers", new List<long> { sequence }));
            using var request = CreateRequest(body, operation, replyTo, messageId: "sub-request");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, request));
            (AmqpEnvelope response, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(response, 400);
            Assert.Empty(Body(response));
            Assert.Equal(sequence, Assert.Single(subscription.Inspect(MessageState.Scheduled).Messages).SequenceNumber);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Dead_letter_stale_entity_subscription_and_topic_routing()
    {
        var entityPaths = new ConcurrentQueue<string>();
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue("orders", new QueueOptions(), new FixedClock(Now));
        registry.Register("orders", queue);
        using var endpoint = new NativeManagementEndpoint(
            registry,
            (connectionId, entityPath, operation) =>
            {
                entityPaths.Enqueue(entityPath);
                return true;
            });
        using var fixture = new ListenerFixture(endpoint, registry, new FixedClock(Now));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            const string mainReply = "reply-main";
            var mainResponseLink = await OpenResponseLinkAsync(session, "orders/$management", mainReply, credit: 5);
            var mainRequestLink = await OpenRequestLinkAsync(session, "orders/$management");
            Enqueue(queue, "dead", messageId: "dead-1");
            ReceivedMessage received = queue.Receive(ReceiveMode.PeekLock)!;
            Guid deadToken = new(Convert.FromHexString(received.LockToken!));
            using var suspend = CreateRequest(
                Map(
                    ("lock-tokens", new List<Guid> { deadToken }),
                    ("disposition-status", "suspended"),
                    ("deadletter-reason", "invalid"),
                    ("deadletter-description", "bad order")),
                "com.microsoft:update-disposition",
                mainReply,
                messageId: "suspend");
            Assert.IsType<Accepted>(await SendRequestAsync(mainRequestLink, suspend));
            (AmqpEnvelope suspendResponse, _) = await ReceiveResponseAsync(mainResponseLink);
            AssertStatus(suspendResponse, 200);
            Assert.Empty(Body(suspendResponse));
            Assert.Equal(1, queue.DeadLetterQueue.Count);

            const string dlqReply = "reply-dlq";
            const string dlqAddress = "ORDERS/$DEADLETTERQUEUE/$MANAGEMENT";
            var dlqResponseLink = await OpenResponseLinkAsync(session, dlqAddress, dlqReply, credit: 5);
            var dlqRequestLink = await OpenRequestLinkAsync(session, dlqAddress);
            using var dlqPeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 10)),
                "com.microsoft:peek-message",
                dlqReply,
                messageId: "dlq-peek");
            Assert.IsType<Accepted>(await SendRequestAsync(dlqRequestLink, dlqPeek));
            (AmqpEnvelope dlqPeekResponse, _) = await ReceiveResponseAsync(dlqResponseLink);
            AssertStatus(dlqPeekResponse, 200);
            AmqpEnvelope deadEnvelope = AmqpMessageCodec.DecodeEnvelope(
                MessageBytes(Assert.Single(Messages(dlqPeekResponse))));
            Assert.Equal("dead", deadEnvelope.Body.Value);
            Assert.Equal("invalid", deadEnvelope.ApplicationProperties![AmqpMessageCodec.DeadLetterReasonProperty]);
            Assert.Equal("bad order", deadEnvelope.ApplicationProperties[AmqpMessageCodec.DeadLetterErrorDescriptionProperty]);
            Assert.Contains("orders/$deadletterqueue", entityPaths);

            byte[] scheduledWire = EncodeScheduledMessage("not-allowed", Now.AddMinutes(5));
            using var dlqSchedule = CreateRequest(
                Map(("messages", new List<AmqpMap> { Map(("message", scheduledWire)) })),
                "com.microsoft:schedule-message",
                dlqReply,
                messageId: "dlq-schedule");
            Assert.IsType<Accepted>(await SendRequestAsync(dlqRequestLink, dlqSchedule));
            (AmqpEnvelope dlqScheduleResponse, _) = await ReceiveResponseAsync(dlqResponseLink);
            AssertStatus(dlqScheduleResponse, 400);
            Assert.Empty(Body(dlqScheduleResponse));

            const string staleReply = "reply-stale";
            var staleResponseLink = await OpenResponseLinkAsync(session, "orders/$management", staleReply, credit: 5);
            var staleRequestLink = await OpenRequestLinkAsync(session, "orders/$management");
            Assert.True(registry.Delete("orders"));
            using var stalePeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                staleReply,
                messageId: "stale");
            Assert.IsType<Accepted>(await SendRequestAsync(staleRequestLink, stalePeek));
            (AmqpEnvelope staleResponse, _) = await ReceiveResponseAsync(staleResponseLink);
            AssertStatus(staleResponse, 404);
            Assert.Equal("stale", staleResponse.CorrelationId);
            Assert.Empty(Body(staleResponse));

            using var replacement = new MessageQueue("orders", new QueueOptions(), new FixedClock(Now));
            Enqueue(replacement, "replacement", messageId: "new-1");
            registry.Register("orders", replacement);
            using var oldLinkPeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                staleReply,
                messageId: "old-link");
            Assert.IsType<Accepted>(await SendRequestAsync(staleRequestLink, oldLinkPeek));
            (AmqpEnvelope oldLinkResponse, _) = await ReceiveResponseAsync(staleResponseLink);
            AssertStatus(oldLinkResponse, 404);

            const string freshReply = "reply-fresh";
            var freshResponseLink = await OpenResponseLinkAsync(session, "orders/$management", freshReply, credit: 5);
            var freshRequestLink = await OpenRequestLinkAsync(session, "orders/$management");
            using var freshPeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                freshReply,
                messageId: "fresh-link");
            Assert.IsType<Accepted>(await SendRequestAsync(freshRequestLink, freshPeek));
            (AmqpEnvelope freshResponse, _) = await ReceiveResponseAsync(freshResponseLink);
            AssertStatus(freshResponse, 200);
            Assert.Equal("replacement", AmqpMessageCodec.DecodeEnvelope(
                MessageBytes(Assert.Single(Messages(freshResponse)))).Body.Value);

            using var subscription = new MessageQueue("events/Subscriptions/all", new QueueOptions(), new FixedClock(Now));
            Enqueue(subscription, "subscription-message", messageId: "sub-1");
            registry.Register("events/Subscriptions/all", subscription, allowSend: false);
            const string subReply = "reply-sub";
            var subResponseLink = await OpenResponseLinkAsync(
                session, "events/Subscriptions/all/$management", subReply, credit: 5);
            var subRequestLink = await OpenRequestLinkAsync(session, "events/Subscriptions/all/$management");
            using var subPeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                subReply,
                messageId: "sub-peek");
            Assert.IsType<Accepted>(await SendRequestAsync(subRequestLink, subPeek));
            (AmqpEnvelope subPeekResponse, _) = await ReceiveResponseAsync(subResponseLink);
            AssertStatus(subPeekResponse, 200);
            Assert.Equal("subscription-message", AmqpMessageCodec.DecodeEnvelope(
                MessageBytes(Assert.Single(Messages(subPeekResponse)))).Body.Value);
            Assert.Contains("events/Subscriptions/all", entityPaths);

            using var topicScheduled = new MessageQueue("events/$scheduled", new QueueOptions(), new FixedClock(Now));
            registry.Register("events", topicScheduled);
            const string topicReply = "reply-topic";
            var topicResponseLink = await OpenResponseLinkAsync(session, "events/$management", topicReply, credit: 5);
            var topicRequestLink = await OpenRequestLinkAsync(session, "events/$management");
            using var topicSchedule = CreateRequest(
                Map(("messages", new List<AmqpMap> { Map(("message", scheduledWire)) })),
                "com.microsoft:schedule-message",
                topicReply,
                messageId: "topic-schedule");
            Assert.IsType<Accepted>(await SendRequestAsync(topicRequestLink, topicSchedule));
            (AmqpEnvelope topicScheduleResponse, _) = await ReceiveResponseAsync(topicResponseLink);
            AssertStatus(topicScheduleResponse, 200);
            long topicSequence = Convert.ToInt64(
                Assert.Single(Values(topicScheduleResponse, "sequence-numbers")),
                CultureInfo.InvariantCulture);
            Assert.Equal(1, topicScheduled.Inspect().Counts.Scheduled);

            using var topicPeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                topicReply,
                messageId: "topic-peek");
            Assert.IsType<Accepted>(await SendRequestAsync(topicRequestLink, topicPeek));
            (AmqpEnvelope topicPeekResponse, _) = await ReceiveResponseAsync(topicResponseLink);
            AssertStatus(topicPeekResponse, 400);

            using var topicCancel = CreateRequest(
                Map(("sequence-numbers", new List<long> { topicSequence })),
                "com.microsoft:cancel-scheduled-message",
                topicReply,
                messageId: "topic-cancel");
            Assert.IsType<Accepted>(await SendRequestAsync(topicRequestLink, topicCancel));
            (AmqpEnvelope topicCancelResponse, _) = await ReceiveResponseAsync(topicResponseLink);
            AssertStatus(topicCancelResponse, 200);
            Assert.Equal(0, topicScheduled.Inspect().Counts.Scheduled);

            await dlqRequestLink.CloseAsync(CallTimeout);
            await dlqResponseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Session_operations_enforce_owner_and_session_state()
    {
        var clock = new FixedClock(Now);
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue(
            "guarded",
            new QueueOptions
            {
                RequiresSession = true,
                LockDuration = TimeSpan.FromSeconds(30),
            },
            clock);
        registry.Register("guarded", queue);
        Assert.NotNull(queue.TryAcquireSession("owned-session", "owner-token"));
        long ownerConnectionId = 0;
        var endpoint = new NativeManagementEndpoint(
            registry,
            (connectionId, entityPath, operation) =>
            {
                ownerConnectionId = connectionId;
                return entityPath == "guarded";
            },
            (connectionId, associatedLinkName) =>
                connectionId == ownerConnectionId && associatedLinkName == "owner-link" ? "owner-token" : null);
        using var fixture = new ListenerFixture(endpoint, registry, clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            const string replyTo = "reply-session";
            var responseLink = await OpenResponseLinkAsync(session, "guarded/$management", replyTo, credit: 50);
            var requestLink = await OpenRequestLinkAsync(session, "guarded/$management");

            using var getEmpty = CreateRequest(
                Map(("session-id", "owned-session")),
                "com.microsoft:get-session-state",
                replyTo,
                messageId: "get-empty",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, getEmpty));
            (AmqpEnvelope getEmptyResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(getEmptyResponse, 200);
            AmqpMap emptyState = Body(getEmptyResponse);
            Assert.True(TryGetMapValue(emptyState, "session-state", out object? initial));
            Assert.Null(initial);

            byte[] stateBytes = [1, 2, 3, 4];
            using var setState = CreateRequest(
                Map(("session-id", "owned-session"), ("session-state", stateBytes)),
                "com.microsoft:set-session-state",
                replyTo,
                messageId: "set-state",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, setState));
            (AmqpEnvelope setStateResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(setStateResponse, 200);
            Assert.Empty(Body(setStateResponse));

            using var getState = CreateRequest(
                Map(("session-id", "owned-session")),
                "com.microsoft:get-session-state",
                replyTo,
                messageId: "get-state",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, getState));
            (AmqpEnvelope getStateResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(getStateResponse, 200);
            Assert.True(TryGetMapValue(Body(getStateResponse), "session-state", out object? currentState));
            Assert.Equal(stateBytes, Assert.IsType<byte[]>(currentState));

            using var spoofed = CreateRequest(
                Map(("session-id", "owned-session")),
                "com.microsoft:get-session-state",
                replyTo,
                messageId: "spoof",
                associatedLink: "forged-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, spoofed));
            (AmqpEnvelope spoofedResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(spoofedResponse, 410);
            Assert.Equal("com.microsoft:session-lock-lost",
                Assert.IsType<AmqpSymbol>(spoofedResponse.ApplicationProperties!["errorCondition"]).Value);
            Assert.Equal("Session lock was lost.", spoofedResponse.ApplicationProperties["statusDescription"]);

            using var missingLink = CreateRequest(
                Map(("session-id", "owned-session")),
                "com.microsoft:get-session-state",
                replyTo,
                messageId: "missing-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, missingLink));
            (AmqpEnvelope missingLinkResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(missingLinkResponse, 410);
            Assert.Equal("com.microsoft:session-lock-lost",
                Assert.IsType<AmqpSymbol>(missingLinkResponse.ApplicationProperties!["errorCondition"]).Value);

            Enqueue(queue, "session-message", messageId: "session-1", sessionId: "owned-session");
            using var peekWithoutSession = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyTo,
                messageId: "peek-no-session",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, peekWithoutSession));
            (AmqpEnvelope peekWithoutSessionResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(peekWithoutSessionResponse, 400);

            using var sessionPeek = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1), ("session-id", "owned-session")),
                "com.microsoft:peek-message",
                replyTo,
                messageId: "peek-session",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, sessionPeek));
            (AmqpEnvelope sessionPeekResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(sessionPeekResponse, 200);
            Assert.Equal("session-message", AmqpMessageCodec.DecodeEnvelope(
                MessageBytes(Assert.Single(Messages(sessionPeekResponse)))).Body.Value);

            using var renewSession = CreateRequest(
                Map(("session-id", "owned-session")),
                "com.microsoft:renew-session-lock",
                replyTo,
                messageId: "renew-session",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, renewSession));
            (AmqpEnvelope renewSessionResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(renewSessionResponse, 200);
            DateTime expiration = Assert.IsType<DateTime>(
                GetMapValue(Body(renewSessionResponse), "expiration"));
            Assert.Equal(Now.AddSeconds(30).UtcDateTime, expiration);

            using var sessions = CreateRequest(
                Map(("last-updated-time", Now.UtcDateTime), ("skip", 0), ("top", 10)),
                "com.microsoft:get-message-sessions",
                replyTo,
                messageId: "sessions");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, sessions));
            (AmqpEnvelope sessionsResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(sessionsResponse, 200);
            AmqpArray ids = Assert.IsType<AmqpArray>(GetMapValue(Body(sessionsResponse), "sessions-ids"));
            Assert.Equal(["owned-session"], ids.Items.Select(id => Assert.IsType<string>(id)));

            using var renewLock = CreateRequest(
                Map(("lock-tokens", new List<Guid>())),
                "com.microsoft:renew-lock",
                replyTo,
                messageId: "session-renew-lock",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, renewLock));
            (AmqpEnvelope renewLockResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(renewLockResponse, 400);

            Assert.True(queue.TryReceiveSession(
                "owned-session",
                "owner-token",
                ReceiveMode.PeekLock,
                out ReceivedMessage? received));
            Assert.NotNull(received);
            Assert.NotNull(received!.LockToken);
            Guid lockToken = new(Convert.FromHexString(received.LockToken!));
            using var wrongOwnerSettlement = CreateRequest(
                Map(
                    ("session-id", "owned-session"),
                    ("lock-tokens", new List<Guid> { lockToken }),
                    ("disposition-status", "completed")),
                "com.microsoft:update-disposition",
                replyTo,
                messageId: "wrong-owner-settle",
                associatedLink: "forged-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, wrongOwnerSettlement));
            (AmqpEnvelope wrongOwnerResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(wrongOwnerResponse, 410);
            Assert.Equal("com.microsoft:session-lock-lost",
                Assert.IsType<AmqpSymbol>(wrongOwnerResponse.ApplicationProperties!["errorCondition"]).Value);

            using var settlement = CreateRequest(
                Map(
                    ("session-id", "owned-session"),
                    ("lock-tokens", new List<Guid> { lockToken }),
                    ("disposition-status", "completed")),
                "com.microsoft:update-disposition",
                replyTo,
                messageId: "owner-settle",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, settlement));
            (AmqpEnvelope settlementResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(settlementResponse, 200);
            Assert.Empty(Body(settlementResponse));
            Assert.Equal(0, queue.Count);

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Disposed_endpoint_clears_pending_and_rejects_new_attachments()
    {
        int authorizationCalls = 0;
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue("orders", new QueueOptions(), new FixedClock(Now));
        registry.Register("orders", queue);
        var endpoint = new NativeManagementEndpoint(
            registry,
            (connectionId, entityPath, operation) =>
            {
                Interlocked.Increment(ref authorizationCalls);
                return true;
            });
        using var fixture = new ListenerFixture(endpoint, registry, new FixedClock(Now));
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            const string replyTo = "reply-dispose";
            var responseLink = await OpenResponseLinkAsync(session, "orders/$management", replyTo, credit: 0);
            var requestLink = await OpenRequestLinkAsync(session, "orders/$management");
            using var pending = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyTo,
                messageId: "pending");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, pending));

            endpoint.Dispose();
            endpoint.Dispose();
            responseLink.SetTotalLinkCredit(5, applyNow: true);
            Assert.Null(await responseLink.ReceiveMessageAsync(TimeSpan.FromMilliseconds(250)));

            using var afterDispose = CreateRequest(
                Map(("from-sequence-number", 1L), ("message-count", 1)),
                "com.microsoft:peek-message",
                replyTo,
                messageId: "after-dispose");
            Outcome outcome = await SendRequestAsync(requestLink, afterDispose);
            Rejected rejected = Assert.IsType<Rejected>(outcome);
            Assert.Equal("amqp:connection:forced", rejected.Error?.Condition.ToString());
            Assert.Equal(1, authorizationCalls);
            await Assert.ThrowsAsync<AmqpException>(() => OpenRequestLinkAsync(session, "orders/$management"));

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Schedule_with_a_past_timestamp_activates_immediately_without_expiring()
    {
        var clock = new FixedClock(Now);
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue(
            "orders", new QueueOptions { DefaultTimeToLive = TimeSpan.FromHours(1) }, clock);
        registry.Register("orders", queue);
        using var endpoint = new NativeManagementEndpoint(registry, (_, _, _) => true);
        using var fixture = new ListenerFixture(endpoint, registry, clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            const string replyTo = "reply-past-schedule";
            var responseLink = await OpenResponseLinkAsync(session, "orders/$management", replyTo, credit: 5);
            var requestLink = await OpenRequestLinkAsync(session, "orders/$management");
            byte[] wire = EncodeScheduledMessage("past", Now.AddHours(-2));
            using var schedule = CreateRequest(
                Map(("messages", new List<AmqpMap> { Map(("message", wire)) })),
                "com.microsoft:schedule-message",
                replyTo,
                messageId: "past-schedule-id");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, schedule));
            (AmqpEnvelope response, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(response, 200);
            long sequence = Convert.ToInt64(
                Assert.Single(Values(response, "sequence-numbers")),
                CultureInfo.InvariantCulture);
            Assert.True(sequence > 0);

            Assert.Equal(1, queue.Count);
            Assert.Equal(0, queue.Inspect().Counts.Scheduled);
            MessageSnapshot only = Assert.Single(queue.Inspect(MessageState.Active).Messages);
            Assert.Equal(clock.GetUtcNow(), only.EnqueuedTime);
            Assert.Equal(clock.GetUtcNow() + TimeSpan.FromHours(1), only.ExpiresAt);
            Assert.Null(only.ScheduledFor);

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Batch_delete_messages_honours_cutoff_cap_states_dlq_status_and_validation()
    {
        var clock = new FixedClock(Now);
        var operations = new ConcurrentQueue<string>();
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue("orders", new QueueOptions(), clock);
        registry.Register("orders", queue);
        using var endpoint = new NativeManagementEndpoint(
            registry,
            (_, _, operation) =>
            {
                operations.Enqueue(operation);
                return true;
            });
        using var fixture = new ListenerFixture(endpoint, registry, clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            const string replyTo = "reply-delete";
            var responseLink = await OpenResponseLinkAsync(session, "orders/$management", replyTo, credit: 20);
            var requestLink = await OpenRequestLinkAsync(session, "orders/$management");

            // Empty queue returns 204 with message-count 0.
            using var emptyDelete = CreateRequest(
                Map(("message-count", 10), ("enqueued-time-utc", Now.AddSeconds(1).UtcDateTime)),
                "com.microsoft:batch-delete-messages",
                replyTo,
                messageId: "delete-empty");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, emptyDelete));
            (AmqpEnvelope emptyResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(emptyResponse, 204);
            Assert.Equal(0, GetMapValue(Body(emptyResponse), "message-count"));
            Assert.Contains("com.microsoft:batch-delete-messages", operations);

            // Seed deferred, locked, scheduled, two active before cutoff, one at cutoff.
            long deferredSeq = Enqueue(queue, "deferred");
            Assert.Equal(SettlementResult.Success, queue.Defer(queue.Receive(ReceiveMode.PeekLock)!.LockToken!));
            Enqueue(queue, "locked");
            ReceivedMessage held = queue.Receive(ReceiveMode.PeekLock)!;
            queue.Schedule(AmqpMessageCodec.DecodeSingle(EncodeScheduledMessage("scheduled", Now.AddMinutes(5))), Now.AddMinutes(5));
            Enqueue(queue, "active-1");
            clock.Advance(TimeSpan.FromSeconds(1));
            Enqueue(queue, "active-2");
            clock.Advance(TimeSpan.FromSeconds(1));
            DateTimeOffset cutoff = clock.GetUtcNow();
            Enqueue(queue, "at-cutoff");

            // Cap at 1 deletes earliest active message.
            using var deleteOne = CreateRequest(
                Map(("message-count", 1), ("enqueued-time-utc", cutoff.UtcDateTime)),
                "com.microsoft:batch-delete-messages",
                replyTo,
                messageId: "delete-one");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, deleteOne));
            (AmqpEnvelope oneResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(oneResponse, 200);
            Assert.Equal(1, GetMapValue(Body(oneResponse), "message-count"));

            // Second call deletes only active-2 (at-cutoff is preserved).
            using var deleteRest = CreateRequest(
                Map(("message-count", 10), ("enqueued-time-utc", cutoff.UtcDateTime)),
                "com.microsoft:batch-delete-messages",
                replyTo,
                messageId: "delete-rest");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, deleteRest));
            (AmqpEnvelope restResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(restResponse, 200);
            Assert.Equal(1, GetMapValue(Body(restResponse), "message-count"));
            Assert.Equal(1, queue.Count);
            Assert.Equal(1, queue.Inspect(MessageState.Locked).Counts.Locked);
            Assert.Equal(1, queue.Inspect(MessageState.Deferred).Counts.Deferred);
            Assert.Equal(1, queue.Inspect(MessageState.Scheduled).Counts.Scheduled);

            // Validation errors.
            foreach (int badCount in new[] { 0, -1, NativeManagementEndpoint.MaxDeleteMessages + 1 })
            {
                using var bad = CreateRequest(
                    Map(("message-count", badCount), ("enqueued-time-utc", cutoff.UtcDateTime)),
                    "com.microsoft:batch-delete-messages",
                    replyTo,
                    messageId: $"bad-{badCount}");
                Assert.IsType<Accepted>(await SendRequestAsync(requestLink, bad));
                (AmqpEnvelope badResponse, _) = await ReceiveResponseAsync(responseLink);
                AssertStatus(badResponse, 400);
            }

            using var missingTime = CreateRequest(
                Map(("message-count", 1)),
                "com.microsoft:batch-delete-messages",
                replyTo,
                messageId: "missing-time");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, missingTime));
            (AmqpEnvelope missingTimeResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(missingTimeResponse, 400);

            using var unexpectedSession = CreateRequest(
                Map(("message-count", 1), ("enqueued-time-utc", cutoff.AddMinutes(1).UtcDateTime), ("session-id", "s1")),
                "com.microsoft:batch-delete-messages",
                replyTo,
                messageId: "unexpected-session");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, unexpectedSession));
            (AmqpEnvelope unexpectedSessionResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(unexpectedSessionResponse, 400);

            // Dead-letter subqueue deletion.
            Assert.Equal(SettlementResult.Success, queue.DeadLetter(held.LockToken!, "bad"));
            const string dlqReply = "reply-dlq-delete";
            var dlqResponseLink = await OpenResponseLinkAsync(session, "orders/$deadletterqueue/$management", dlqReply, credit: 5);
            var dlqRequestLink = await OpenRequestLinkAsync(session, "orders/$deadletterqueue/$management");
            using var dlqDelete = CreateRequest(
                Map(("message-count", 5), ("enqueued-time-utc", cutoff.AddMinutes(1).UtcDateTime)),
                "com.microsoft:batch-delete-messages",
                dlqReply,
                messageId: "dlq-delete");
            Assert.IsType<Accepted>(await SendRequestAsync(dlqRequestLink, dlqDelete));
            (AmqpEnvelope dlqDeleteResponse, _) = await ReceiveResponseAsync(dlqResponseLink);
            AssertStatus(dlqDeleteResponse, 200);
            Assert.Equal(1, GetMapValue(Body(dlqDeleteResponse), "message-count"));
            Assert.Equal(0, queue.DeadLetterQueue.Count);

            // Status enforcement: SendDisabled allows, ReceiveDisabled and Disabled reject with entity-disabled.
            queue.UpdateOptions(new QueueOptions { Status = MessagingStatus.SendDisabled });
            using var sendDisabledDelete = CreateRequest(
                Map(("message-count", 1), ("enqueued-time-utc", cutoff.AddMinutes(1).UtcDateTime)),
                "com.microsoft:batch-delete-messages",
                replyTo,
                messageId: "send-disabled-delete");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, sendDisabledDelete));
            (AmqpEnvelope sendDisabledResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(sendDisabledResponse, 200);
            Assert.Equal(1, GetMapValue(Body(sendDisabledResponse), "message-count"));

            Enqueue(queue, "blocked");
            foreach (MessagingStatus blockedStatus in new[] { MessagingStatus.ReceiveDisabled, MessagingStatus.Disabled })
            {
                queue.UpdateOptions(new QueueOptions { Status = blockedStatus });
                using var blockedDelete = CreateRequest(
                    Map(("message-count", 1), ("enqueued-time-utc", cutoff.AddMinutes(1).UtcDateTime)),
                    "com.microsoft:batch-delete-messages",
                    replyTo,
                    messageId: $"blocked-{blockedStatus}");
                Assert.IsType<Accepted>(await SendRequestAsync(requestLink, blockedDelete));
                (AmqpEnvelope blockedResponse, _) = await ReceiveResponseAsync(responseLink);
                AssertStatus(blockedResponse, 400);
                Assert.Equal("com.microsoft:entity-disabled",
                    Assert.IsType<AmqpSymbol>(blockedResponse.ApplicationProperties!["errorCondition"]).Value);
            }

            Assert.Equal(1, queue.Count);
            Assert.NotNull(queue.RetrieveDeferred(deferredSeq, ReceiveMode.ReceiveAndDelete));

            await dlqRequestLink.CloseAsync(CallTimeout);
            await dlqResponseLink.CloseAsync(CallTimeout);
            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Batch_delete_messages_enforces_session_owner_and_scope()
    {
        var clock = new FixedClock(Now);
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue(
            "session-delete",
            new QueueOptions { RequiresSession = true, LockDuration = TimeSpan.FromSeconds(30) },
            clock);
        registry.Register("session-delete", queue);
        Assert.NotNull(queue.TryAcquireSession("s1", "owner-token"));
        Enqueue(queue, "s1-msg", sessionId: "s1");
        Enqueue(queue, "s2-msg", sessionId: "s2");
        long ownerConnectionId = 0;
        using var endpoint = new NativeManagementEndpoint(
            registry,
            (connectionId, entityPath, _) =>
            {
                ownerConnectionId = connectionId;
                return entityPath == "session-delete";
            },
            (connectionId, associatedLinkName) =>
                connectionId == ownerConnectionId && associatedLinkName == "owner-link" ? "owner-token" : null);
        using var fixture = new ListenerFixture(endpoint, registry, clock);
        var connection = await ConnectAsync(fixture.Port);
        try
        {
            var session = await OpenSessionAsync(connection);
            const string replyTo = "reply-session-delete";
            var responseLink = await OpenResponseLinkAsync(session, "session-delete/$management", replyTo, credit: 10);
            var requestLink = await OpenRequestLinkAsync(session, "session-delete/$management");

            using var missingSession = CreateRequest(
                Map(("message-count", 5), ("enqueued-time-utc", Now.AddMinutes(1).UtcDateTime)),
                "com.microsoft:batch-delete-messages",
                replyTo,
                messageId: "missing-session",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, missingSession));
            (AmqpEnvelope missingSessionResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(missingSessionResponse, 400);

            using var wrongOwner = CreateRequest(
                Map(("message-count", 5), ("enqueued-time-utc", Now.AddMinutes(1).UtcDateTime), ("session-id", "s1")),
                "com.microsoft:batch-delete-messages",
                replyTo,
                messageId: "wrong-owner",
                associatedLink: "forged-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, wrongOwner));
            (AmqpEnvelope wrongOwnerResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(wrongOwnerResponse, 410);
            Assert.Equal("com.microsoft:session-lock-lost",
                Assert.IsType<AmqpSymbol>(wrongOwnerResponse.ApplicationProperties!["errorCondition"]).Value);

            using var validDelete = CreateRequest(
                Map(("message-count", 5), ("enqueued-time-utc", Now.AddMinutes(1).UtcDateTime), ("session-id", "s1")),
                "com.microsoft:batch-delete-messages",
                replyTo,
                messageId: "valid-session-delete",
                associatedLink: "owner-link");
            Assert.IsType<Accepted>(await SendRequestAsync(requestLink, validDelete));
            (AmqpEnvelope validResponse, _) = await ReceiveResponseAsync(responseLink);
            AssertStatus(validResponse, 200);
            Assert.Equal(1, GetMapValue(Body(validResponse), "message-count"));
            Assert.Empty(queue.Peek(sessionId: "s1"));
            Assert.Single(queue.Peek(sessionId: "s2"));

            await requestLink.CloseAsync(CallTimeout);
            await responseLink.CloseAsync(CallTimeout);
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    private static byte[] EncodeScheduledMessage(
        string body,
        DateTimeOffset due,
        uint? ttl = null,
        string? sessionId = null) =>
        EncodeScheduledMessage(body, due, ttl, sessionId, "scheduled-message");

    private static byte[] EncodeScheduledMessage(
        string body,
        DateTimeOffset due,
        uint? ttl,
        string? sessionId,
        object? messageId)
    {
        var content = new AmqpMessageContent
        {
            Header = ttl is { } value ? new AmqpHeader { Ttl = value } : null,
            MessageAnnotations = new AmqpAnnotationCollection(
                [new(new AmqpSymbol("x-opt-scheduled-enqueue-time"), due.UtcDateTime)]),
            Properties = new AmqpProperties
            {
                MessageId = messageId,
                GroupId = sessionId,
            },
            Body = AmqpBody.FromValue(body),
        };
        return AmqpMessageCodec.Encode(content);
    }

    private static long Enqueue(MessageQueue queue, string body, object? messageId = null, string? sessionId = null)
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties
            {
                MessageId = messageId,
                GroupId = sessionId,
            },
            Body = AmqpBody.FromValue(body),
        });
        return queue.Enqueue(AmqpMessageCodec.DecodeSingle(wire));
    }

    private static AmqpMessage CreateRequest(
        AmqpMap body,
        string? operation,
        string replyTo,
        object? messageId = null,
        string? associatedLink = null)
    {
        var message = AmqpMessage.Create(new AmqpValue { Value = body });
        message.Properties.MessageId = ToMessageId(messageId);
        message.Properties.ReplyTo = replyTo;
        if (operation is not null)
        {
            message.ApplicationProperties.Map["operation"] = operation;
        }

        if (associatedLink is not null)
        {
            message.ApplicationProperties.Map["associated-link-name"] = associatedLink;
        }

        return message;
    }

    private static AmqpMap Map(params (string Key, object? Value)[] entries)
    {
        var map = new AmqpMap();
        foreach ((string key, object? value) in entries)
        {
            map[new MapKey(key)] = value!;
        }

        return map;
    }

    private static MessageId? ToMessageId(object? value) => value switch
    {
        null => null,
        string text => (MessageId)text,
        ulong number => (MessageId)number,
        Guid guid => (MessageId)guid,
        byte[] bytes => (MessageId)new ArraySegment<byte>(bytes),
        _ => throw new ArgumentException("Unsupported test message identifier.", nameof(value)),
    };

    private static async Task<Outcome> SendRequestAsync(SendingAmqpLink sender, AmqpMessage message)
    {
        ArraySegment<byte> tag = new(Guid.NewGuid().ToByteArray());
        try
        {
            return await sender.SendMessageAsync(message, tag, AmqpConstants.NullBinary, CallTimeout);
        }
        finally
        {
            message.Dispose();
        }
    }

    private static async Task<(AmqpEnvelope Envelope, byte[] Wire)> ReceiveResponseAsync(ReceivingAmqpLink link)
    {
        AmqpMessage? response = await link.ReceiveMessageAsync(CallTimeout);
        Assert.NotNull(response);
        response!.Deserialize(SectionFlag.All);
        byte[] wire = AmqpMessageCodec.Encode(response);
        link.DisposeDelivery(response, true, AmqpConstants.AcceptedOutcome);
        response.Dispose();
        return (AmqpMessageCodec.DecodeEnvelope(wire), wire);
    }

    private static void AssertStatus(AmqpEnvelope response, int statusCode)
    {
        Assert.NotNull(response.ApplicationProperties);
        Assert.Equal(statusCode, response.ApplicationProperties!["statusCode"]);
    }

    private static AmqpMap Body(AmqpEnvelope response) => Assert.IsType<AmqpMap>(response.Body.Value);

    private static List<AmqpMap> Messages(AmqpEnvelope response) =>
        [.. Assert.IsType<List<object?>>(GetMapValue(Body(response), "messages")).Select(item => Assert.IsType<AmqpMap>(item))];

    private static IReadOnlyList<object?> Values(AmqpEnvelope response, string key)
    {
        object? value = GetMapValue(Body(response), key);
        return value switch
        {
            List<object?> list => list,
            AmqpArray array => array,
            var other => throw new InvalidOperationException(
                $"Expected a list or array, got {other?.GetType().Name ?? "null"}."),
        };
    }

    private static byte[] MessageBytes(AmqpMap entry) =>
        Assert.IsType<byte[]>(GetMapValue(entry, "message"));

    private static object GetMapValue(AmqpMap map, string key) =>
        TryGetMapValue(map, key, out object? value) ? value! : throw new InvalidOperationException($"Missing map key '{key}'.");

    private static bool TryGetMapValue(AmqpMap map, string key, out object? value)
    {
        foreach (KeyValuePair<MapKey, object> pair in map)
        {
            if (pair.Key.Key is string text && string.Equals(text, key, StringComparison.Ordinal))
            {
                value = pair.Value;
                return true;
            }
        }

        value = null;
        return false;
    }

    private static async Task<AmqpConnection> ConnectAsync(int port, string container = "management-test-client")
    {
        var factory = new AmqpConnectionFactory();
        return await factory.OpenConnectionAsync(
            new Uri($"amqp://127.0.0.1:{port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            CallTimeout);
    }

    private static async Task<AmqpSession> OpenSessionAsync(AmqpConnection connection)
    {
        var session = connection.CreateSession(new AmqpSessionSettings());
        await session.OpenAsync(CallTimeout);
        return session;
    }

    private static async Task<SendingAmqpLink> OpenRequestLinkAsync(AmqpSession session, string entityAddress)
    {
        var settings = new AmqpLinkSettings
        {
            LinkName = "management-request-" + Guid.NewGuid().ToString("N"),
            Role = false,
            Source = new Source { Address = "request-source" },
            Target = new Target { Address = entityAddress },
            InitialDeliveryCount = 0,
        };
        var link = new SendingAmqpLink(session, settings);
        await link.OpenAsync(CallTimeout);
        return link;
    }

    private static async Task<ReceivingAmqpLink> OpenResponseLinkAsync(
        AmqpSession session,
        string entityAddress,
        string replyTo,
        uint credit)
    {
        var settings = new AmqpLinkSettings
        {
            LinkName = "management-response-" + Guid.NewGuid().ToString("N"),
            Role = true,
            Source = new Source { Address = entityAddress },
            Target = new Target { Address = replyTo },
            TotalLinkCredit = credit,
            AutoSendFlow = credit > 0,
        };
        var link = new ReceivingAmqpLink(session, settings);
        await link.OpenAsync(CallTimeout);
        return link;
    }

    private static async Task CloseConnectionAsync(AmqpConnection connection)
    {
        try
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(2));
        }
        catch (Exception)
        {
            try
            {
                connection.Abort();
            }
            catch (Exception)
            {
            }
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class ListenerFixture : IDisposable
    {
        public ListenerFixture(
            NativeManagementEndpoint endpoint,
            NativeEntityRegistry registry,
            TimeProvider timeProvider)
        {
            Port = FreePort();
            var options = new NativeListenerOptions
            {
                Port = Port,
                ShutdownTimeout = TimeSpan.FromSeconds(2),
                OperationTimeout = CallTimeout,
                TimeProvider = timeProvider,
            };
            Listener = new NativeListener(options, registry, new NativeListenerHooks
            {
                Management = endpoint,
            });
            Listener.Start();
        }

        public int Port { get; }
        public NativeListener Listener { get; }

        public void Dispose() => Listener.Dispose();
    }

    private sealed class FixedClock(DateTimeOffset now) : TimeProvider
    {
        private DateTimeOffset _now = now;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed record AuthorizationCall(
        long ConnectionId,
        string EntityPath,
        string Operation);
}
