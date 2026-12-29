using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class SessionRestartTests : IDisposable
{
    private const string Config = """
        {"UserConfig":{"Namespaces":[{"Name":"local",
          "Queues":[{"Name":"orders","Properties":{"RequiresSession":true,"LockDuration":"PT1M"}},
                    {"Name":"ordinary","Properties":{"LockDuration":"PT1M"}}],
          "Topics":[{"Name":"events","Subscriptions":[
            {"Name":"workers","Properties":{"RequiresSession":true,"LockDuration":"PT1M"}}
          ]}]
        }]}}
        """;

    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory();
    private readonly ManualTimeProvider _clock = new(RoutingFixture.Origin);
    private string Original => Path.Combine(_directory.FullName, "original.db");
    private string Restart => Path.Combine(_directory.FullName, "restart.db");

    public void Dispose() => _directory.Delete(recursive: true);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Reload_drains_expired_delivery_before_tail_but_respects_live_lock(bool restart)
    {
        var updated = ForwardOrders();
        using (var metadata = OpenStore(Original))
        using (var broker = new NativeQueues(metadata, _clock))
        {
            var source = GetQueue(broker, "orders");
            source.Enqueue(SessionTestSupport.CreateMessage("first", "A"));
            source.Enqueue(SessionTestSupport.CreateMessage("tail", "A"));
            Assert.NotNull(source.TryAcquireSession("A", "old"));
            var delivery = Receive(source, "A", "old");
            Assert.Throws<InvalidOperationException>(() => metadata.ApplyConfiguration(updated));
            Assert.True(source.ValidateSessionLock("A", "old"));
            if (!restart)
            {
                _clock.Advance(TimeSpan.FromMinutes(2));
                AssertDrain(metadata, broker);
                return;
            }
            CopyWhileLocked();
            Assert.Equal(SettlementResult.Success, source.Complete(delivery.LockToken!));
        }

        using var restarted = OpenStore(Restart);
        using var recovered = new NativeQueues(restarted, _clock);
        AssertDrain(restarted, recovered);

        void AssertDrain(QueueMetadataStore store, NativeQueues queues)
        {
            Assert.True(store.ApplyConfiguration(updated).Applied);
            Assert.Equal(["first", "tail"], GetQueue(queues, "ordinary").Peek(2).Select(m => m.MessageId));
            Assert.Empty(GetQueue(queues, "orders").Peek());
        }
    }

    private static BrokerConfiguration ForwardOrders(string additionalProperties = "") =>
        ConfigJsonParser.Parse(Config.Replace(
            "\"orders\",\"Properties\":{",
            "\"orders\",\"Properties\":{\"ForwardTo\":\"ordinary\"," + additionalProperties,
            StringComparison.Ordinal));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Reload_rolls_back_recovered_dead_letters_before_retry(bool forwardDeadLetters)
    {
        using (var metadata = OpenStore(Original))
        using (var broker = new NativeQueues(metadata, _clock))
        {
            var source = GetQueue(broker, "orders");
            source.Enqueue(new Message
            {
                MessageId = "expired",
                SessionId = "A",
                Payload = SessionTestSupport.CreateMessage("expired", "A").Payload,
                TimeToLive = TimeSpan.FromSeconds(1),
            });
            source.Enqueue(SessionTestSupport.CreateMessage("exhausted", "A"));
            source.Enqueue(SessionTestSupport.CreateMessage("tail", "A"));
            Assert.NotNull(source.TryAcquireSession("A", "old"));
            Receive(source, "A", "old");
            Receive(source, "A", "old");
            CopyWhileLocked();
        }

        _clock.Advance(TimeSpan.FromSeconds(2));
        var route = forwardDeadLetters ? "\"ForwardDeadLetteredMessagesTo\":\"events\"," : "";
        var updated = ForwardOrders(route + "\"MaxDeliveryCount\":1,\"DeadLetteringOnMessageExpiration\":true,");
        using var restarted = OpenStore(Restart);
        using var recovered = new NativeQueues(restarted, _clock);
        using var db = OpenDatabase(Restart);
        using var command = db.CreateCommand();
        command.CommandText = """
            CREATE TRIGGER fail_tail BEFORE INSERT ON queue_messages WHEN NEW.message_id = 'tail'
            BEGIN SELECT RAISE(ABORT, 'failure after recovery'); END;
            """;
        command.ExecuteNonQuery();
        var failure = Assert.Throws<SqliteException>(() => restarted.ApplyConfiguration(updated));
        Assert.Contains("failure after recovery", failure.Message);
        command.CommandText = "SELECT COUNT(*) FROM queue_messages WHERE lock_token IS NOT NULL";
        Assert.Equal(2L, command.ExecuteScalar());
        command.CommandText = "DROP TRIGGER fail_tail";
        command.ExecuteNonQuery();

        Assert.True(restarted.ApplyConfiguration(updated).Applied);
        var errors = forwardDeadLetters
            ? GetQueue(recovered, "events/Subscriptions/workers")
            : GetQueue(recovered, "orders").DeadLetterQueue;
        Assert.Equal(["MessageTimeToLiveExpired", "MaxDeliveryCountExceeded"],
            errors.Peek(4).Select(m => m.DeadLetterReason));
        Assert.Equal("tail", Assert.Single(GetQueue(recovered, "ordinary").Peek(2)).MessageId);
    }

    [Theory]
    [InlineData("orders", false)]
    [InlineData("orders", true)]
    [InlineData("events/Subscriptions/workers", false)]
    [InlineData("events/Subscriptions/workers", true)]
    public void Restart_releases_only_session_deliveries_before_acquisition_and_renewal(
        string path,
        bool next
    )
    {
        ReceivedMessage original;
        string ordinaryToken;
        using (var metadata = OpenStore(Original))
        {
            using var broker = new NativeQueues(metadata, _clock);
            var queue = GetQueue(broker, path);
            void Send(string id, string session)
            {
                if (path == "orders")
                {
                    queue.Enqueue(SessionTestSupport.CreateMessage(id, session));
                }
                else
                {
                    broker.Routing.Publish(
                        "events",
                        RoutingMessages.Encode(messageId: id, sessionId: session)
                    );
                }
            }

            Send("first", "A");
            Send("independent", "B");
            Send("second", "A");
            Assert.NotNull(queue.TryAcquireSession("A", "old"));
            Assert.True(queue.TrySetSessionState("A", "old", [1, 2]));
            original = Receive(queue, "A", "old");
            Assert.Equal("first", original.MessageId);
            Assert.Equal(1, original.DeliveryCount);
            var ordinary = GetQueue(broker, "ordinary");
            ordinary.Enqueue(SessionTestSupport.CreateMessage("control", "A"));
            ordinaryToken = ordinary.Receive(ReceiveMode.PeekLock)!.LockToken!;
            CopyWhileLocked();
        }

        _clock.Advance(TimeSpan.FromSeconds(2));
        using (var metadata = OpenStore(Restart))
        using (var broker = new NativeQueues(metadata, _clock))
        {
            var queue = GetQueue(broker, path);
            var lease = next
                ? queue.AcquireNextSession("new")
                : queue.TryAcquireSession("A", "new");
            Assert.Equal("A", lease?.SessionId);
            Assert.NotNull(queue.RenewSessionLock("A", "new"));
            // Inspect the committed recovery before a fresh delivery could overwrite it.
            using (var database = OpenDatabase(Restart))
            using (var command = database.CreateCommand())
            {
                command.CommandText = """
                    SELECT delivery_count FROM queue_messages
                    WHERE message_id = 'first' AND state = $active
                        AND lock_token IS NULL AND locked_until IS NULL
                    """;
                command.Parameters.AddWithValue("$active", (int)MessageState.Active);
                Assert.Equal(1L, command.ExecuteScalar());
            }
            Assert.Equal(SettlementResult.LockLost, queue.Complete(original.LockToken!));
            Assert.Null(queue.RenewLock(original.LockToken!));
            Assert.Null(queue.RenewSessionLock("A", "old"));
            Assert.True(queue.TryGetSessionState("A", "new", out var state));
            Assert.Equal(new byte[] { 1, 2 }, state);
            Assert.Equal(
                SettlementResult.Success,
                GetQueue(broker, "ordinary").Complete(ordinaryToken)
            );

            Assert.Equal("B", queue.AcquireNextSession("other")?.SessionId);
            var independent = Receive(queue, "B", "other");
            Assert.Equal("independent", independent.MessageId);
            Assert.Equal(SettlementResult.Success, queue.Complete(independent.LockToken!));

            var first = Receive(queue, "A", "new");
            Assert.Equal(original.SequenceNumber, first.SequenceNumber);
            Assert.Equal(2, first.DeliveryCount);
            Assert.NotEqual(original.LockToken, first.LockToken);
            _clock.Advance(TimeSpan.FromSeconds(30));
            Assert.NotNull(queue.RenewSessionLock("A", "new"));
            _clock.Advance(TimeSpan.FromSeconds(31));
            Assert.Equal(SettlementResult.LockLost, queue.Abandon(original.LockToken!));
            Assert.Equal(SettlementResult.Success, queue.Complete(first.LockToken!));
        }

        using var reopened = OpenStore(Restart);
        using var recovered = new NativeQueues(reopened, _clock);
        var remaining = GetQueue(recovered, path);
        Assert.Equal("A", remaining.AcquireNextSession("last")?.SessionId);
        var second = Receive(remaining, "A", "last");
        Assert.Equal("second", second.MessageId);
        Assert.Equal(1, second.DeliveryCount);
        Assert.Equal(SettlementResult.Success, remaining.Complete(second.LockToken!));
        Assert.Empty(remaining.Peek(10));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Restart_applies_expiration_before_delivery_limit_and_persists_the_result(
        bool deadLetterExpired
    )
    {
        var options = new QueueOptions
        {
            RequiresSession = true,
            MaxDeliveryCount = 1,
            DeadLetterOnExpiration = deadLetterExpired,
            LockDuration = TimeSpan.FromMinutes(1),
        };
        using (var queue = new MessageQueue("orders", Original, options, _clock))
        {
            queue.Enqueue(
                new Message
                {
                    MessageId = "expired",
                    SessionId = "A",
                    TimeToLive = TimeSpan.FromSeconds(1),
                }
            );
            queue.Enqueue(SessionTestSupport.CreateMessage("exhausted", "A"));
            Assert.NotNull(queue.TryAcquireSession("A", "old"));
            Receive(queue, "A", "old");
            Receive(queue, "A", "old");
            CopyWhileLocked();
        }

        _clock.Advance(TimeSpan.FromSeconds(2));
        using (var queue = new MessageQueue("orders", Restart, options, _clock))
        {
            Assert.Null(queue.AcquireNextSession("new"));
            Assert.Empty(queue.Peek(10));
        }
        using var reopened = new MessageQueue("orders", Restart, options, _clock);
        Assert.Empty(reopened.Peek(10));
        var reasons = reopened.DeadLetterQueue.Peek(10).Select(message => message.DeadLetterReason);
        string[] expected = deadLetterExpired
            ? ["MessageTimeToLiveExpired", "MaxDeliveryCountExceeded"]
            : ["MaxDeliveryCountExceeded"];
        Assert.Equal(expected, reasons);
    }

    [Fact]
    public void Restart_reconciles_a_large_mixed_session_before_renewing_redeliveries()
    {
        var options = new QueueOptions
        {
            RequiresSession = true,
            MaxDeliveryCount = 2,
            DeadLetterOnExpiration = true,
            LockDuration = TimeSpan.FromMinutes(1),
        };
        var staleTokens = new List<string>();
        var live = new List<long>();
        using (var queue = new MessageQueue("orders", Original, options, _clock))
        {
            Assert.NotNull(queue.TryAcquireSession("A", "old"));
            for (var i = 0; i < 76; i++)
            {
                var expires = i is 1 or 65;
                var exhausted = i is 2 or 66;
                var sequence = queue.Enqueue(
                    new Message
                    {
                        MessageId = $"item-{i}",
                        SessionId = "A",
                        TimeToLive = expires ? TimeSpan.FromSeconds(1) : TimeSpan.FromDays(1),
                    }
                );
                var delivery = Receive(queue, "A", "old");
                if (exhausted)
                {
                    Assert.Equal(SettlementResult.Success, queue.Abandon(delivery.LockToken!));
                    delivery = Receive(queue, "A", "old");
                    Assert.Equal(2, delivery.DeliveryCount);
                }
                else if (!expires)
                {
                    live.Add(sequence);
                }
                staleTokens.Add(delivery.LockToken!);
            }
            queue.Enqueue(SessionTestSupport.CreateMessage("tail", "A"));
            CopyWhileLocked();
        }

        _clock.Advance(TimeSpan.FromSeconds(2));
        using (var queue = new MessageQueue("orders", Restart, options, _clock))
        {
            Assert.Equal("A", queue.AcquireNextSession("new")?.SessionId);
            Assert.NotNull(queue.RenewSessionLock("A", "new"));
            Assert.Equal(live.Count + 1, queue.Count);
            foreach (var token in staleTokens)
            {
                Assert.Equal(SettlementResult.LockLost, queue.Complete(token));
            }
            AssertDeadLetters(queue);

            // Renew more than 64 locks together, leaving a few recovered rows untouched.
            var renewed = new List<string>();
            foreach (var sequence in live.Take(68))
            {
                var delivery = Receive(queue, "A", "new");
                Assert.Equal(sequence, delivery.SequenceNumber);
                Assert.Equal(2, delivery.DeliveryCount);
                renewed.Add(delivery.LockToken!);
            }
            for (var i = 0; i < 4; i++)
            {
                _clock.Advance(TimeSpan.FromSeconds(20));
                Assert.Equal(
                    _clock.GetUtcNow() + options.LockDuration,
                    queue.RenewSessionLock("A", "new")
                );
            }
            foreach (var token in renewed)
            {
                Assert.Equal(SettlementResult.Success, queue.Complete(token));
            }
        }

        using var reopened = new MessageQueue("orders", Restart, options, _clock);
        Assert.NotNull(reopened.TryAcquireSession("A", "last"));
        foreach (var sequence in live.Skip(68))
        {
            var delivery = Receive(reopened, "A", "last");
            Assert.Equal(sequence, delivery.SequenceNumber);
            Assert.Equal(2, delivery.DeliveryCount);
            Assert.Equal(SettlementResult.Success, reopened.Complete(delivery.LockToken!));
        }
        var tail = Receive(reopened, "A", "last");
        Assert.Equal("tail", tail.MessageId);
        Assert.Equal(1, tail.DeliveryCount);
        Assert.Equal(SettlementResult.Success, reopened.Complete(tail.LockToken!));
        Assert.Empty(reopened.Peek());
        AssertDeadLetters(reopened);

        static void AssertDeadLetters(MessageQueue queue)
        {
            Assert.Equal(
                [
                    ("item-1", "MessageTimeToLiveExpired"),
                    ("item-2", "MaxDeliveryCountExceeded"),
                    ("item-65", "MessageTimeToLiveExpired"),
                    ("item-66", "MaxDeliveryCountExceeded"),
                ],
                queue.DeadLetterQueue.Peek().Select(m => (m.MessageId, m.DeadLetterReason))
            );
        }
    }

    private QueueMetadataStore OpenStore(string path)
    {
        var store = new QueueMetadataStore(path) { Clock = _clock };
        store.SeedQueues(ConfigJsonParser.Parse(Config), Assert.Fail);
        return store;
    }

    private void CopyWhileLocked()
    {
        // Capture committed rows (including WAL changes) before any owner or broker cleanup.
        using var source = OpenDatabase(Original);
        using var command = source.CreateCommand();
        command.CommandText = "VACUUM INTO $destination";
        command.Parameters.AddWithValue("$destination", Restart);
        command.ExecuteNonQuery();
    }

    private static SqliteConnection OpenDatabase(string path)
    {
        var connection = new SqliteConnection(
            new SqliteConnectionStringBuilder { DataSource = path, Pooling = false }.ToString()
        );
        connection.Open();
        return connection;
    }

    private static MessageQueue GetQueue(NativeQueues broker, string path)
    {
        Assert.True(broker.Registry.TryGet(path, out var binding));
        return binding.Queue;
    }

    private static ReceivedMessage Receive(MessageQueue queue, string session, string owner)
    {
        Assert.True(queue.TryReceiveSession(session, owner, ReceiveMode.PeekLock, out var message));
        Assert.NotNull(message);
        return message;
    }
}
