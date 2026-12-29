using System.Reflection;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Clock;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class IdleDurabilityTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly QueueMetadata Orders = new(
        "Orders",
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><AutoDeleteOnIdle>PT5M</AutoDeleteOnIdle></QueueDescription>"""
    );

    private static SqliteConnection Connection(object store)
    {
        var field = store
            .GetType()
            .GetField("_connection", BindingFlags.Instance | BindingFlags.NonPublic);
        return Assert.IsType<SqliteConnection>(field!.GetValue(store));
    }

    // Use the two live connections: synchronous and total_changes() are connection-local.
    private static long Scalar(object store, string sql)
    {
        using var command = Connection(store).CreateCommand();
        command.CommandText = sql;
        return Assert.IsType<long>(command.ExecuteScalar());
    }

    [Fact]
    public async Task Restore_retires_idle_writers_only_on_commit_before_session_invalidation()
    {
        var directory = Directory.CreateTempSubdirectory();
        var path = Path.Combine(directory.FullName, "broker.db");
        try
        {
            var clock = new ManualBrokerClock(Start);
            using (var metadata = new QueueMetadataStore(path))
            using (var host = new AmqpHost(5672, metadata, timeProvider: clock))
            {
                Assert.True(metadata.TryAdd(Orders));
                Assert.True(host.Registry.TryGet("orders", out var binding));
                var old = binding.RootQueue;
                await host.SaveSnapshotAsync("base", default);

                // Run a stale activity callback between SQLite commit and queue disposal.
                const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
                var sessions = typeof(AmqpHost).GetField("_sessions", flags)!.GetValue(host)!;
                var source = Assert.IsType<CancellationTokenSource>(
                    sessions.GetType().GetField("_invalidateCts", flags)!.GetValue(sessions)
                );
                var callbackRan = false;
                using var registration = source.Token.Register(() =>
                {
                    old.Peek(1);
                    callbackRan = true;
                });
                using var command = Connection(metadata).CreateCommand();
                command.CommandText = """
                    CREATE TEMP TRIGGER fail_restore BEFORE INSERT ON queue_metadata
                    BEGIN SELECT RAISE(ABORT, 'injected restore failure'); END;
                    """;
                command.ExecuteNonQuery();
                await Assert.ThrowsAsync<SqliteException>(() =>
                    host.RestoreSnapshotAsync("base", default)
                );
                Assert.False(callbackRan);
                var now = clock.Advance(TimeSpan.FromMinutes(1));
                old.Peek(1);
                Assert.Equal(now, metadata.GetQueueLastActivity("orders"));

                command.CommandText = "DROP TRIGGER fail_restore;";
                command.ExecuteNonQuery();
                clock.Advance(TimeSpan.FromMinutes(1));
                await host.RestoreSnapshotAsync("base", default);
                Assert.True(callbackRan);
                Assert.Equal(Start, metadata.GetQueueLastActivity("orders"));
            }

            using var reopened = new QueueMetadataStore(path);
            Assert.Equal(Start, reopened.GetQueueLastActivity("orders"));
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Theory]
    [InlineData(SqliteSynchronousMode.Normal, 1)]
    [InlineData(SqliteSynchronousMode.Full, 2)]
    public void Both_connections_honor_mode_and_commit_activity_before_disposal(
        SqliteSynchronousMode mode,
        long expected
    )
    {
        var directory = Directory.CreateTempSubdirectory();
        var path = Path.Combine(directory.FullName, "broker.db");
        try
        {
            for (var pass = 0; pass < 2; pass++)
            {
                var clock = new ManualBrokerClock(Start);
                using var metadata = new QueueMetadataStore(path, sqliteSynchronous: mode);
                using var queues = new NativeQueues(metadata, clock);
                Assert.Equal(expected, Scalar(metadata, "PRAGMA synchronous;"));
                Assert.Equal(expected, Scalar(queues.Storage!, "PRAGMA synchronous;"));
                if (pass == 1)
                {
                    Assert.True(metadata.TryUpdate(Orders));
                    Assert.Equal(Start.AddMinutes(4), metadata.GetQueueLastActivity("orders"));
                    continue;
                }

                Assert.True(metadata.TryAdd(Orders));
                Assert.True(queues.Registry.TryGet("orders", out var binding));
                clock.Advance(TimeSpan.FromMinutes(3));
                binding.Queue.Enqueue(new Message());
                Assert.Equal(clock.GetUtcNow(), metadata.GetQueueLastActivity("orders"));
                clock.Advance(TimeSpan.FromMinutes(1));
                Assert.Single(binding.Queue.Peek(1));
                Assert.Equal(clock.GetUtcNow(), metadata.GetQueueLastActivity("orders"));
                var changes = Scalar(queues.Storage!, "SELECT total_changes();");
                Assert.Single(binding.Queue.Peek(1));
                Assert.Equal(changes, Scalar(queues.Storage!, "SELECT total_changes();"));
            }
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Fact]
    public void Rejected_reload_restores_the_previous_activity_writer()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var clock = new ManualBrokerClock(Start);
            using var metadata = new QueueMetadataStore(
                Path.Combine(directory.FullName, "broker.db")
            )
            {
                Clock = clock,
            };
            metadata.SeedQueues(
                ConfigJsonParser.Parse(
                    """
                    {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                      {"Name":"orders","Properties":{"AutoDeleteOnIdle":"PT5M"}},{"Name":"old"}
                    ]}]}}
                    """
                ),
                Assert.Fail
            );
            using var queues = new NativeQueues(metadata, clock);
            Assert.True(queues.Registry.TryGet("orders", out var binding));
            int checks = 0;
            metadata.ReadRuntimeState = _ =>
                ++checks == 2
                    ? throw new InvalidOperationException("reject the staged idle policy")
                    : default;

            clock.Advance(TimeSpan.FromMinutes(2));
            var noIdle = ConfigJsonParser.Parse(
                """{"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{"Name":"orders"}]}]}}"""
            );
            Assert.Throws<InvalidOperationException>(() => metadata.ApplyConfiguration(noIdle));
            Assert.Equal(Start, metadata.GetQueueLastActivity("orders"));
            var now = clock.Advance(TimeSpan.FromMinutes(2));
            binding.RootQueue.Enqueue(new Message());
            Assert.Equal(now, metadata.GetQueueLastActivity("orders"));
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Committed_reload_advances_activity_without_rewinding_it_on_restart(bool restart)
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            var clock = new ManualBrokerClock(Start);
            var initial = ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"orders","Properties":{"AutoDeleteOnIdle":"PT5M"}}
                ]}]}}
                """
            );
            var update = ConfigJsonParser.Parse(
                """
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"orders","Properties":{"AutoDeleteOnIdle":"PT5M","MaxDeliveryCount":4}}
                ]}]}}
                """
            );
            var expected = Start.AddMinutes(4);
            if (restart)
            {
                using var first = new QueueMetadataStore(path) { Clock = clock };
                first.SeedQueues(initial, Assert.Fail);
                using var original = new NativeQueues(first, clock);
                Assert.True(original.Registry.TryGet("orders", out var orders));
                clock.Advance(TimeSpan.FromMinutes(4));
                orders.RootQueue.Enqueue(new Message());
                clock = new ManualBrokerClock(Start);
            }

            using var metadata = new QueueMetadataStore(path) { Clock = clock };
            metadata.SeedQueues(initial, Assert.Fail);
            using var queues = new NativeQueues(metadata, clock);
            if (!restart)
            {
                clock.Advance(TimeSpan.FromMinutes(4));
            }
            Assert.True(metadata.ApplyConfiguration(update).Applied);
            Assert.Equal(expected, metadata.GetQueueLastActivity("orders"));
            clock.Advance(Start.AddMinutes(6) - clock.GetUtcNow());
            queues.RunAutoDeleteSweep();
            Assert.True(queues.Registry.TryGet("orders", out _));
            clock.Advance(TimeSpan.FromMinutes(3));
            queues.RunAutoDeleteSweep();
            Assert.False(queues.Registry.TryGet("orders", out _));
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Fact]
    public void Failed_message_insert_rolls_back_activity_and_allows_same_tick_retry()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            var clock = new ManualBrokerClock(Start);
            using var metadata = new QueueMetadataStore(path);
            using var queues = new NativeQueues(metadata, clock);
            Assert.True(metadata.TryAdd(Orders));
            Assert.True(queues.Registry.TryGet("orders", out var binding));
            using var observer = new SqliteConnection(
                new SqliteConnectionStringBuilder { DataSource = path, Pooling = false }.ToString()
            );
            observer.Open();
            using var command = observer.CreateCommand();
            command.CommandText = """
                CREATE TRIGGER reject_insert BEFORE INSERT ON queue_messages BEGIN
                    SELECT RAISE(ABORT, 'test insert failure');
                END;
                """;
            command.ExecuteNonQuery();
            var now = clock.Advance(TimeSpan.FromMinutes(4));
            Assert.Throws<SqliteException>(() => binding.Queue.Enqueue(new Message()));
            Assert.Equal(Start, metadata.GetQueueLastActivity("Orders"));
            command.CommandText = "DROP TRIGGER reject_insert;";
            command.ExecuteNonQuery();
            binding.Queue.Enqueue(new Message());
            Assert.Equal(now, metadata.GetQueueLastActivity("Orders"));
            Assert.Single(binding.Queue.Peek(2));
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Fact]
    public void Disabled_idle_does_not_write_on_peek_or_advance_metadata_on_send()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var clock = new ManualBrokerClock(Start);
            using var metadata = new QueueMetadataStore(
                Path.Combine(directory.FullName, "broker.db")
            );
            using var queues = new NativeQueues(metadata, clock);
            Assert.True(metadata.TryAdd(new QueueMetadata("orders", "<QueueDescription/>")));
            Assert.True(queues.Registry.TryGet("orders", out var binding));
            clock.Advance(TimeSpan.FromHours(1));
            binding.Queue.Enqueue(new Message());
            var changes = Scalar(queues.Storage!, "SELECT total_changes();");
            clock.Advance(TimeSpan.FromHours(1));
            Assert.Single(binding.Queue.Peek(1));
            Assert.Equal(changes, Scalar(queues.Storage!, "SELECT total_changes();"));
            Assert.Equal(Start, metadata.GetQueueLastActivity("orders"));
            queues.RunAutoDeleteSweep();
            Assert.True(queues.Registry.TryGet("orders", out _));
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void Subscription_peek_commits_each_enabled_policy(bool parent, bool child)
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var clock = new ManualBrokerClock(Start);
            using var metadata = new QueueMetadataStore(
                Path.Combine(directory.FullName, "broker.db")
            );
            using var queues = new NativeQueues(metadata, clock);
            var window = TimeSpan.FromMinutes(5);
            var topic = new TopicConfiguration(
                "Orders",
                new TopicProperties(null, null, null, AutoDeleteOnIdle: parent ? window : null),
                []
            );
            Assert.Equal(
                TopicMutationResult.Success,
                metadata.TryAddTopic(
                    TopicMetadataOptionsMapper.FromConfiguration(topic) with
                    {
                        IsConfigurationOwned = false,
                    }
                )
            );
            Assert.Equal(
                TopicMutationResult.Success,
                metadata.TryAddSubscription(
                    "Orders",
                    new SubscriptionConfiguration(
                        "West",
                        new SubscriptionProperties(
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            AutoDeleteOnIdle: child ? window : null
                        ),
                        []
                    )
                )
            );
            Assert.True(queues.Routing.TryGetTopic("Orders", out var runtime));
            var now = clock.Advance(TimeSpan.FromMinutes(4));
            Assert.Empty(runtime.Subscriptions["West"].Peek(1));
            Assert.Equal(parent ? now : Start, metadata.GetTopicLastActivity("Orders"));
            Assert.Equal(
                child ? now : Start,
                metadata.GetSubscriptionLastActivity("Orders", "West")
            );
        }
        finally
        {
            directory.Delete(true);
        }
    }

    [Fact]
    public void Invalid_mode_is_rejected_and_memory_broker_needs_no_message_database()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new QueueMetadataStore(sqliteSynchronous: (SqliteSynchronousMode)99)
        );
        using var metadata = new QueueMetadataStore(
            ":memory:",
            sqliteSynchronous: SqliteSynchronousMode.Full
        );
        using var queues = new NativeQueues(metadata, TimeProvider.System);
        Assert.Null(queues.Storage);
        Assert.True(metadata.TryAdd(Orders));
    }
}
