using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class RoutingSchedulingTests
{
    [Fact]
    public void Durable_scheduled_topic_publish_activates_after_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-native-routing-schedule-");
        try
        {
            string databasePath = Path.Combine(directory.FullName, "broker.db");
            const string config = """
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
                  "Subscriptions":[{"Name":"first"},{"Name":"second"}]}]}]}}
                """;
            DateTimeOffset due = RoutingFixture.Origin.AddMinutes(10);
            {
                var clock = new ManualTimeProvider(RoutingFixture.Origin);
                using var fixture = new RoutingFixture(config, databasePath, clock);
                fixture.Routing.Publish(
                    "events",
                    RoutingMessages.Encode(messageId: "scheduled-1", scheduledEnqueueTime: due, body: "later"u8.ToArray()));
                Assert.Equal(1, fixture.Routing.GetTopic("events").Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);
                Assert.Equal(0, fixture.Routing.GetTopic("events").Subscriptions["first"].Count);
                Assert.Equal(due, fixture.Routing.GetNextScheduledDue());
            }

            {
                var clock = new ManualTimeProvider(RoutingFixture.Origin.AddMinutes(5));
                using var fixture = new RoutingFixture(config, databasePath, clock);
                var topic = fixture.Routing.GetTopic("events");
                Assert.Equal(1, topic.Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);
                fixture.Routing.PublishDue();
                Assert.Equal(0, topic.Subscriptions["first"].Count);
                clock.Advance(TimeSpan.FromMinutes(5));
                fixture.Routing.PublishDue();
                foreach (string subscription in new[] { "first", "second" })
                {
                    ReceivedMessage message = Assert.Single(RoutingMessages.Receive(topic.Subscriptions[subscription], 1));
                    Assert.Equal("scheduled-1", message.MessageId);
                    Assert.Equal("later"u8.ToArray(), AmqpMessageCodec.DecodeEnvelope(message.Payload).Body.DataBytes.ToArray());
                }

                Assert.Equal(0, topic.Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);
                Assert.Null(fixture.Routing.GetNextScheduledDue());
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public void Failed_scheduled_activation_keeps_rows_for_retry_without_partial_fan_out()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-native-routing-retry-");
        try
        {
            string databasePath = Path.Combine(directory.FullName, "broker.db");
            const string config = """
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
                  "Subscriptions":[{"Name":"first"},{"Name":"second"}]}]}]}}
                """;
            var clock = new ManualTimeProvider(RoutingFixture.Origin);
            using var fixture = new RoutingFixture(config, databasePath, clock);
            DateTimeOffset due = RoutingFixture.Origin.AddMinutes(1);
            fixture.Routing.Publish(
                "events",
                RoutingMessages.Encode(messageId: "retry-1", scheduledEnqueueTime: due, body: "retry"u8.ToArray()));
            using var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Pooling = false
            }.ToString());
            database.Open();
            using (SqliteCommand trigger = database.CreateCommand())
            {
                trigger.CommandText = """
                    CREATE TRIGGER fail_second BEFORE INSERT ON queue_messages
                    WHEN NEW.queue_name = 'EVENTS/SUBSCRIPTIONS/SECOND'
                    BEGIN SELECT RAISE(ABORT, 'simulated fan-out failure'); END;
                    """;
                trigger.ExecuteNonQuery();
            }

            clock.Advance(TimeSpan.FromMinutes(1));
            Assert.Throws<SqliteException>(() => fixture.Routing.PublishDue());
            Assert.Equal(1, CountQueueRows(database, "EVENTS/$SCHEDULED"));
            Assert.Equal(0, CountQueueRows(database, "EVENTS/SUBSCRIPTIONS/FIRST"));
            Assert.Equal(0, CountQueueRows(database, "EVENTS/SUBSCRIPTIONS/SECOND"));

            using (SqliteCommand drop = database.CreateCommand())
            {
                drop.CommandText = "DROP TRIGGER fail_second;";
                drop.ExecuteNonQuery();
            }

            fixture.Routing.PublishDue();
            foreach (string subscription in new[] { "first", "second" })
            {
                MessageQueue queue = fixture.Routing.GetTopic("events").Subscriptions[subscription];
                ReceivedMessage message = Assert.Single(RoutingMessages.Receive(queue, 1));
                Assert.Equal("retry-1", message.MessageId);
            }

            Assert.Equal(0, CountQueueRows(database, "EVENTS/$SCHEDULED"));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public void Mixed_topic_forwarding_failure_rolls_back_routes_and_duplicate_history()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-native-routing-rollback-");
        try
        {
            string databasePath = Path.Combine(directory.FullName, "broker.db");
            const string config = """
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                  {"Name":"events","Properties":{
                    "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                   "Subscriptions":[
                     {"Name":"plain"},
                     {"Name":"relay","Properties":{"ForwardTo":"mirror"}}
                   ]},
                  {"Name":"mirror","Subscriptions":[{"Name":"final"}]}
                ]}]}}
                """;
            using var fixture = new RoutingFixture(config, databasePath);
            using var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Pooling = false
            }.ToString());
            database.Open();
            using (SqliteCommand trigger = database.CreateCommand())
            {
                trigger.CommandText = """
                    CREATE TRIGGER reject_final BEFORE INSERT ON queue_messages
                    WHEN NEW.queue_name = 'MIRROR/SUBSCRIPTIONS/FINAL'
                    BEGIN SELECT RAISE(ABORT, 'failed'); END;
                    """;
                trigger.ExecuteNonQuery();
            }

            byte[] wire = RoutingMessages.Encode(messageId: "atomic", body: "rollback"u8.ToArray());
            Assert.Throws<SqliteException>(() => fixture.Routing.Publish("events", wire));
            Assert.Equal(0, CountTable(database, "queue_messages"));
            Assert.Equal(0, CountTable(database, "duplicate_history"));

            using (SqliteCommand drop = database.CreateCommand())
            {
                drop.CommandText = "DROP TRIGGER reject_final;";
                drop.ExecuteNonQuery();
            }

            fixture.Routing.Publish("events", wire);
            fixture.Routing.Publish("events", wire);
            ReceivedMessage plain = Assert.Single(RoutingMessages.Receive(
                fixture.Routing.GetTopic("events").Subscriptions["plain"], 1));
            ReceivedMessage final = Assert.Single(RoutingMessages.Receive(
                fixture.Routing.GetTopic("mirror").Subscriptions["final"], 1));
            Assert.Equal("atomic", plain.MessageId);
            Assert.Equal("atomic", final.MessageId);
            Assert.Equal(0, fixture.Routing.GetTopic("events").Subscriptions["plain"].Count);
            Assert.Equal(0, fixture.Routing.GetTopic("mirror").Subscriptions["final"].Count);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public void Start_arms_timer_and_publish_due_activates_scheduled_message()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Subscriptions":[{"Name":"all"}]}]}]}}
            """);
        fixture.Routing.Start();
        Assert.True(fixture.Routing.IsStarted);
        DateTimeOffset due = fixture.Clock.GetUtcNow().AddSeconds(30);
        fixture.Routing.Publish(
            "events",
            RoutingMessages.Encode(messageId: "timer", scheduledEnqueueTime: due, body: "timer"u8.ToArray()));
        Assert.Equal(due, fixture.Routing.GetNextScheduledDue());
        fixture.Clock.Advance(TimeSpan.FromSeconds(30));
        fixture.Routing.AdvanceTime();
        ReceivedMessage message = Assert.Single(RoutingMessages.Receive(
            fixture.Routing.GetTopic("events").Subscriptions["all"], 1));
        Assert.Equal("timer", message.MessageId);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-120)]
    public void Past_or_default_scheduled_topic_publish_routes_immediately(int offsetMinutes)
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Subscriptions":[{"Name":"all"}]}]}]}}
            """);
        DateTimeOffset scheduled = offsetMinutes == 0
            ? DateTimeOffset.MinValue
            : RoutingFixture.Origin.AddMinutes(offsetMinutes);
        fixture.Routing.Publish(
            "events",
            RoutingMessages.Encode(
                messageId: "immediate",
                scheduledEnqueueTime: scheduled,
                body: "now"u8.ToArray()));

        var topic = fixture.Routing.GetTopic("events");
        Assert.Equal(0, topic.Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);
        Assert.Null(fixture.Routing.GetNextScheduledDue());
        ReceivedMessage received = Assert.Single(RoutingMessages.Receive(topic.Subscriptions["all"], 1));
        Assert.Equal("immediate", received.MessageId);
        Assert.Equal("now"u8.ToArray(), AmqpMessageCodec.DecodeEnvelope(received.Payload).Body.DataBytes.ToArray());
    }

    [Fact]
    public void Future_scheduled_topic_publish_is_preserved_until_due()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Subscriptions":[{"Name":"all"}]}]}]}}
            """);
        DateTimeOffset due = RoutingFixture.Origin.AddMinutes(10);
        fixture.Routing.Publish(
            "events",
            RoutingMessages.Encode(messageId: "later", scheduledEnqueueTime: due, body: "later"u8.ToArray()));

        var topic = fixture.Routing.GetTopic("events");
        Assert.Equal(1, topic.Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);
        Assert.Equal(due, fixture.Routing.GetNextScheduledDue());
        Assert.Equal(0, topic.Subscriptions["all"].Count);

        fixture.Clock.Advance(TimeSpan.FromMinutes(5));
        fixture.Routing.PublishDue();
        Assert.Equal(0, topic.Subscriptions["all"].Count);

        fixture.Clock.Advance(TimeSpan.FromMinutes(5));
        fixture.Routing.PublishDue();
        ReceivedMessage received = Assert.Single(RoutingMessages.Receive(topic.Subscriptions["all"], 1));
        Assert.Equal("later", received.MessageId);
    }

    [Fact]
    public void Past_scheduled_topic_enqueue_clamps_enqueue_time_and_publishes_immediately()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Subscriptions":[{"Name":"all"}]}]}]}}
            """);
        var topic = fixture.Routing.GetTopic("events");
        byte[] wire = RoutingMessages.Encode(
            messageId: "managed",
            scheduledEnqueueTime: RoutingFixture.Origin.AddHours(-2),
            body: "body"u8.ToArray());

        long sequence = topic.Scheduled.Schedule(
            new Broker.Message { Payload = wire },
            RoutingFixture.Origin.AddHours(-2));
        Assert.True(sequence > 0);

        MessageSnapshot pending = Assert.Single(topic.Scheduled.Inspect(MessageState.Scheduled).Messages);
        Assert.Equal(RoutingFixture.Origin, pending.EnqueuedTime);
        Assert.Equal(RoutingFixture.Origin.AddHours(-2), pending.ScheduledFor);
        Assert.Null(pending.ExpiresAt);

        fixture.Routing.PublishDue();
        Assert.Equal(0, topic.Scheduled.Inspect(MessageState.Scheduled).Counts.Scheduled);
        ReceivedMessage received = Assert.Single(RoutingMessages.Receive(topic.Subscriptions["all"], 1));
        Assert.Equal("managed", received.MessageId);
    }

    [Fact]
    public async Task Scheduled_delivery_skips_unrelated_busy_topic_without_stalling_due_topic()
    {
        const string config = """
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
              {"Name":"busy","Subscriptions":[{"Name":"all"}]},
              {"Name":"scheduled","Subscriptions":[{"Name":"all"}]}
            ]}]}}
            """;
        using var store = new ServiceBusLite.Administration.QueueMetadataStore();
        store.SeedQueues(ServiceBusLite.Broker.Configuration.ConfigJsonParser.Parse(config), Assert.Fail);
        var registry = new ServiceBusLite.Native.Transport.NativeEntityRegistry();
        using var routing = new ServiceBusLite.Native.Routing.NativeRouting(
            store, registry, sharedStorage: null, timeProvider: TimeProvider.System);
        routing.Start();

        var busyTopic = routing.GetTopic("busy");
        var scheduledTopic = routing.GetTopic("scheduled");

        // Hold the unrelated busy topic's publisher lock while the scheduled topic's message becomes due.
        using var holdStarted = new ManualResetEventSlim(false);
        using var releaseBusy = new ManualResetEventSlim(false);
        var holder = Task.Run(() =>
        {
            lock (busyTopic.Publisher.SyncRoot)
            {
                holdStarted.Set();
                releaseBusy.Wait(TimeSpan.FromSeconds(20));
            }
        });
        Assert.True(holdStarted.Wait(TimeSpan.FromSeconds(10)));
        try
        {
            DateTimeOffset due = DateTimeOffset.UtcNow.AddMilliseconds(25);
            routing.Publish(
                "scheduled",
                RoutingMessages.Encode(messageId: "on-time", scheduledEnqueueTime: due, body: "due"u8.ToArray()));

            MessageQueue sub = scheduledTopic.Subscriptions["all"];
            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(15);
            while (sub.Count == 0 && DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(5);
            }

            ReceivedMessage received = Assert.Single(RoutingMessages.Receive(sub, 1));
            Assert.Equal("on-time", received.MessageId);
        }
        finally
        {
            releaseBusy.Set();
            await holder;
        }
    }

    private static long CountQueueRows(SqliteConnection connection, string queueName)
    {
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM queue_messages WHERE queue_name = $queue;";
        command.Parameters.AddWithValue("$queue", queueName);
        return Convert.ToInt64(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static long CountTable(SqliteConnection connection, string table)
    {
        using SqliteCommand command = connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM {table};";
        return Convert.ToInt64(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
    }
}
