using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class DuplicateDetectionTests
{
    [Fact]
    public async Task Queue_drops_duplicate_ids_in_single_and_batch_sends_and_accepts_distinct_ids()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"orders","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
            ]}]}}
            """), Assert.Fail);
        var port = FreePort();
        using var host = new AmqpHost(port, store);
        host.Start();

        await using var client = Client(port);
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "dup" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("second") { MessageId = "dup" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("third") { MessageId = "other" }, ct);
        await sender.SendMessagesAsync(
        [
            new ServiceBusMessage("batch-first") { MessageId = "batch" },
            new ServiceBusMessage("batch-second") { MessageId = "batch" }
        ], ct);

        await using var receiver = client.CreateReceiver("orders");
        var received = new List<ServiceBusReceivedMessage>();
        while (await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct) is { } message)
        {
            received.Add(message);
            await receiver.CompleteMessageAsync(message, ct);
        }

        Assert.Equal(["dup", "other", "batch"], received.Select(message => message.MessageId));
        Assert.Equal(["first", "third", "batch-first"], received.Select(message => message.Body.ToString()));
    }

    [Fact]
    public async Task Durable_queue_keeps_duplicate_history_across_restart()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var directory = Directory.CreateTempSubdirectory("sbl-dedup-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            const string config = """
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"orders","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
                ]}]}}
                """;
            {
                using var store = new QueueMetadataStore(path);
                store.SeedQueues(ConfigJsonParser.Parse(config), Assert.Fail);
                var port = FreePort();
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = Client(port);
                await using var sender = client.CreateSender("orders");
                await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "persisted" }, ct);
            }
            {
                using var store = new QueueMetadataStore(path);
                store.SeedQueues(ConfigJsonParser.Parse(config), Assert.Fail);
                var port = FreePort();
                using var host = new AmqpHost(port, store);
                host.Start();
                var reader = host.CreateManagementReader();
                var queue = (await reader.ListEntitiesAsync(new(EntityKind.Queue, Search: "orders", ExactName: true), ct))
                    .Items.Single().Id;
                await using var client = Client(port);
                await using var sender = client.CreateSender("orders");
                await sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "persisted" }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("second") { MessageId = "fresh" }, ct);

                await using (var receiver = client.CreateReceiver("orders"))
                {
                    var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                    var second = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                    Assert.NotNull(first);
                    Assert.NotNull(second);
                    Assert.Equal(["persisted", "fresh"], new[] { first.MessageId, second.MessageId });
                    Assert.Equal(["first", "second"], new[] { first.Body.ToString(), second.Body.ToString() });
                    await receiver.CompleteMessageAsync(first, ct);
                    await receiver.CompleteMessageAsync(second, ct);
                }
                Assert.Empty((await reader.ListMessagesAsync(new(queue), ct)).Items);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Topic_drops_duplicates_before_fan_out_and_persists_history()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var directory = Directory.CreateTempSubdirectory("sbl-dedup-topic-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            const string config = """
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                  {"Name":"events","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                   "Subscriptions":[{"Name":"first"},{"Name":"second"}]}
                ]}]}}
                """;
            {
                using var store = new QueueMetadataStore(path);
                store.SeedQueues(ConfigJsonParser.Parse(config), Assert.Fail);
                var port = FreePort();
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = Client(port);
                await using var sender = client.CreateSender("events");
                await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "topic-dup" }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "topic-dup" }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("other") { MessageId = "topic-other" }, ct);

                foreach (var subscription in new[] { "first", "second" })
                {
                    await using var receiver = client.CreateReceiver("events", subscription);
                    var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                    Assert.Equal("topic-dup", first?.MessageId);
                    await receiver.CompleteMessageAsync(first!, ct);
                    var other = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                    Assert.Equal("topic-other", other?.MessageId);
                    await receiver.CompleteMessageAsync(other!, ct);
                    Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct));
                }
            }
            {
                using var store = new QueueMetadataStore(path);
                store.SeedQueues(ConfigJsonParser.Parse(config), Assert.Fail);
                var port = FreePort();
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = Client(port);
                await using var sender = client.CreateSender("events");
                await sender.SendMessageAsync(new ServiceBusMessage("still duplicate") { MessageId = "topic-dup" }, ct);
                await sender.SendMessageAsync(new ServiceBusMessage("new") { MessageId = "topic-new" }, ct);

                foreach (var subscription in new[] { "first", "second" })
                {
                    await using var receiver = client.CreateReceiver("events", subscription);
                    var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                    Assert.Equal("topic-new", message?.MessageId);
                    Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct));
                }
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Scheduled_topic_duplicates_are_dropped_for_management_and_sender_paths()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
              {"Name":"events","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
               "Subscriptions":[{"Name":"all"}]}
            ]}]}}
            """), Assert.Fail);
        var port = FreePort();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var client = Client(port);
        await using var sender = client.CreateSender("events");
        var due = DateTimeOffset.UtcNow.AddSeconds(2);
        await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled") { MessageId = "scheduled-id" }, due, ct);
        await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled-dup") { MessageId = "scheduled-id" }, due, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("due") { MessageId = "due-id", ScheduledEnqueueTime = due }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("due-dup") { MessageId = "due-id", ScheduledEnqueueTime = due }, ct);

        await using var receiver = client.CreateReceiver("events", "all");
        var received = new List<ServiceBusReceivedMessage>();
        while (received.Count < 2 && await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct) is { } message)
        {
            received.Add(message);
            await receiver.CompleteMessageAsync(message, ct);
        }
        Assert.Equal(["due-id", "scheduled-id"], received.Select(message => message.MessageId).Order());
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Mixed_scheduled_and_immediate_topic_batch_evaluates_each_publication(bool durable)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var directory = Directory.CreateTempSubdirectory("sbl-dedup-mixed-");
        try
        {
            var path = durable ? Path.Combine(directory.FullName, "broker.db") : null;
            using var store = new QueueMetadataStore(path);
            store.SeedQueues(ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                  {"Name":"events","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                   "Subscriptions":[{"Name":"all"}]}
                ]}]}}
                """), Assert.Fail);
            var port = FreePort();
            using var host = new AmqpHost(port, store);
            host.Start();
            await using var client = Client(port);
            await using var sender = client.CreateSender("events");
            var due = DateTimeOffset.UtcNow.AddSeconds(2);
            await sender.SendMessagesAsync(
            [
                new ServiceBusMessage("immediate") { MessageId = "shared" },
                new ServiceBusMessage("scheduled-shared") { MessageId = "shared", ScheduledEnqueueTime = due },
                new ServiceBusMessage("scheduled") { MessageId = "scheduled-only", ScheduledEnqueueTime = due }
            ], ct);
            await sender.SendMessageAsync(new ServiceBusMessage("duplicate-scheduled")
            {
                MessageId = "scheduled-only",
                ScheduledEnqueueTime = due
            }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("duplicate-immediate") { MessageId = "shared" }, ct);

            await using var receiver = client.CreateReceiver("events", "all");
            var received = new List<ServiceBusReceivedMessage>();
            while (received.Count < 2 && await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct) is { } message)
            {
                received.Add(message);
                await receiver.CompleteMessageAsync(message, ct);
            }
            Assert.Equal(["immediate", "scheduled"], received.Select(message => message.Body.ToString()).Order());
            Assert.Equal(["scheduled-only", "shared"], received.Select(message => message.MessageId).Order());
            Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct));
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Deleting_queue_and_topic_clears_duplicate_history(bool durable)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var directory = Directory.CreateTempSubdirectory("sbl-dedup-delete-");
        try
        {
            var path = durable ? Path.Combine(directory.FullName, "broker.db") : null;
            using var store = new QueueMetadataStore(path);
            store.SeedQueues(ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"orders","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
                ]}]}}
                """), Assert.Fail);
            var queueMetadata = store.Get("orders")!;
            var port = FreePort();
            using var host = new AmqpHost(port, store);
            host.Start();
            var reader = host.CreateManagementReader();
            var sender = (IMessageSender)reader;
            var queue = (await reader.ListEntitiesAsync(new(EntityKind.Queue, Search: "orders", ExactName: true), ct))
                .Items.Single().Id;
            await sender.SendAsync(new SendRequest(queue, "first"u8.ToArray(), MessageId: "reuse"), ct);
            Assert.True(store.TryRemove("orders"));
            Assert.True(store.TryAdd(queueMetadata));
            queue = (await reader.ListEntitiesAsync(new(EntityKind.Queue, Search: "orders", ExactName: true), ct))
                .Items.Single().Id;
            await sender.SendAsync(new SendRequest(queue, "second"u8.ToArray(), MessageId: "reuse"), ct);
            Assert.Single((await reader.ListMessagesAsync(new(queue), ct)).Items);

            var configuration = ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                  {"Name":"events","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                   "Subscriptions":[{"Name":"all"}]}
                ]}]}}
                """).Topics.Single();
            const string topicDescription = """
                <TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                  <RequiresDuplicateDetection>true</RequiresDuplicateDetection>
                  <DuplicateDetectionHistoryTimeWindow>PT5M</DuplicateDetectionHistoryTimeWindow>
                </TopicDescription>
                """;
            var topicMetadata = TopicMetadataOptionsMapper.FromDescription("events",
                System.Xml.Linq.XElement.Parse(topicDescription)) with { Configuration = configuration };
            Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(topicMetadata));
            var topic = (await reader.ListEntitiesAsync(new(EntityKind.Topic, Search: "events", ExactName: true), ct))
                .Items.Single().Id;
            var subscription = (await reader.ListEntitiesAsync(new(EntityKind.Subscription, Parent: topic), ct))
                .Items.Single().Id;
            await sender.SendAsync(new SendRequest(topic, "first"u8.ToArray(), MessageId: "reuse"), ct);
            Assert.Single((await reader.ListMessagesAsync(new(subscription), ct)).Items);

            Assert.Equal(TopicMutationResult.Success, store.TryRemoveTopic("events"));
            Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(topicMetadata));
            topic = (await reader.ListEntitiesAsync(new(EntityKind.Topic, Search: "events", ExactName: true), ct))
                .Items.Single().Id;
            subscription = (await reader.ListEntitiesAsync(new(EntityKind.Subscription, Parent: topic), ct))
                .Items.Single().Id;
            await sender.SendAsync(new SendRequest(topic, "second"u8.ToArray(), MessageId: "reuse"), ct);
            Assert.Single((await reader.ListMessagesAsync(new(subscription), ct)).Items);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Failed_batch_fan_out_rolls_back_messages_and_duplicate_history()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var directory = Directory.CreateTempSubdirectory("sbl-dedup-atomic-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            using var store = new QueueMetadataStore(path);
            store.SeedQueues(ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[
                  {"Name":"events","Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                   "Subscriptions":[{"Name":"first"},{"Name":"second"}]}
                ]}]}}
                """), Assert.Fail);
            using var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Pooling = false
            }.ToString());
            database.Open();
            using var sql = database.CreateCommand();
            sql.CommandText = """
                CREATE TRIGGER reject_second BEFORE INSERT ON queue_messages
                WHEN NEW.queue_name = 'EVENTS/SUBSCRIPTIONS/SECOND'
                BEGIN SELECT RAISE(ABORT, 'failed'); END;
                """;
            sql.ExecuteNonQuery();

            var port = FreePort();
            using var host = new AmqpHost(port, store);
            host.Start();
            var reader = host.CreateManagementReader();
            var sender = (IMessageSender)reader;
            var topic = (await reader.ListEntitiesAsync(new(EntityKind.Topic, Search: "events", ExactName: true), ct)).Items.Single().Id;
            var request = new SendRequest(topic, "body"u8.ToArray(), MessageId: "atomic");
            var error = await Assert.ThrowsAsync<ManagementException>(() => sender.SendAsync(request, ct));
            Assert.Equal(ManagementError.Unavailable, error.Error);
            sql.CommandText = "SELECT COUNT(*) FROM queue_messages;";
            Assert.Equal(0L, sql.ExecuteScalar());
            sql.CommandText = "SELECT COUNT(*) FROM duplicate_history;";
            Assert.Equal(0L, sql.ExecuteScalar());
            sql.CommandText = "DROP TRIGGER reject_second;";
            sql.ExecuteNonQuery();

            await sender.SendAsync(request, ct);
            await sender.SendAsync(request, ct);
            foreach (var subscription in new[] { "first", "second" })
            {
                var entity = (await reader.ListEntitiesAsync(new(EntityKind.Subscription, Parent: topic), ct))
                    .Items.Single(item => item.Id.Name == subscription).Id;
                Assert.Single((await reader.ListMessagesAsync(new(entity), ct)).Items);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static ServiceBusClient Client(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(15) } });

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
