using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class ForwardingDuplicateDetectionTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Forwarding_checks_duplicate_detection_on_source_intermediate_and_destination_entities()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"source-dup","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M",
                "ForwardTo":"target"}},
              {"Name":"target"},
              {"Name":"source","Properties":{"ForwardTo":"target-dup"}},
              {"Name":"target-dup","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}},
              {"Name":"front","Properties":{"ForwardTo":"gate"}},
              {"Name":"gate","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M",
                "ForwardTo":"back"}},
              {"Name":"back"}
            ]}]}}
            """), Assert.Fail);
        using var host = new AmqpHost(port, store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);

        await using (var sender = client.CreateSender("source-dup"))
        await using (var target = client.CreateReceiver("target"))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "dup" }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "dup" }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("other") { MessageId = "other" }, ct);
            var received = await ReceiveInOrderAsync(target, 2, ct);
            Assert.Equal(["first", "other"], received.Select(message => message.Body.ToString()));
            Assert.Null(await target.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            foreach (var message in received)
            {
                await target.CompleteMessageAsync(message, ct);
            }
        }

        await using (var direct = client.CreateSender("target-dup"))
        await using (var source = client.CreateSender("source"))
        await using (var target = client.CreateReceiver("target-dup"))
        {
            await direct.SendMessageAsync(new ServiceBusMessage("direct") { MessageId = "shared" }, ct);
            await source.SendMessageAsync(new ServiceBusMessage("forwarded-duplicate") { MessageId = "shared" }, ct);
            await source.SendMessageAsync(new ServiceBusMessage("fresh") { MessageId = "fresh" }, ct);
            var received = await ReceiveInOrderAsync(target, 2, ct);
            Assert.Equal(["direct", "fresh"], received.Select(message => message.Body.ToString()));
            Assert.Null(await target.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            foreach (var message in received)
            {
                await target.CompleteMessageAsync(message, ct);
            }
        }

        await using (var sender = client.CreateSender("front"))
        await using (var target = client.CreateReceiver("back"))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("chain-first") { MessageId = "gate-id" }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("chain-duplicate") { MessageId = "gate-id" }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("chain-fresh") { MessageId = "gate-fresh" }, ct);
            var received = await ReceiveInOrderAsync(target, 2, ct);
            Assert.Equal(["chain-first", "chain-fresh"], received.Select(message => message.Body.ToString()));
            Assert.Null(await target.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            foreach (var message in received)
            {
                await target.CompleteMessageAsync(message, ct);
            }
        }
    }

    [Fact]
    public async Task Mixed_topic_routes_apply_source_and_destination_duplicate_checks_independently()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[
                {"Name":"sink","Properties":{
                  "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}},
                {"Name":"queue-to-topic","Properties":{"ForwardTo":"mirror"}}
              ],
              "Topics":[
                {"Name":"events","Properties":{
                  "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                 "Subscriptions":[
                   {"Name":"plain"},
                   {"Name":"to-queue","Properties":{"ForwardTo":"sink"}},
                   {"Name":"to-topic","Properties":{"ForwardTo":"mirror"}}
                 ]},
                {"Name":"mirror","Properties":{
                  "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                 "Subscriptions":[{"Name":"final"}]}
              ]}]}}
            """), Assert.Fail);
        using var host = new AmqpHost(port, store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);

        await using var events = client.CreateSender("events");
        await using var mirror = client.CreateSender("mirror");
        await using var queueToTopic = client.CreateSender("queue-to-topic");
        await using var plain = client.CreateReceiver("events", "plain");
        await using var sink = client.CreateReceiver("sink");
        await using var final = client.CreateReceiver("mirror", "final");
        await using var toQueue = client.CreateReceiver("events", "to-queue");
        await using var toTopic = client.CreateReceiver("events", "to-topic");

        await events.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "topic-id" }, ct);
        await events.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "topic-id" }, ct);
        await CompleteNextAsync(plain, "first", ct);
        await CompleteNextAsync(sink, "first", ct);
        await CompleteNextAsync(final, "first", ct);
        Assert.Null(await plain.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        Assert.Null(await sink.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        Assert.Null(await final.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        await using (var directSink = client.CreateSender("sink"))
        {
            await directSink.SendMessageAsync(new ServiceBusMessage("direct-sink") { MessageId = "sink-id" }, ct);
        }

        await CompleteNextAsync(sink, "direct-sink", ct);
        await events.SendMessageAsync(new ServiceBusMessage("topic-to-sink") { MessageId = "sink-id" }, ct);
        await CompleteNextAsync(plain, "topic-to-sink", ct);
        await CompleteNextAsync(final, "topic-to-sink", ct);
        Assert.Null(await sink.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        await mirror.SendMessageAsync(new ServiceBusMessage("direct-mirror") { MessageId = "mirror-id" }, ct);
        await CompleteNextAsync(final, "direct-mirror", ct);
        await events.SendMessageAsync(new ServiceBusMessage("topic-to-mirror") { MessageId = "mirror-id" }, ct);
        await CompleteNextAsync(plain, "topic-to-mirror", ct);
        await CompleteNextAsync(sink, "topic-to-mirror", ct);
        Assert.Null(await final.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        await queueToTopic.SendMessageAsync(new ServiceBusMessage("queue-to-mirror") { MessageId = "mirror-id" }, ct);
        Assert.Null(await final.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));

        Assert.Null(await toQueue.PeekMessageAsync(cancellationToken: ct));
        Assert.Null(await toTopic.PeekMessageAsync(cancellationToken: ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Dead_letter_forwarding_checks_destination_duplicates_and_falls_back_to_the_source_dlq(bool durable)
    {
        var work = durable ? Directory.CreateTempSubdirectory("sbl-forward-dead-dedup-") : null;
        try
        {
            using var store = new QueueMetadataStore(work is null ? null : Path.Combine(work.FullName, "broker.db"));
            store.SeedQueues(ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"dead-target","Properties":{
                    "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}},
                  {"Name":"dead-source","Properties":{"ForwardDeadLetteredMessagesTo":"dead-target"}}
                ]}]}}
                """), Assert.Fail);
            var port = GetFreeLoopbackPort();
            using var host = new AmqpHost(port, store);
            host.Start();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            await using var client = CreateClient(port);

            await using var direct = client.CreateSender("dead-target");
            await using var target = client.CreateReceiver("dead-target");
            await direct.SendMessageAsync(new ServiceBusMessage("direct") { MessageId = "same" }, ct);
            await CompleteNextAsync(target, "direct", ct);

            await using var source = client.CreateSender("dead-source");
            await using var sourceReceiver = client.CreateReceiver("dead-source");
            await using var sourceDlq = client.CreateReceiver("dead-source",
                new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            await source.SendMessageAsync(new ServiceBusMessage("dead-duplicate") { MessageId = "same" }, ct);
            var message = await sourceReceiver.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(message);
            await sourceReceiver.DeadLetterMessageAsync(message, "duplicate", cancellationToken: ct);
            Assert.Null(await target.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            var kept = await sourceDlq.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(kept);
            Assert.Equal("dead-duplicate", kept.Body.ToString());
            Assert.Equal("duplicate", kept.DeadLetterReason);
            await sourceDlq.CompleteMessageAsync(kept, ct);

            await source.SendMessageAsync(new ServiceBusMessage("dead-fresh") { MessageId = "fresh" }, ct);
            var fresh = await sourceReceiver.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(fresh);
            await sourceReceiver.DeadLetterMessageAsync(fresh, "forwarded", cancellationToken: ct);
            var forwarded = await target.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(forwarded);
            Assert.Equal("dead-fresh", forwarded.Body.ToString());
            Assert.Equal("forwarded", forwarded.DeadLetterReason);
            await target.CompleteMessageAsync(forwarded, ct);
        }
        finally
        {
            work?.Delete(recursive: true);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Enabling_forwarding_checks_destination_duplicates_and_keeps_rejected_backlog_in_source(bool durable)
    {
        var work = durable ? Directory.CreateTempSubdirectory("sbl-forward-backlog-dedup-") : null;
        try
        {
            using var store = new QueueMetadataStore(work is null ? null : Path.Combine(work.FullName, "broker.db"));
            store.SeedQueues(ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"late-target","Properties":{
                    "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}},
                  {"Name":"late-source"}
                ]}]}}
                """), Assert.Fail);
            var port = GetFreeLoopbackPort();
            using var host = new AmqpHost(port, store);
            host.Start();
            await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            var admin = CreateAdminClient(server.Port);
            await using var client = CreateClient(port);

            await using var target = client.CreateReceiver("late-target");
            await using (var direct = client.CreateSender("late-target"))
            {
                await direct.SendMessageAsync(new ServiceBusMessage("direct") { MessageId = "same" }, ct);
            }

            await CompleteNextAsync(target, "direct", ct);
            await using (var source = client.CreateSender("late-source"))
            {
                await source.SendMessageAsync(new ServiceBusMessage("backlog") { MessageId = "same" }, ct);
            }

            var sourceProperties = (await admin.GetQueueAsync("late-source", ct)).Value;
            sourceProperties.ForwardTo = "late-target";
            await admin.UpdateQueueAsync(sourceProperties, ct);

            Assert.Null(await target.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            await using var sourceReceiver = client.CreateReceiver("late-source");
            var kept = await sourceReceiver.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(kept);
            Assert.Equal("backlog", kept.Body.ToString());
            await sourceReceiver.CompleteMessageAsync(kept, ct);

            await using var freshSender = client.CreateSender("late-source");
            await freshSender.SendMessageAsync(new ServiceBusMessage("fresh") { MessageId = "fresh" }, ct);
            await CompleteNextAsync(target, "fresh", ct);
        }
        finally
        {
            work?.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Forwarding_duplicate_histories_roll_back_when_the_destination_write_fails()
    {
        var work = Directory.CreateTempSubdirectory("sbl-forward-dedup-");
        var path = Path.Combine(work.FullName, "broker.db");
        try
        {
            using var store = new QueueMetadataStore(path);
            store.SeedQueues(ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
                  {"Name":"source","Properties":{
                    "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M",
                    "ForwardTo":"target"}},
                  {"Name":"target","Properties":{
                    "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
                ]}]}}
                """), Assert.Fail);
            using var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Pooling = false
            }.ToString());
            database.Open();
            using (var trigger = database.CreateCommand())
            {
                trigger.CommandText = """
                    CREATE TRIGGER reject_target BEFORE INSERT ON queue_messages
                    WHEN NEW.queue_name = 'TARGET'
                    BEGIN SELECT RAISE(ABORT, 'failed'); END;
                    """;
                trigger.ExecuteNonQuery();
            }

            var port = GetFreeLoopbackPort();
            using var host = new AmqpHost(port, store);
            host.Start();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            await using var client = CreateClient(port);
            await using var sender = client.CreateSender("source");
            await using var receiver = client.CreateReceiver("target");
            await Assert.ThrowsAsync<ServiceBusException>(() =>
                sender.SendMessageAsync(new ServiceBusMessage("rollback") { MessageId = "atomic" }, ct));
            Assert.Equal(0L, Count(database, "queue_messages"));
            Assert.Equal(0L, Count(database, "duplicate_history"));

            using (var drop = database.CreateCommand())
            {
                drop.CommandText = "DROP TRIGGER reject_target;";
                drop.ExecuteNonQuery();
            }

            await sender.SendMessageAsync(new ServiceBusMessage("accepted") { MessageId = "atomic" }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "atomic" }, ct);
            var delivered = await ReceiveInOrderAsync(receiver, 1, ct);
            Assert.Equal("accepted", Assert.Single(delivered).Body.ToString());
            Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            await receiver.CompleteMessageAsync(delivered[0], ct);
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Mixed_topic_forwarding_failure_rolls_back_all_routes_and_duplicate_histories()
    {
        var work = Directory.CreateTempSubdirectory("sbl-forward-topic-dedup-");
        var path = Path.Combine(work.FullName, "broker.db");
        try
        {
            using var store = new QueueMetadataStore(path);
            store.SeedQueues(ConfigJsonParser.Parse("""
                {"UserConfig":{"Namespaces":[{"Name":"local",
                  "Queues":[
                    {"Name":"sink","Properties":{
                      "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
                  ],
                  "Topics":[
                    {"Name":"events","Properties":{
                      "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                     "Subscriptions":[
                       {"Name":"plain"},
                       {"Name":"forwarded","Properties":{"ForwardTo":"sink"}}
                     ]}
                  ]}]}}
                """), Assert.Fail);
            using var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Pooling = false
            }.ToString());
            database.Open();
            using (var trigger = database.CreateCommand())
            {
                trigger.CommandText = """
                    CREATE TRIGGER reject_sink BEFORE INSERT ON queue_messages
                    WHEN NEW.queue_name = 'SINK'
                    BEGIN SELECT RAISE(ABORT, 'failed'); END;
                    """;
                trigger.ExecuteNonQuery();
            }

            var port = GetFreeLoopbackPort();
            using var host = new AmqpHost(port, store);
            host.Start();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            await using var client = CreateClient(port);
            await using var sender = client.CreateSender("events");
            await using var plain = client.CreateReceiver("events", "plain");
            await using var sink = client.CreateReceiver("sink");
            await Assert.ThrowsAsync<ServiceBusException>(() =>
                sender.SendMessageAsync(new ServiceBusMessage("rollback") { MessageId = "atomic-topic" }, ct));
            Assert.Equal(0L, Count(database, "queue_messages"));
            Assert.Equal(0L, Count(database, "duplicate_history"));

            using (var drop = database.CreateCommand())
            {
                drop.CommandText = "DROP TRIGGER reject_sink;";
                drop.ExecuteNonQuery();
            }

            await sender.SendMessageAsync(new ServiceBusMessage("accepted") { MessageId = "atomic-topic" }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "atomic-topic" }, ct);
            await CompleteNextAsync(plain, "accepted", ct);
            await CompleteNextAsync(sink, "accepted", ct);
            Assert.Null(await plain.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            Assert.Null(await sink.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    private static async Task CompleteNextAsync(ServiceBusReceiver receiver, string expected, CancellationToken ct)
    {
        var message = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(message);
        Assert.Equal(expected, message.Body.ToString());
        await receiver.CompleteMessageAsync(message, ct);
    }

    private static async Task<List<ServiceBusReceivedMessage>> ReceiveInOrderAsync(ServiceBusReceiver receiver,
        int count, CancellationToken cancellationToken)
    {
        var received = new List<ServiceBusReceivedMessage>(count);
        while (received.Count < count)
        {
            var batch = await receiver.ReceiveMessagesAsync(count - received.Count, TimeSpan.FromSeconds(5), cancellationToken);
            Assert.NotEmpty(batch);
            received.AddRange(batch);
        }
        return received;
    }

    private static long Count(SqliteConnection connection, string table)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM {table};";
        return Convert.ToInt64(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static ServiceBusAdministrationClient CreateAdminClient(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusAdministrationClientOptions
        {
            Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
        });

    private static ServiceBusClient CreateClient(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions
        {
            RetryOptions = { MaxRetries = 0, TryTimeout = CallTimeout }
        });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
