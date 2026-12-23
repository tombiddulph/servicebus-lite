using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;
using Subqueue = ServiceBusLite.Management.Subqueue;

namespace ServiceBusLite.Conformance;

public sealed class ManagementSendTests
{
    [Fact]
    public async Task Queue_send_round_trips_through_SDK_and_resend_leaves_dead_letter_intact()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        var reader = host.CreateManagementReader();
        var sender = (IMessageSender)reader;
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), ct)).Items).Id;
        var body = new byte[] { 0, 255, 1 };
        var properties = new Dictionary<string, PropertyValue>
        {
            ["long"] = new("long", "9007199254740993"),
            ["flag"] = new("boolean", "true"),
            ["null"] = new("null", null),
            ["bytes"] = new("binary", "AP8="),
            ["time"] = new("timestamp", "2026-05-02T12:00:00Z")
        };
        var request = new SendRequest(queue, body, properties, CorrelationId: "c1", Subject: "created",
            ContentType: "application/octet-stream", ReplyTo: "responses", TimeToLive: TimeSpan.FromMinutes(5));
        var sent = await sender.SendAsync(request, ct);
        Assert.False(string.IsNullOrWhiteSpace(sent.MessageId));
        await using var client = Client(port);
        await using var receiver = client.CreateReceiver(queue.Name);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(message);
        Assert.Equal(sent.MessageId, message.MessageId);
        Assert.Equal(sent.SequenceNumber, message.SequenceNumber);
        Assert.Equal(body, message.Body.ToArray());
        Assert.Equal(request.CorrelationId, message.CorrelationId);
        Assert.Equal(request.Subject, message.Subject);
        Assert.Equal(request.ContentType, message.ContentType);
        Assert.Equal(request.ReplyTo, message.ReplyTo);
        Assert.Equal(request.TimeToLive, message.TimeToLive);
        Assert.Equal(9_007_199_254_740_993L, message.ApplicationProperties["long"]);
        Assert.Equal(true, message.ApplicationProperties["flag"]);
        await receiver.DeadLetterMessageAsync(message, "rejected", "invalid", ct);
        var dead = Assert.Single((await reader.ListMessagesAsync(new(queue, Subqueue.DeadLetter), ct)).Items);
        var detail = await reader.GetMessageAsync(dead.Key, ct);
        Assert.Equal(properties["null"], detail.ApplicationProperties["null"]);
        Assert.Equal(properties["bytes"], detail.ApplicationProperties["bytes"]);
        Assert.Equal("rejected", detail.ApplicationProperties["DeadLetterReason"].Value);

        var copy = await sender.SendAsync(request with { ApplicationProperties = detail.ApplicationProperties }, ct);
        Assert.NotEqual(sent.MessageId, copy.MessageId);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        Assert.Equal(copy.MessageId, received.MessageId);
        Assert.Equal(1, received.DeliveryCount);
        Assert.Null(received.DeadLetterReason);
        Assert.Null(received.DeadLetterErrorDescription);
        Assert.Equal(1, (await reader.GetCountsAsync(queue, ct)).DeadLetter);
        await receiver.CompleteMessageAsync(received, ct);
    }

    [Fact]
    public async Task Invalid_input_stale_targets_and_cancelled_calls_never_enqueue()
    {
        using var host = new AmqpHost(FreePort());
        host.Start();
        var reader = host.CreateManagementReader();
        var sender = (IMessageSender)reader;
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var request = new SendRequest(queue, default);
        foreach (var invalid in new[]
        {
            request with { Destination = queue with { Kind = EntityKind.Subscription, Topic = "events" } },
            request with { Destination = queue with { Kind = (EntityKind)42 } },
            request with { Destination = queue with { Topic = "events" } },
            request with { Body = new byte[256 * 1024 - 1] },
            request with { MessageId = " " },
            request with { TimeToLive = TimeSpan.Zero },
            request with { TimeToLive = TimeSpan.FromTicks(1) },
            request with { TimeToLive = TimeSpan.FromMilliseconds(uint.MaxValue) },
            request with { ScheduledFor = DateTimeOffset.UtcNow.AddMinutes(-1) },
            request with { ScheduledFor = DateTimeOffset.UtcNow.AddHours(1).ToOffset(TimeSpan.FromHours(1)) }
        })
        {
            await Expect(ManagementError.InvalidRequest, () => sender.SendAsync(invalid, default));
        }

        foreach (var value in new PropertyValue[]
        {
            new("other", "text"), new("null", "text"), new("string", null), new("int", "1.2"),
            new("byte", "128"), new("double", "1e500"), new("binary", "bad"), new("timestamp", "now"), null!
        })
        {
            await Expect(ManagementError.InvalidRequest, () => sender.SendAsync(request with
            {
                ApplicationProperties = new Dictionary<string, PropertyValue> { ["property"] = value }
            }, default));
        }

        await Expect(ManagementError.StaleTarget, () => sender.SendAsync(
            request with { Destination = queue with { InstanceId = Guid.NewGuid() } }, default));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => sender.SendAsync(request, new CancellationToken(true)));
        Assert.Empty((await reader.ListMessagesAsync(new(queue), default)).Items);

        var scheduled = await sender.SendAsync(request with { ScheduledFor = DateTimeOffset.UtcNow.AddMinutes(1) }, default);
        var key = new MessageKey(queue, Subqueue.Main, scheduled.SequenceNumber!.Value);
        await Expect(ManagementError.InvalidRequest, () => sender.CancelAsync(key with { Subqueue = Subqueue.DeadLetter }, default));
        await sender.CancelAsync(key, default);
        await Expect(ManagementError.NotFound, () => sender.CancelAsync(key, default));
        Assert.Empty((await reader.ListMessagesAsync(new(queue), default)).Items);
    }

    [Fact]
    public async Task Post_commit_failure_reports_uncertain_without_republishing()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-send-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            using var store = new QueueMetadataStore(path);
            store.SeedQueues(ConfigJsonParser.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Config.json"))), Assert.Fail);
            using var host = new AmqpHost(FreePort(), store);
            host.Start();
            var reader = host.CreateManagementReader();
            var sender = (IMessageSender)reader;
            var topic = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items).Id;
            var request = new SendRequest(topic, default, new Dictionary<string, PropertyValue> { ["region"] = new("string", "west") });
            var first = await sender.SendAsync(request, default);
            Assert.Null(first.SequenceNumber);
            foreach (var subscription in (await reader.ListEntitiesAsync(new(EntityKind.Subscription, topic), default)).Items)
            {
                Assert.Equal(first.MessageId, Assert.Single((await reader.ListMessagesAsync(new(subscription.Id), default)).Items).MessageId);
            }

            // Reuse a live sequence so SQLite commits but updating the in-memory index fails.
            using var db = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = path, Pooling = false }.ToString());
            db.Open();
            using var sql = db.CreateCommand();
            sql.CommandText = "DELETE FROM queue_messages; DELETE FROM queue_sequences;";
            sql.ExecuteNonQuery();
            await Expect(ManagementError.Uncertain, () => sender.SendAsync(request with { MessageId = "second" }, default));
            sql.CommandText = "SELECT COUNT(*) FROM queue_messages WHERE message_id = 'second';";
            Assert.Equal(2L, sql.ExecuteScalar());
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Failed_fan_out_rolls_back_and_scheduled_topic_routes_on_restart_using_current_rules()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var directory = Directory.CreateTempSubdirectory("sbl-send-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            var config = await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json"), ct);
            long sequence;
            {
                using var store = new QueueMetadataStore(path);
                store.SeedQueues(ConfigJsonParser.Parse(config), _ => { });
                using var host = new AmqpHost(FreePort(), store);
                host.Start();
                var reader = host.CreateManagementReader();
                var sender = (IMessageSender)reader;
                var topic = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), ct)).Items).Id;
                var request = new SendRequest(topic, "payload"u8.ToArray(),
                    new Dictionary<string, PropertyValue> { ["region"] = new("string", "west") }, MessageId: "m1");
                using var db = new SqliteConnection(new SqliteConnectionStringBuilder { DataSource = path, Pooling = false }.ToString());
                db.Open();
                using var sql = db.CreateCommand();
                sql.CommandText = """
                    CREATE TRIGGER reject_west BEFORE INSERT ON queue_messages
                    WHEN NEW.queue_name = 'EVENTS/SUBSCRIPTIONS/WEST'
                    BEGIN SELECT RAISE(ABORT, 'failed'); END;
                    """;
                sql.ExecuteNonQuery();
                await Expect(ManagementError.Unavailable, () => sender.SendAsync(request, ct));
                sql.CommandText = "SELECT COUNT(*) FROM queue_messages;";
                Assert.Equal(0L, sql.ExecuteScalar());
                foreach (var subscription in (await reader.ListEntitiesAsync(new(EntityKind.Subscription, topic), ct)).Items)
                {
                    Assert.Equal(0, (await reader.GetCountsAsync(subscription.Id, ct)).Active);
                }

                sql.CommandText = "DROP TRIGGER reject_west;";
                sql.ExecuteNonQuery();
                var cancelled = await sender.SendAsync(request with { ScheduledFor = DateTimeOffset.UtcNow.AddMinutes(1) }, ct);
                var key = new MessageKey(topic, Subqueue.Main, cancelled.SequenceNumber!.Value);
                await sender.CancelAsync(key, ct);
                await Expect(ManagementError.NotFound, () => sender.CancelAsync(key, ct));
                var due = DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.AddSeconds(2).ToUnixTimeMilliseconds());
                var send = await sender.SendAsync(request with { ScheduledFor = due, TimeToLive = TimeSpan.FromMinutes(1) }, ct);
                sequence = send.SequenceNumber!.Value;
                var pending = Assert.Single((await reader.ListMessagesAsync(new(topic), ct)).Items);
                Assert.Equal(sequence, pending.Key.SequenceNumber);
                Assert.Equal(due, pending.ScheduledFor);
            }

            using var restartedStore = new QueueMetadataStore(path);
            restartedStore.SeedQueues(ConfigJsonParser.Parse(config.Replace("SET routed = 'yes'", "SET routed = 'after'")), _ => { });
            var port = FreePort();
            using var restarted = new AmqpHost(port, restartedStore);
            restarted.Start();
            await using var client = Client(port);
            foreach (var subscription in new[] { "all", "west" })
            {
                await using var receiver = client.CreateReceiver("events", subscription);
                var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(8), ct);
                Assert.NotNull(received);
                Assert.Equal("m1", received.MessageId);
                Assert.Equal("payload", received.Body.ToString());
                Assert.Equal(TimeSpan.FromMinutes(1), received.TimeToLive);
                Assert.Equal(subscription == "west" ? "after" : null, received.ApplicationProperties.GetValueOrDefault("routed"));
                await receiver.CompleteMessageAsync(received, ct);
                Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
            }
            var current = restarted.CreateManagementReader();
            var target = Assert.Single((await current.ListEntitiesAsync(new(EntityKind.Topic), ct)).Items).Id;
            await Expect(ManagementError.NotFound, () => ((IMessageSender)current).CancelAsync(new(target, Subqueue.Main, sequence), ct));
            Assert.Empty((await current.ListMessagesAsync(new(target), ct)).Items);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static async Task Expect(ManagementError error, Func<Task> action) =>
        Assert.Equal(error, (await Assert.ThrowsAsync<ManagementException>(action)).Error);

    private static ServiceBusClient Client(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0 } });

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
