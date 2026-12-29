using Azure.Messaging.ServiceBus;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class ConfigurationReloadAtomicityTests : IDisposable
{
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory(
        "sbl-atomic-reload-"
    );
    private string Path => System.IO.Path.Combine(_directory.FullName, "Config.json");
    private string Database => System.IO.Path.Combine(_directory.FullName, "broker.db");

    private Task<ServiceBusLiteHost> Start(bool durable, bool watch = false) =>
        ServiceBusLiteHost.StartAsync(options =>
        {
            options.ConfigurationPath = Path;
            options.DatabasePath = durable ? Database : null;
            options.WatchConfiguration = watch;
        });

    private Task Write(string queues, string topics = "") =>
        File.WriteAllTextAsync(
            Path,
            $$$"""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[{{{queues}}}],"Topics":[{{{topics}}}]}]}}
            """
        );

    private static async Task Send(ServiceBusLiteHost host, string name, params string[] ids)
    {
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender(name);
        foreach (string id in ids)
        {
            await sender.SendMessageAsync(new ServiceBusMessage(id) { MessageId = id });
        }
    }

    private static async Task AssertQueue(ServiceBusLiteHost host, string name, params string[] ids)
    {
        var counts = (await host.Administration.GetQueueRuntimePropertiesAsync(name)).Value;
        Assert.Equal(ids.Length, counts.TotalMessageCount);
        if (ids.Length > 0)
        {
            await using var client = host.CreateClient();
            await using var receiver = client.CreateReceiver(name);
            var messages = await receiver.PeekMessagesAsync(ids.Length + 1);
            Assert.Equal(ids, messages.Select(m => m.MessageId));
            Assert.Equal(ids, messages.Select(m => m.Body.ToString()));
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Backlog_uses_final_route_in_either_file_order(bool durable, bool reverse)
    {
        await Write("""{"Name":"A"},{"Name":"B","Properties":{"ForwardTo":"C"}},{"Name":"C"}""");
        const string a = """{"Name":"A","Properties":{"ForwardTo":"B"}}""";
        const string b = """{"Name":"B"}""";
        await using (var host = await Start(durable))
        {
            await Send(host, "A", "before");
            await Write(reverse ? $"{b},{a}" : $"{a},{b}");
            var result = await host.ReloadConfigurationAsync();
            Assert.True(result.Applied, result.Summary);
            Assert.Empty(result.Warnings);
            Assert.Contains("queue C", result.Removed);
            Assert.False((await host.Administration.QueueExistsAsync("C")).Value);
            await AssertQueue(host, "A");
            await AssertQueue(host, "B", "before");
            await Send(host, "A", "after");
            await AssertQueue(host, "B", "before", "after");
        }

        if (durable)
        {
            await using var reopened = await Start(true);
            Assert.False((await reopened.Administration.QueueExistsAsync("C")).Value);
            await AssertQueue(reopened, "A");
            await AssertQueue(reopened, "B", "before", "after");
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Partitioning_is_immutable_before_additions(bool durable, bool topic)
    {
        const string existing = """{"Name":"existing"}""";
        const string added = """{"Name":"added"}""";
        const string changed = """{"Name":"existing","Properties":{"EnablePartitioning":true}}""";
        await Write(topic ? "" : existing, topic ? existing : "");
        await using (var host = await Start(durable))
        {
            await Write(topic ? added : $"{added},{changed}", topic ? changed : "");
            var failure = await host.ReloadConfigurationAsync();
            Assert.False(failure.Applied);
            Assert.Contains("EnablePartitioning", Assert.Single(failure.Warnings));
            Assert.False((await host.Administration.QueueExistsAsync("added")).Value);
            Assert.False(
                topic
                    ? (await host.Administration.GetTopicAsync("existing")).Value.EnablePartitioning
                    : (await host.Administration.GetQueueAsync("existing")).Value.EnablePartitioning
            );
            var equivalent = changed.Replace("true", "false", StringComparison.Ordinal);
            await Write(topic ? "" : equivalent, topic ? equivalent : "");
            Assert.True((await host.ReloadConfigurationAsync()).Applied);
        }

        if (durable)
        {
            await using var reopened = await Start(true);
            Assert.False((await reopened.Administration.QueueExistsAsync("added")).Value);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Forwarding_change_preserves_source_lock_and_retries_through_updated_topic(
        bool durable
    )
    {
        await Write(
            """{"Name":"source"},{"Name":"old"}""",
            """
            {"Name":"events","Subscriptions":[{"Name":"sub","Properties":{"ForwardTo":"old"}}]}
            """
        );
        await using var host = await Start(durable);
        await Send(host, "source", "locked", "backlog");
        await using var client = host.CreateClient();
        await using var receiver = client.CreateReceiver("source");
        var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(locked);
        await Write(
            """{"Name":"source","Properties":{"ForwardTo":"events"}}""",
            """
            {"Name":"events","Subscriptions":[{"Name":"sub"}]}
            """
        );
        Assert.False((await host.ReloadConfigurationAsync()).Applied);
        Assert.True((await host.Administration.QueueExistsAsync("old")).Value);
        await receiver.CompleteMessageAsync(locked);
        Assert.True((await host.ReloadConfigurationAsync()).Applied);
        Assert.False((await host.Administration.QueueExistsAsync("old")).Value);
        await using var sub = client.CreateReceiver("events", "sub");
        Assert.Equal("backlog", Assert.Single(await sub.PeekMessagesAsync(2)).MessageId);
    }

    [Theory]
    [InlineData("""{"Name":"existing?alias"}""")]
    [InlineData("""{"Name":"existing?alias","Subscriptions":[{"Name":"one"}]}""")]
    [InlineData("""{"Name":"events","Subscriptions":[{"Name":"one"},{"Name":"one?alias"}]}""")]
    public async Task Alias_registration_failure_preserves_existing_queue_and_subscription(
        string topic
    )
    {
        const string queue = """{"Name":"existing"}""";
        const string events = """{"Name":"events","Subscriptions":[{"Name":"one"}]}""";
        await Write(queue, events);
        await using var host = await Start(false);
        await Send(host, "existing", "queue-before");
        await Send(host, "events", "topic-before");
        await Write(queue, topic);
        var result = await host.ReloadConfigurationAsync();
        Assert.False(result.Applied);
        await AssertQueue(host, "existing", "queue-before");
        await using var client = host.CreateClient();
        await using var sub = client.CreateReceiver("events", "one");
        Assert.Equal("topic-before", Assert.Single(await sub.PeekMessagesAsync(2)).MessageId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Rejects_partial_drain_to_a_session_target(bool durable)
    {
        const string original = """{"Name":"source"}""";
        const string route = """{"Name":"source","Properties":{"ForwardTo":"dest"}}""";
        const string dest = """{"Name":"dest","Properties":{"RequiresSession":true}}""";
        await Write($"{original},{dest}");
        await using (var host = await Start(durable))
        {
            await using var client = host.CreateClient();
            await using var sender = client.CreateSender("source");
            await sender.SendMessageAsync(
                new ServiceBusMessage("first") { MessageId = "first", SessionId = "s" }
            );
            await sender.SendMessageAsync(new ServiceBusMessage("second") { MessageId = "second" });
            var before = host.GetMessageFlow("first").Steps;
            await Write($"{route},{dest}");
            var result = await host.ReloadConfigurationAsync();
            Assert.False(result.Applied);
            Assert.Contains("backlog", Assert.Single(result.Warnings));
            Assert.Equal(before, host.GetMessageFlow("first").Steps);
            await AssertQueue(host, "source", "first", "second");
            await AssertQueue(host, "dest");
            await Send(host, "source", "after");
            await AssertQueue(host, "source", "first", "second", "after");
            await Write($"{original},{dest}");
        }

        if (durable)
        {
            await using var reopened = await Start(true);
            await AssertQueue(reopened, "source", "first", "second", "after");
            await AssertQueue(reopened, "dest");
        }
    }

    private void Execute(string sql)
    {
        using var db = new SqliteConnection(
            new SqliteConnectionStringBuilder { DataSource = Database, Pooling = false }.ToString()
        );
        db.Open();
        using var command = db.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    [Theory]
    [InlineData("INSERT ON queue_metadata WHEN NEW.normalized_name = 'SECOND'")]
    [InlineData("INSERT ON queue_messages WHEN NEW.queue_name = 'DEST' AND NEW.message_id = 'two'")]
    [InlineData("DELETE ON queue_metadata WHEN OLD.normalized_name = 'Z-OLD'")]
    public async Task Storage_fault_restores_live_entities_messages_and_ownership(string fault)
    {
        const string initial = """
            {"Name":"source"},{"Name":"dest"},{"Name":"a-old"},{"Name":"z-old"}
            """;
        const string topics =
            """{"Name":"events","Subscriptions":[{"Name":"kept"},{"Name":"old"}]}""";
        const string updated = """
            {"Name":"first"},{"Name":"second"},{"Name":"source","Properties":{"ForwardTo":"dest"}},{"Name":"dest"}
            """;
        const string changedTopics = """
            {"Name":"events","Subscriptions":[{"Name":"kept"},{"Name":"new"}]},{"Name":"added-topic"}
            """;
        await Write(initial, topics);
        await using (var host = await Start(true))
        {
            await Send(host, "source", "one", "two");
            var before = host.GetMessageFlow("one").Steps;
            await Send(host, "dest", "locked");
            await using var client = host.CreateClient();
            await using var receiver = client.CreateReceiver("dest");
            var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(locked);
            Execute(
                $"CREATE TRIGGER fail BEFORE {fault} BEGIN SELECT RAISE(ABORT, 'injected'); END;"
            );
            await Write(updated, changedTopics);
            var failure = await host.ReloadConfigurationAsync();
            Assert.False(failure.Applied);
            Assert.Contains("SQLite", Assert.Single(failure.Warnings));
            Assert.Equal(before, host.GetMessageFlow("one").Steps);
            await AssertPrevious(host);
            await receiver.CompleteMessageAsync(locked);
            await AssertQueue(host, "dest");
            Execute("DROP TRIGGER fail;");
            await Write(initial, topics);
        }

        // Check the durable set before startup seeding could recreate a missing row.
        using (var store = new ServiceBusLite.Administration.QueueMetadataStore(Database))
        {
            Assert.Equal(
                ["a-old", "dest", "source", "z-old"],
                store.GetAll().Select(q => q.Name).Order(StringComparer.Ordinal)
            );
        }

        await using (var reopened = await Start(true))
        {
            await AssertPrevious(reopened);
            await AssertQueue(reopened, "dest");
            await Write(updated, changedTopics);
            Assert.True((await reopened.ReloadConfigurationAsync()).Applied);
            await AssertQueue(reopened, "source");
            await AssertQueue(reopened, "dest", "one", "two");
        }

        static async Task AssertPrevious(ServiceBusLiteHost host)
        {
            var admin = host.Administration;
            Assert.False((await admin.QueueExistsAsync("first")).Value);
            Assert.False((await admin.QueueExistsAsync("second")).Value);
            Assert.True((await admin.QueueExistsAsync("a-old")).Value);
            Assert.True((await admin.QueueExistsAsync("z-old")).Value);
            Assert.False((await admin.TopicExistsAsync("added-topic")).Value);
            Assert.True((await admin.SubscriptionExistsAsync("events", "old")).Value);
            Assert.False((await admin.SubscriptionExistsAsync("events", "new")).Value);
            Assert.True(
                string.IsNullOrEmpty((await admin.GetQueueAsync("source")).Value.ForwardTo)
            );
            await AssertQueue(host, "source", "one", "two");
        }
    }

    [Fact]
    public async Task Watcher_retries_after_storage_failure_without_restart()
    {
        await Write("""{"Name":"original"}""");
        await using var host = await Start(true, watch: true);
        Execute(
            """
            CREATE TRIGGER fail BEFORE INSERT ON queue_metadata WHEN NEW.normalized_name = 'SECOND'
            BEGIN SELECT RAISE(ABORT, 'injected'); END;
            """
        );
        await Write("""{"Name":"first"},{"Name":"second"}""");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        while (!host.ConfigurationWarnings.Any(w => w.Contains("SQLite", StringComparison.Ordinal)))
        {
            await Task.Delay(100, timeout.Token);
        }

        Assert.False((await host.Administration.QueueExistsAsync("first")).Value);
        Execute("DROP TRIGGER fail;");
        await Write("""{"Name":"first"},{"Name":"second"},{"Name":"third"}""");
        while (!(await host.Administration.QueueExistsAsync("third", timeout.Token)).Value)
        {
            await Task.Delay(100, timeout.Token);
        }

        Assert.False((await host.Administration.QueueExistsAsync("original")).Value);
        Assert.True((await host.Administration.QueueExistsAsync("first")).Value);
    }

    public void Dispose() => _directory.Delete(recursive: true);
}
