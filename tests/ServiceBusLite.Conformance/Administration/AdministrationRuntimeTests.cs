using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

/// <summary>
/// SDK runtime-property and existence conformance for the native broker. Azure SDK 7.21.0 reads
/// these counters from the Atom entity descriptions, so a broker that omits the CountDetails
/// projection surfaces default zeros instead of the live queue contents.
/// </summary>
public sealed class AdministrationRuntimeTests
{
    [Theory]
    [InlineData(null, "local")]
    [InlineData("my-local-namespace", "my-local-namespace")]
    public async Task Namespace_properties_identify_the_local_namespace(string? configured, string expected)
    {
        using var store = new QueueMetadataStore();
        if (configured is not null)
        {
            store.SeedQueues(new(configured, [], [], null), Assert.Fail);
        }
        await using var http = await QueueAdministrationServer.StartAsync(store);
        var properties = (await CreateAdminClient(http.Port).GetNamespacePropertiesAsync()).Value;
        Assert.Equal(expected, properties.Name);
    }

    [Fact]
    public async Task Queue_runtime_properties_report_live_active_scheduled_dead_letter_and_total_counts()
    {
        using var store = new QueueMetadataStore();
        int amqpPort = GetFreeLoopbackPort();
        using var host = new AmqpHost(amqpPort, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        var admin = CreateAdminClient(http.Port);
        await using var client = CreateClient(amqpPort);
        const string queueName = "runtime-orders";
        await admin.CreateQueueAsync(new CreateQueueOptions(queueName), ct);

        await using var sender = client.CreateSender(queueName);
        await using var receiver = client.CreateReceiver(queueName);
        await sender.SendMessageAsync(new ServiceBusMessage("first"), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("second"), ct);

        var deadLettered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(deadLettered);
        await receiver.DeadLetterMessageAsync(deadLettered, "runtime-check", "dead-letter", ct);
        await sender.SendMessageAsync(new ServiceBusMessage("third"), ct);
        await sender.ScheduleMessageAsync(
            new ServiceBusMessage("later"), DateTimeOffset.UtcNow.AddHours(1), ct);

        var properties = (await admin.GetQueueRuntimePropertiesAsync(queueName, ct)).Value;
        Assert.Equal(queueName, properties.Name);
        Assert.Equal(2, properties.ActiveMessageCount);
        Assert.Equal(1, properties.ScheduledMessageCount);
        Assert.Equal(1, properties.DeadLetterMessageCount);
        var listed = new List<QueueRuntimeProperties>();
        await foreach (var item in admin.GetQueuesRuntimePropertiesAsync(ct))
        {
            listed.Add(item);
        }
        Assert.Equal(4, Assert.Single(listed, item => item.Name == queueName).TotalMessageCount);
        Assert.Equal(
            properties.ActiveMessageCount + properties.ScheduledMessageCount + properties.DeadLetterMessageCount,
            properties.TotalMessageCount);
    }

    [Fact]
    public async Task Topic_runtime_properties_report_subscription_and_scheduled_counts()
    {
        using var store = new QueueMetadataStore();
        int amqpPort = GetFreeLoopbackPort();
        using var host = new AmqpHost(amqpPort, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        var admin = CreateAdminClient(http.Port);
        await using var client = CreateClient(amqpPort);
        const string topicName = "runtime-events";
        await admin.CreateTopicAsync(new CreateTopicOptions(topicName), ct);
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topicName, "all"), ct);
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topicName, "west"), ct);

        await using var sender = client.CreateSender(topicName);
        await sender.ScheduleMessageAsync(
            new ServiceBusMessage("later"), DateTimeOffset.UtcNow.AddHours(1), ct);

        var properties = (await admin.GetTopicRuntimePropertiesAsync(topicName, ct)).Value;
        Assert.Equal(topicName, properties.Name);
        Assert.Equal(2, properties.SubscriptionCount);
        Assert.Equal(1, properties.ScheduledMessageCount);
        var listed = new List<TopicRuntimeProperties>();
        await foreach (var item in admin.GetTopicsRuntimePropertiesAsync(ct))
        {
            listed.Add(item);
        }
        var topic = Assert.Single(listed, item => item.Name == topicName);
        Assert.Equal(2, topic.SubscriptionCount);
        Assert.Equal(1, topic.ScheduledMessageCount);
    }

    [Fact]
    public async Task Subscription_active_counts_match_between_get_and_list()
    {
        using var store = new QueueMetadataStore();
        int amqpPort = GetFreeLoopbackPort();
        using var host = new AmqpHost(amqpPort, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        var admin = CreateAdminClient(http.Port);
        await using var client = CreateClient(amqpPort);
        const string topicName = "runtime-subscriptions";
        await admin.CreateTopicAsync(new CreateTopicOptions(topicName), ct);
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topicName, "all"), ct);
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topicName, "west"), ct);

        await using var sender = client.CreateSender(topicName);
        for (int index = 0; index < 3; index++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage($"active-{index}"), ct);
        }

        var fetched = (await admin.GetSubscriptionRuntimePropertiesAsync(topicName, "all", ct)).Value;
        Assert.Equal(topicName, fetched.TopicName);
        Assert.Equal("all", fetched.SubscriptionName);
        Assert.Equal(3, fetched.ActiveMessageCount);

        var listed = new List<SubscriptionRuntimeProperties>();
        await foreach (var item in admin.GetSubscriptionsRuntimePropertiesAsync(topicName, ct))
        {
            listed.Add(item);
        }

        var fromList = Assert.Single(listed, item => item.SubscriptionName == "all");
        Assert.Equal(fetched.ActiveMessageCount, fromList.ActiveMessageCount);
    }

    [Fact]
    public async Task Rule_exists_reports_present_and_missing_rules()
    {
        using var store = new QueueMetadataStore();
        int amqpPort = GetFreeLoopbackPort();
        using var host = new AmqpHost(amqpPort, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        var admin = CreateAdminClient(http.Port);
        const string topicName = "runtime-rules";
        const string subscriptionName = "all";
        await admin.CreateTopicAsync(new CreateTopicOptions(topicName), ct);
        await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topicName, subscriptionName), ct);

        Assert.True((await admin.RuleExistsAsync(
            topicName, subscriptionName, RuleProperties.DefaultRuleName, ct)).Value);
        await admin.CreateRuleAsync(topicName, subscriptionName,
            new CreateRuleOptions("priority", new SqlRuleFilter("user.Priority >= 2")), ct);
        Assert.True((await admin.RuleExistsAsync(topicName, subscriptionName, "priority", ct)).Value);
        Assert.False((await admin.RuleExistsAsync(topicName, subscriptionName, "missing", ct)).Value);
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
            RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
        });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
