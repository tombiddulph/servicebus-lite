using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using Xunit;
using AdminTopicProperties = Azure.Messaging.ServiceBus.Administration.TopicProperties;

namespace ServiceBusLite.Conformance.Administration;

public sealed class TopicRuntimeAdministrationTests
{
    [Fact]
    public async Task Admin_topic_is_live_with_no_subscriptions_and_unregistered_on_delete()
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
        const string topicName = "discarded-events";

        var created = await admin.CreateTopicAsync(new CreateTopicOptions(topicName), ct);
        Assert.Equal(topicName, created.Value.Name);

        var properties = (await admin.GetTopicAsync(topicName, ct)).Value;
        properties.DefaultMessageTimeToLive = TimeSpan.FromHours(2);
        await admin.UpdateTopicAsync(properties, ct);

        await using (var sender = client.CreateSender(topicName))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("no subscribers"), ct);
        }

        await admin.DeleteTopicAsync(topicName, ct);
        await using var freshSender = client.CreateSender(topicName);
        var missing = await Assert.ThrowsAsync<ServiceBusException>(
            () => freshSender.SendMessageAsync(new ServiceBusMessage("after deletion"), ct));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, missing.Reason);
    }

    [Fact]
    public async Task Configured_topic_is_listed_and_admin_edits_cannot_remove_its_subscriptions()
    {
        var config = ConfigJsonParser.Parse(
            await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json")));
        using var store = new QueueMetadataStore();
        store.SeedQueues(config, _ => throw new InvalidOperationException("The sample config must seed cleanly."));
        int amqpPort = GetFreeLoopbackPort();
        using var host = new AmqpHost(amqpPort, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        var admin = CreateAdminClient(http.Port);
        await using var client = CreateClient(amqpPort);

        var listed = new List<AdminTopicProperties>();
        await foreach (var topic in admin.GetTopicsAsync(ct))
        {
            listed.Add(topic);
        }

        Assert.Contains(listed, topic => topic.Name == "events");

        var properties = (await admin.GetTopicAsync("events", ct)).Value;
        properties.DefaultMessageTimeToLive = TimeSpan.FromHours(1);
        await Assert.ThrowsAsync<ServiceBusException>(() => admin.UpdateTopicAsync(properties, ct));
        await Assert.ThrowsAsync<ServiceBusException>(() => admin.DeleteTopicAsync("events", ct));

        await using var sender = client.CreateSender("events");
        await using var all = client.CreateReceiver("events", "all");
        await using var west = client.CreateReceiver("events", "west");
        await sender.SendMessageAsync(new ServiceBusMessage("west")
        {
            ApplicationProperties = { ["region"] = "west" }
        }, ct);

        var original = await all.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        var routed = await west.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(original);
        Assert.NotNull(routed);
        Assert.False(original.ApplicationProperties.ContainsKey("routed"));
        Assert.Equal("yes", routed.ApplicationProperties["routed"]);
        await all.CompleteMessageAsync(original, ct);
        await west.CompleteMessageAsync(routed, ct);
    }

    [Fact]
    public async Task Topic_and_queue_creation_atomically_share_the_entity_namespace()
    {
        using var store = new QueueMetadataStore();
        int amqpPort = GetFreeLoopbackPort();
        using var host = new AmqpHost(amqpPort, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var admin = CreateAdminClient(http.Port);
        string name = $"shared-{Guid.NewGuid():N}";

        async Task<bool> TryCreate(Func<Task> create)
        {
            try
            {
                await create();
                return true;
            }
            catch (ServiceBusException exception) when (
                exception.Reason == ServiceBusFailureReason.MessagingEntityAlreadyExists)
            {
                return false;
            }
        }

        bool[] created = await Task.WhenAll(
            TryCreate(() => admin.CreateTopicAsync(new CreateTopicOptions(name), timeout.Token)),
            TryCreate(() => admin.CreateQueueAsync(new CreateQueueOptions(name), timeout.Token)));

        Assert.Equal(1, created.Count(result => result));
        Assert.NotEqual(
            await admin.TopicExistsAsync(name, timeout.Token),
            await admin.QueueExistsAsync(name, timeout.Token));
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
