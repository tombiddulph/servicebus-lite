using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Diagnostics;
using Xunit;

namespace ServiceBusLite.Conformance;

/// <summary>The tested topology size is a regression fixture, not a broker limit.</summary>
public sealed class TopologyScaleTests
{
    private const int QueueCount = 55, TopicCount = 5, SubscriptionsPerTopic = 3;
    private const int ClientCount = 20, ReconnectCount = 4;
    private const string DynamicQueueName = "sdk-dynamic-entity";
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10), ReceiveTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Seeded_mixed_topology_over_fifty_entities_and_sdk_created_queue_work()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        using var store = CreateSeededStore();
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store, ct, isReady: () => host.IsReady);
        var admin = CreateAdminClient(http.Port);
        await admin.CreateQueueAsync(new CreateQueueOptions(DynamicQueueName) {
            LockDuration = TimeSpan.FromSeconds(30), MaxDeliveryCount = 3
        }, ct);
        Assert.Equal(DynamicQueueName, (await admin.GetQueueAsync(DynamicQueueName, ct)).Value.Name);

        await using var client = CreateClient(port);
        await SendReceiveAsync(client, QueueName(0), null, $"seeded-{Guid.NewGuid():N}", null, ct);
        var topic = await SendReceiveAsync(client, TopicName(0), SubscriptionName(0),
            $"topic-{Guid.NewGuid():N}", m => m.ApplicationProperties["region"] = "r0-s0", ct);
        Assert.Equal("yes", topic.ApplicationProperties["routed"]);
        var dynamic = await SendReceiveAsync(client, DynamicQueueName, null,
            $"dynamic-{Guid.NewGuid():N}", m => m.ApplicationProperties["source"] = "sdk-created", ct);
        Assert.Equal("sdk-created", dynamic.ApplicationProperties["source"]);
        await client.DisposeAsync();
        await Until(host, Empty, ct);
    }

    [Fact]
    public async Task Twenty_independent_sdk_clients_keep_distinct_amqp_connections_and_reconnect_a_subset()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        using var store = CreateSeededStore();
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        var clients = new IndependentClient?[ClientCount];
        try
        {
            for (var i = 0; i < ClientCount; i++)
            {
                clients[i] = CreateIndependentClient(port, i);
            }

            await RoundTripAllAsync(clients, "round-1", ct);

            var connected = await Until(host, s => !s.IsTruncated && s.Connections.Count >= ClientCount, ct);
            AssertEstablishedConnections(connected);
            var originalIds = connected.Connections.Select(c => c.Id).ToHashSet();
            int[] reconnectIndexes = [0, 5, 10, 15];
            foreach (var index in reconnectIndexes) { await clients[index]!.DisposeAsync(); clients[index] = null; }
            var disconnected = await Until(host, s =>
                !s.IsTruncated && s.Connections.Count == ClientCount - ReconnectCount, ct);
            var disconnectedIds = originalIds.Except(disconnected.Connections.Select(c => c.Id)).ToHashSet();
            Assert.Equal(ReconnectCount, disconnectedIds.Count);
            var remainingIds = disconnected.Connections.Select(c => c.Id).ToHashSet();
            Assert.All(remainingIds, id => Assert.Contains(id, originalIds));

            foreach (var index in reconnectIndexes)
            {
                clients[index] = CreateIndependentClient(port, index);
            }

            await RoundTripAllAsync(clients, "round-2", ct);
            var reconnected = await Until(host, s => !s.IsTruncated && s.Connections.Count == ClientCount, ct);
            AssertEstablishedConnections(reconnected);
            var currentIds = reconnected.Connections.Select(c => c.Id).ToHashSet();
            Assert.Empty(disconnectedIds.Intersect(currentIds));
            Assert.All(remainingIds, id => Assert.Contains(id, currentIds));
            Assert.Equal(ReconnectCount, currentIds.Except(remainingIds).Count());

            await DisposeAllAsync(clients);
            await Until(host, Empty, ct);
        }
        finally { await DisposeAllAsync(clients); }
    }
    private static QueueMetadataStore CreateSeededStore()
    {
        var store = new QueueMetadataStore();
        var warnings = new List<string>();
        store.SeedQueues(ConfigJsonParser.Parse(BuildMixedConfigurationJson()), warnings.Add);
        Assert.Empty(warnings);
        var queues = store.GetAll(); var topics = store.GetTopics();
        var subscriptions = topics.Sum(t => t.Configuration.Subscriptions.Count);
        var rules = topics.Sum(t => t.Configuration.Subscriptions.Sum(s => s.Rules.Count));
        Assert.Equal(QueueCount, queues.Count);
        Assert.Equal(TopicCount, topics.Count);
        Assert.Equal(TopicCount * SubscriptionsPerTopic, subscriptions);
        Assert.Equal(TopicCount * (SubscriptionsPerTopic + 1), rules);
        return store;
    }

    private static async Task DisposeAllAsync(IndependentClient?[] clients)
    {
        foreach (var client in clients)
        {
            if (client is not null)
            {
                await client.DisposeAsync();
            }
        }

        Array.Clear(clients, 0, clients.Length);
    }
    private static string BuildMixedConfigurationJson()
    {
        var queues = Enumerable.Range(0, QueueCount).Select(i => new {
            Name = QueueName(i),
            Properties = new { DefaultMessageTimeToLive = "PT10M", LockDuration = "PT30S", MaxDeliveryCount = 3 }
        }).ToArray();
        var topics = Enumerable.Range(0, TopicCount).Select(t => new {
            Name = TopicName(t),
            Properties = new { DefaultMessageTimeToLive = "PT10M" },
            Subscriptions = Enumerable.Range(0, SubscriptionsPerTopic).Select(s => new {
                Name = SubscriptionName(s),
                Properties = new { LockDuration = "PT30S", MaxDeliveryCount = 4 },
                Rules = BuildRules(t, s)
            }).ToArray()
        }).ToArray();
        return JsonSerializer.Serialize(new { UserConfig = new { Namespaces = new[] { new { Name = "scale-ns", Queues = queues, Topics = topics } } } });
    }

    private static object[] BuildRules(int topic, int subscription)
    {
        var region = $"r{topic}-s{subscription}";
        var sql = new {
            Name = $"sql-{topic:D2}-{subscription:D2}",
            Properties = new {
                FilterType = "Sql", SqlFilter = new { SqlExpression = $"region = '{region}'" },
                Action = new { SqlExpression = "SET routed = 'yes'" }
            }
        };
        if (subscription != SubscriptionsPerTopic - 1)
        {
            return [sql];
        }

        return [sql, new {
            Name = $"correlation-{topic:D2}-{subscription:D2}",
            Properties = new {
                FilterType = "Correlation",
                CorrelationFilter = new { Label = "notice", Properties = new { region = $"notice-{region}" } }
            }
        }];
    }
    private static async Task<ServiceBusReceivedMessage> SendReceiveAsync(ServiceBusClient client, string entity,
        string? subscription, string tag, Action<ServiceBusMessage>? configure, CancellationToken ct)
    {
        await using var sender = client.CreateSender(entity);
        await using var receiver = subscription is null ? client.CreateReceiver(entity)
            : client.CreateReceiver(entity, subscription);
        var message = new ServiceBusMessage(tag); configure?.Invoke(message);
        await sender.SendMessageAsync(message, ct);
        var received = await receiver.ReceiveMessageAsync(ReceiveTimeout, ct);
        Assert.NotNull(received);
        Assert.Equal(tag, received.Body.ToString());
        await receiver.CompleteMessageAsync(received, ct);
        return received;
    }

    private static async Task RoundTripAllAsync(IndependentClient?[] clients, string round, CancellationToken ct)
    {
        var tags = Enumerable.Range(0, ClientCount).Select(i => $"{round}-{i:D2}-{Guid.NewGuid():N}").ToArray();
        Assert.Equal(ClientCount, tags.Distinct(StringComparer.Ordinal).Count());
        await Task.WhenAll(Enumerable.Range(0, ClientCount).Select(i =>
            clients[i]!.Sender.SendMessageAsync(new ServiceBusMessage(tags[i]) {
                ApplicationProperties = { ["tag"] = tags[i] }
            }, ct)));
        await Task.WhenAll(Enumerable.Range(0, ClientCount).Select(async i => {
            var receiver = clients[i]!.Receiver;
            var received = await receiver.ReceiveMessageAsync(ReceiveTimeout, ct);
            Assert.NotNull(received);
            Assert.Equal(tags[i], received.Body.ToString());
            Assert.Equal(tags[i], received.ApplicationProperties["tag"]);
            await receiver.CompleteMessageAsync(received, ct);
        }));
    }

    private static void AssertEstablishedConnections(AmqpSnapshot snapshot)
    {
        Assert.False(snapshot.IsTruncated);
        Assert.Equal(ClientCount, snapshot.Connections.Count);
        Assert.Equal(ClientCount, snapshot.Connections.Select(c => c.Id).Distinct().Count());
        var connectionIds = snapshot.Connections.Select(c => c.Id).ToHashSet();
        var sessionIds = snapshot.Sessions.Select(s => s.Id).ToHashSet();
        Assert.All(snapshot.Sessions, s => Assert.Contains(s.ConnectionId, connectionIds));
        Assert.All(snapshot.Links, l => Assert.Contains(l.AmqpSessionId, sessionIds));
        Assert.All(snapshot.Connections, connection => {
            Assert.StartsWith("127.0.0.1:", connection.RemoteEndpoint);
            var ids = snapshot.Sessions.Where(s => s.ConnectionId == connection.Id).Select(s => s.Id).ToHashSet();
            Assert.NotEmpty(ids);
            var links = snapshot.Links.Where(l => ids.Contains(l.AmqpSessionId)).ToArray();
            Assert.Contains(links, l => l.Role == "Sender");
            Assert.Contains(links, l => l.Role == "Receiver");
        });
    }

    private static IndependentClient CreateIndependentClient(int port, int index) {
        var entity = QueueName(index); var client = CreateClient(port);
        return new IndependentClient(client, client.CreateSender(entity), client.CreateReceiver(entity));
    }

    private static ServiceBusClient CreateClient(int port) => new(ConnectionString(port), new ServiceBusClientOptions {
        TransportType = ServiceBusTransportType.AmqpTcp, RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
    });

    private static ServiceBusAdministrationClient CreateAdminClient(int port) => new(ConnectionString(port),
        new ServiceBusAdministrationClientOptions { Retry = { MaxRetries = 0, NetworkTimeout = CallTimeout } });

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
    private static string QueueName(int index) => $"scale-queue-{index:D2}";
    private static string TopicName(int index) => $"scale-topic-{index:D2}";
    private static string SubscriptionName(int index) => $"scale-sub-{index:D2}";
    private static bool Empty(AmqpSnapshot s) =>
        !s.IsTruncated && s.Connections.Count == 0 && s.Sessions.Count == 0 && s.Links.Count == 0;

    private static async Task<AmqpSnapshot> Until(AmqpHost host, Func<AmqpSnapshot, bool> ready, CancellationToken ct)
    {
        var snapshot = host.GetAmqpSnapshot();
        while (!ready(snapshot)) { await Task.Delay(10, ct); snapshot = host.GetAmqpSnapshot(); }
        return snapshot;
    }

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0); listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class IndependentClient(
        ServiceBusClient client, ServiceBusSender sender, ServiceBusReceiver receiver) : IAsyncDisposable
    {
        private bool _disposed;
        public ServiceBusSender Sender { get; } = sender;
        public ServiceBusReceiver Receiver { get; } = receiver;
        public async ValueTask DisposeAsync()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            try { await Receiver.DisposeAsync(); }
            finally { try { await Sender.DisposeAsync(); } finally { await client.DisposeAsync(); } }
        }
    }
}
