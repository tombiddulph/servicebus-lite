using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;
using ConfigJsonParser = ServiceBusLite.Broker.Configuration.ConfigJsonParser;

namespace ServiceBusLite.Conformance.Administration;

public sealed class QueuePaginationTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(99)]
    [InlineData(100)]
    [InlineData(101)]
    [InlineData(200)]
    [InlineData(201)]
    public async Task Configured_queues_enumerate_cleanly_at_page_boundaries(int count)
    {
        var expected = Enumerable.Range(0, count).Select(i => $"configured-{i:D3}").ToArray();
        using var store = new QueueMetadataStore();
        var config = JsonSerializer.Serialize(new
        {
            UserConfig = new
            {
                Namespaces = new[]
                {
                    new
                    {
                        Name = "sbemulatorns",
                        Queues = expected.Select(name => new { Name = name }).ToArray()
                    }
                }
            }
        });
        store.SeedQueues(ConfigJsonParser.Parse(config), _ => Assert.Fail("Unexpected seeding warning."));
        await using var server = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var admin = CreateAdminClient(server);

        await AssertListedAsync(admin.GetQueuesAsync(timeout.Token), queue => queue.Name, expected);
        await AssertListedAsync(admin.GetQueuesRuntimePropertiesAsync(timeout.Token), queue => queue.Name, expected);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(99)]
    [InlineData(100)]
    [InlineData(101)]
    [InlineData(200)]
    [InlineData(201)]
    public async Task Dynamically_created_queues_enumerate_cleanly_at_page_boundaries(int count)
    {
        var expected = Enumerable.Range(0, count).Select(i => $"dynamic-{i:D3}").ToArray();
        using var store = new QueueMetadataStore();
        await using var server = await QueueAdministrationServer.StartAsync(store);
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server);
        foreach (var name in expected)
        {
            await admin.CreateQueueAsync(new CreateQueueOptions(name), ct);
        }

        await AssertListedAsync(admin.GetQueuesAsync(ct), queue => queue.Name, expected);
        await AssertListedAsync(admin.GetQueuesRuntimePropertiesAsync(ct), queue => queue.Name, expected);
    }

    [Fact]
    public async Task Official_sdk_lists_all_http_created_queues_once_and_last_queue_is_active_over_amqp()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        using var store = new QueueMetadataStore();
        var amqpPort = GetFreeIpv4Port();
        using var host = new AmqpHost(amqpPort, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, timeout.Token);
        using var http = new HttpClient { BaseAddress = server.Endpoint, Timeout = Timeout.InfiniteTimeSpan };

        const int queueCount = 101;
        const string description =
            "<entry xmlns='http://www.w3.org/2005/Atom'><content><QueueDescription xmlns='http://schemas.microsoft.com/netservices/2010/10/servicebus/connect'/></content></entry>";
        var expected = Enumerable.Range(0, queueCount).Select(i => $"pagination-{i:D3}").ToHashSet(StringComparer.Ordinal);
        foreach (var queueName in expected)
        {
            using var response = await http.PutAsync(queueName, new StringContent(description), timeout.Token);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        var admin = CreateAdminClient(server);
        var listed = new List<string>();
        await foreach (var queue in admin.GetQueuesAsync(timeout.Token))
        {
            listed.Add(queue.Name);
        }

        Assert.Equal(queueCount, listed.Count);
        Assert.Equal(queueCount, listed.Distinct(StringComparer.Ordinal).Count());
        Assert.Equal(expected, listed.ToHashSet(StringComparer.Ordinal));

        var activeQueue = "pagination-100";
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{amqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });
        await using var sender = client.CreateSender(activeQueue);
        await using var receiver = client.CreateReceiver(activeQueue);
        await sender.SendMessageAsync(new ServiceBusMessage("active"), timeout.Token);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
        Assert.NotNull(received);
        Assert.Equal("active", received.Body.ToString());
        await receiver.CompleteMessageAsync(received, timeout.Token);
    }

    [Fact]
    public async Task Topic_subscription_and_rule_feeds_support_empty_and_exactly_full_pages()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var ct = timeout.Token;
        await using var server = await QueueAdministrationServer.StartAsync();
        var admin = CreateAdminClient(server);
        var names = Enumerable.Range(0, 100).Select(i => $"entity-{i:D3}").ToArray();
        var first = names[0];
        await AssertListedAsync(admin.GetTopicsAsync(ct), t => t.Name, []);
        foreach (var name in names)
        {
            await admin.CreateTopicAsync(name, ct);
        }

        await AssertListedAsync(admin.GetTopicsAsync(ct), t => t.Name, names);

        await AssertListedAsync(admin.GetSubscriptionsAsync(first, ct), s => s.SubscriptionName, []);
        foreach (var name in names)
        {
            await admin.CreateSubscriptionAsync(first, name, ct);
        }

        await AssertListedAsync(admin.GetSubscriptionsAsync(first, ct), s => s.SubscriptionName, names);

        await admin.DeleteRuleAsync(first, first, RuleProperties.DefaultRuleName, ct);
        await AssertListedAsync(admin.GetRulesAsync(first, first, ct), r => r.Name, []);
        foreach (var name in names)
        {
            await admin.CreateRuleAsync(first, first, new CreateRuleOptions(name, new TrueRuleFilter()), ct);
        }

        await AssertListedAsync(admin.GetRulesAsync(first, first, ct), r => r.Name, names);

        var missing = await Assert.ThrowsAsync<ServiceBusException>(() => admin.GetRuleAsync(first, first, "missing", ct));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, missing.Reason);
    }

    private static ServiceBusAdministrationClient CreateAdminClient(QueueAdministrationServer server) =>
        new($"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
            });

    private static async Task AssertListedAsync<T>(
        AsyncPageable<T> listing, Func<T, string> name, string[] expected)
        where T : notnull
    {
        var listed = new List<string>();
        var pages = 0;
        await foreach (var page in listing.AsPages())
        {
            Assert.Equal(Math.Min(100, expected.Length - listed.Count), page.Values.Count);
            Assert.Equal(page.Values.Count == 100, page.ContinuationToken is not null);
            listed.AddRange(page.Values.Select(name));
            pages++;
        }

        // The pinned client requests a terminal empty page after every exact multiple.
        Assert.Equal(expected.Length / 100 + 1, pages);
        Assert.Equal(expected, listed.Order(StringComparer.Ordinal));
    }

    private static int GetFreeIpv4Port()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
