using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class QueuePaginationTests
{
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

        var admin = new ServiceBusAdministrationClient(
            $"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
            });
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

    private static int GetFreeIpv4Port()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
