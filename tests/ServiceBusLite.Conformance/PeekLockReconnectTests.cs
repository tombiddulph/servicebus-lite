using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class PeekLockReconnectTests
{
    [Fact]
    public async Task Official_sdk_redelivers_peek_locked_message_after_client_disconnect_and_expiry()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var amqpPort = GetFreeIpv4Port();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(amqpPort, store);
        await using var http = await QueueAdministrationServer.StartAsync(store, timeout.Token);
        host.Start();

        const string queue = "reconnect";
        var admin = new ServiceBusAdministrationClient(
            $"Endpoint=sb://127.0.0.1:{http.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
            });
        await admin.CreateQueueAsync(new CreateQueueOptions(queue) { LockDuration = TimeSpan.FromSeconds(2) }, timeout.Token);

        long sequenceNumber;
        DateTimeOffset lockedUntil;
        await using (var client = CreateClient(amqpPort))
        await using (var sender = client.CreateSender(queue))
        await using (var receiver = client.CreateReceiver(queue))
        {
            await sender.SendMessageAsync(new ServiceBusMessage("reconnect"), timeout.Token);
            var firstDelivery = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
            Assert.NotNull(firstDelivery);
            sequenceNumber = firstDelivery.SequenceNumber;
            lockedUntil = firstDelivery.LockedUntil;
        }

        var remainingLock = lockedUntil - DateTimeOffset.UtcNow;
        if (remainingLock > TimeSpan.Zero)
        {
            await Task.Delay(remainingLock, timeout.Token);
        }

        await Task.Delay(TimeSpan.FromMilliseconds(100), timeout.Token);

        await using var replacementClient = CreateClient(amqpPort);
        await using var replacementReceiver = replacementClient.CreateReceiver(queue);
        var redelivery = await replacementReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
        Assert.NotNull(redelivery);
        Assert.Equal(sequenceNumber, redelivery.SequenceNumber);
        Assert.Equal(2, redelivery.DeliveryCount);
        Assert.Equal("reconnect", redelivery.Body.ToString());
        await replacementReceiver.CompleteMessageAsync(redelivery, timeout.Token);
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int GetFreeIpv4Port()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
