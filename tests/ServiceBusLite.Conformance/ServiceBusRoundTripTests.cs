using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class ServiceBusRoundTripTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task SendsReceivesCompletesAndLeavesQueueEmpty()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();

        var connectionString =
            $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
        await using var client = new ServiceBusClient(connectionString, new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions
            {
                MaxRetries = 0,
                TryTimeout = CallTimeout
            }
        });
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var body = Guid.NewGuid().ToString("N");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await sender.SendMessageAsync(new ServiceBusMessage(body), timeout.Token);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);

        Assert.NotNull(received);
        Assert.Equal(body, received.Body.ToString());

        Assert.False(string.IsNullOrEmpty(received.LockToken));
        await receiver.CompleteMessageAsync(received, timeout.Token);
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), timeout.Token));
    }

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
