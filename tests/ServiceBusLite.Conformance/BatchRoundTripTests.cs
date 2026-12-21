using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Amqp;
using Amqp.Framing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class BatchRoundTripTests
{
    [Fact]
    public async Task SendsBatchAsIndividualMessagesInOrderWithApplicationProperties()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();

        await using var client = new ServiceBusClient(ConnectionString(port), new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
        });
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var batch = await sender.CreateMessageBatchAsync(timeout.Token);
        foreach (var (body, sequence, kind) in new[]
        {
            ("first body", 1, "alpha"),
            ("a different body", 2, "beta"),
            ("last body", 3, "gamma")
        })
        {
            var message = new ServiceBusMessage(body);
            message.ApplicationProperties["sequence"] = sequence;
            message.ApplicationProperties["kind"] = kind;
            Assert.True(batch.TryAddMessage(message));
        }

        await sender.SendMessagesAsync(batch, timeout.Token);
        var received = await receiver.ReceiveMessagesAsync(batch.Count, TimeSpan.FromSeconds(5), timeout.Token);

        Assert.Equal(new[] { "first body", "a different body", "last body" }, received.Select(message => message.Body.ToString()));
        Assert.Equal(new[] { 1, 2, 3 }, received.Select(message => (int)message.ApplicationProperties["sequence"]!));
        Assert.Equal(new[] { "alpha", "beta", "gamma" }, received.Select(message => (string)message.ApplicationProperties["kind"]!));
        foreach (var message in received)
            await receiver.CompleteMessageAsync(message, timeout.Token);
    }

    [Fact]
    public void RejectsMalformedBatchMessageEncoding()
    {
        var batch = new Message(new List<Data> { new() { Binary = [0x00] } })
        {
            Format = 0x80013700
        };

        Assert.Throws<InvalidDataException>(() => BatchDecoder.Decode(batch));
    }

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
