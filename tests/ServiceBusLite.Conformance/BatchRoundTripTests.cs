using System.Net;
using System.Net.Sockets;
using Amqp;
using Amqp.Framing;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Native.Codec;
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

        Assert.Equal(["first body", "a different body", "last body"], received.Select(message => message.Body.ToString()));
        Assert.Equal([1, 2, 3], received.Select(message => (int)message.ApplicationProperties["sequence"]!));
        Assert.Equal(["alpha", "beta", "gamma"], received.Select(message => (string)message.ApplicationProperties["kind"]!));
        foreach (var message in received)
        {
            await receiver.CompleteMessageAsync(message, timeout.Token);
        }
    }

    [Fact]
    public async Task SendsAndReceivesLargePayloadBatchWithinTheSizeLimit()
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
        byte[][] bodies =
        [
            [.. Enumerable.Range(0, 100 * 1024).Select(index => (byte)(index % 239))],
            [.. Enumerable.Range(0, 100 * 1024).Select(index => (byte)(index % 241))]
        ];
        for (var index = 0; index < bodies.Length; index++)
        {
            var message = new ServiceBusMessage(bodies[index]) { MessageId = $"large-{index}" };
            message.ApplicationProperties["index"] = index;
            Assert.True(batch.TryAddMessage(message));
        }

        await sender.SendMessagesAsync(batch, timeout.Token);
        var received = await receiver.ReceiveMessagesAsync(batch.Count, TimeSpan.FromSeconds(5), timeout.Token);

        Assert.Equal(2, received.Count);
        Assert.Equal(["large-0", "large-1"], received.Select(message => message.MessageId));
        for (var index = 0; index < bodies.Length; index++)
        {
            Assert.Equal(bodies[index], received[index].Body.ToMemory().ToArray());
            Assert.Equal(index, received[index].ApplicationProperties["index"]);
            await receiver.CompleteMessageAsync(received[index], timeout.Token);
        }
    }

    [Fact]
    public void RejectsMalformedBatchMessageEncoding()
    {
        using var batch = new Message(new List<Data> { new() { Binary = [0x00] } })
        {
            Format = AmqpMessageCodec.BatchedMessageFormat
        };
        var encoded = batch.Encode();
        var payload = encoded.Buffer.AsSpan(encoded.Offset, encoded.Length).ToArray();

        Assert.Throws<InvalidDataException>(() => AmqpMessageCodec.DecodeBatch(payload));
    }

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
