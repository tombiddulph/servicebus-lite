using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using Amqp;
using Amqp.Sasl;
using Azure.Messaging.ServiceBus;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class CompetingConsumerTests
{
    [Fact]
    public async Task Competing_receivers_get_unique_messages_and_settle_independently()
    {
        int port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var firstReceiver = client.CreateReceiver("orders");
        await using var secondReceiver = client.CreateReceiver("orders");

        await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "message-1" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage("second") { MessageId = "message-2" }, ct);

        ServiceBusReceivedMessage?[] pair = await Task.WhenAll(
            firstReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct),
            secondReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct));

        Assert.All(pair, message => Assert.NotNull(message));
        var first = pair[0]!;
        var second = pair[1]!;
        Assert.NotEqual(first.MessageId, second.MessageId);
        Assert.NotEqual(first.LockToken, second.LockToken);

        await Task.WhenAll(
            firstReceiver.CompleteMessageAsync(first, ct),
            secondReceiver.AbandonMessageAsync(second, cancellationToken: ct));

        ServiceBusReceivedMessage? redelivered =
            await firstReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(redelivered);
        Assert.Equal(second.MessageId, redelivered.MessageId);
        Assert.Equal(2, redelivered.DeliveryCount);
        Assert.NotEqual(second.LockToken, redelivered.LockToken);

        await firstReceiver.CompleteMessageAsync(redelivered, ct);
        Assert.Null(await secondReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct));
    }

    [Fact]
    public async Task Stalled_receiver_with_exhausted_credit_does_not_block_another_client()
    {
        int port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        var wait = TimeSpan.FromSeconds(5);
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var active = client.CreateReceiver("orders");
        var factory = new ConnectionFactory { SASL = { Profile = SaslProfile.Anonymous } };
        var connection = await factory.CreateAsync(new Address($"amqp://127.0.0.1:{port}"), ct);
        try
        {
            var stalled = new ReceiverLink(new Session(connection), "stalled", "orders");
            stalled.SetCredit(1, autoRestore: false);

            await sender.SendMessageAsync(new ServiceBusMessage("held") { MessageId = "held" }, ct);
            using var held = await stalled.ReceiveAsync(wait).WaitAsync(ct);
            Assert.NotNull(held);
            Assert.Equal("held", held.Properties.GetMessageId());

            // Leave the delivery unsettled and the link open with no remaining credit.
            string[] expected = ["next-1", "next-2", "next-3"];
            foreach (string id in expected)
            {
                await sender.SendMessageAsync(new ServiceBusMessage(id) { MessageId = id }, ct);
            }

            foreach (string id in expected)
            {
                var received = await active.ReceiveMessageAsync(wait, ct);
                Assert.NotNull(received);
                Assert.Equal(id, received.MessageId);
                await active.CompleteMessageAsync(received, ct);
            }

            stalled.Accept(held);
        }
        finally
        {
            await connection.CloseAsync(wait);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(4)]
    public async Task Processor_dispatches_concurrently_and_completes_each_delivery(int prefetchCount)
    {
        int port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        CancellationToken ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        var arrived = Channel.CreateUnbounded<string>();
        var settled = Channel.CreateUnbounded<string>();
        var releaseHandlers = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var errors = new ConcurrentQueue<Exception>();

        await using var processor = client.CreateProcessor("orders", new ServiceBusProcessorOptions
        {
            AutoCompleteMessages = false,
            MaxConcurrentCalls = 2,
            PrefetchCount = prefetchCount
        });
        processor.ProcessMessageAsync += async args =>
        {
            string id = args.Message.MessageId;
            await arrived.Writer.WriteAsync(id, ct);
            await releaseHandlers.Task.WaitAsync(ct);
            await args.CompleteMessageAsync(args.Message, ct);
            await settled.Writer.WriteAsync(id, ct);
        };
        processor.ProcessErrorAsync += args =>
        {
            errors.Enqueue(args.Exception);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(ct);
        try
        {
            await sender.SendMessageAsync(new ServiceBusMessage("processor-1") { MessageId = "processor-1" }, ct);
            await sender.SendMessageAsync(new ServiceBusMessage("processor-2") { MessageId = "processor-2" }, ct);

            string first = await arrived.Reader.ReadAsync(ct);
            string second = await arrived.Reader.ReadAsync(ct);
            Assert.NotEqual(first, second);

            releaseHandlers.TrySetResult();
            string[] completed =
            [
                await settled.Reader.ReadAsync(ct),
                await settled.Reader.ReadAsync(ct)
            ];
            Assert.Equal(new[] { first, second }.Order(), completed.Order());
        }
        finally
        {
            releaseHandlers.TrySetResult();
            using var stopTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await processor.StopProcessingAsync(stopTimeout.Token);
        }

        Assert.Empty(errors);
        await using var receiver = client.CreateReceiver("orders");
        Assert.Null(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct));
    }

    private static ServiceBusClient CreateClient(int port) => new(ConnectionString(port), new ServiceBusClientOptions
    {
        RetryOptions = new ServiceBusRetryOptions
        {
            MaxRetries = 0,
            TryTimeout = TimeSpan.FromSeconds(10)
        }
    });

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
