using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class AmqpDeferredMessageTests
{
    [Fact]
    public async Task Deferred_message_can_be_retrieved_by_sequence_and_completed()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        await sender.SendMessageAsync(new ServiceBusMessage("deferred"), ct);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        var sequenceNumber = received.SequenceNumber;
        await receiver.DeferMessageAsync(received, cancellationToken: ct);

        var deferred = await receiver.ReceiveDeferredMessageAsync(sequenceNumber, ct);
        Assert.NotNull(deferred);
        Assert.Equal(sequenceNumber, deferred.SequenceNumber);
        Assert.Equal("deferred", deferred.Body.ToString());
        await receiver.CompleteMessageAsync(deferred, ct);

        await Assert.ThrowsAsync<ServiceBusException>(() =>
            receiver.ReceiveDeferredMessageAsync(sequenceNumber, ct));
    }

    [Fact]
    public async Task Receive_deferred_returns_an_error_for_an_absent_sequence()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var client = CreateClient(port);
        await using var receiver = client.CreateReceiver("orders");

        var exception = await Assert.ThrowsAsync<ServiceBusException>(() =>
            receiver.ReceiveDeferredMessageAsync(long.MaxValue));
        Assert.Equal(ServiceBusFailureReason.MessageNotFound, exception.Reason);
    }

    [Fact]
    public async Task Receive_and_delete_removes_a_retrieved_deferred_message()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var peekLockReceiver = client.CreateReceiver("orders");
        await using var receiveAndDeleteReceiver = client.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete
        });

        await sender.SendMessageAsync(new ServiceBusMessage("deleted after retrieval"), ct);
        var received = await peekLockReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        await peekLockReceiver.DeferMessageAsync(received, cancellationToken: ct);

        var deferred = await receiveAndDeleteReceiver.ReceiveDeferredMessageAsync(received.SequenceNumber, ct);
        Assert.NotNull(deferred);
        Assert.Equal("deleted after retrieval", deferred.Body.ToString());
        await Assert.ThrowsAsync<ServiceBusException>(() =>
            receiveAndDeleteReceiver.ReceiveDeferredMessageAsync(received.SequenceNumber, ct));
    }

    [Fact]
    public async Task Receive_multiple_deferred_messages_is_atomic_when_one_sequence_is_missing()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        await sender.SendMessagesAsync([
            new ServiceBusMessage("first"),
            new ServiceBusMessage("second")
        ]);
        var received = await receiver.ReceiveMessagesAsync(2, TimeSpan.FromSeconds(5));
        Assert.Equal(2, received.Count);
        foreach (var message in received)
        {
            await receiver.DeferMessageAsync(message);
        }

        var exception = await Assert.ThrowsAsync<ServiceBusException>(() =>
            receiver.ReceiveDeferredMessagesAsync([received[0].SequenceNumber, long.MaxValue]));
        Assert.Equal(ServiceBusFailureReason.MessageNotFound, exception.Reason);

        var deferred = await receiver.ReceiveDeferredMessagesAsync(
            [received[1].SequenceNumber, received[0].SequenceNumber]);
        Assert.Equal(2, deferred.Count);
        Assert.Equal(["second", "first"], deferred.Select(message => message.Body.ToString()));
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
