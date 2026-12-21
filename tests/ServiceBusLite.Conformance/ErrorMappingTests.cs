using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

/// <summary>
/// Official SDK conformance for broker error mapping: stale and expired locks, missing
/// entities, and oversized messages. Each case asserts the typed
/// <see cref="ServiceBusFailureReason"/> the SDK surfaces, not just that a
/// <see cref="ServiceBusException"/> is thrown.
/// </summary>
public sealed class ErrorMappingTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Settling_with_a_reused_lock_token_fails_with_MessageLockLost()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        await sender.SendMessageAsync(new ServiceBusMessage("settled"), ct);
        var received = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(received);
        await receiver.CompleteMessageAsync(received, ct);

        // The lock token is spent; settling again must surface a lost lock.
        var exception = await Assert.ThrowsAsync<ServiceBusException>(() =>
            receiver.CompleteMessageAsync(received, ct));
        Assert.Equal(ServiceBusFailureReason.MessageLockLost, exception.Reason);
    }

    [Fact]
    public async Task Settling_after_the_lock_expires_fails_with_MessageLockLost()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store, isReady: () => host.IsReady);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = new ServiceBusAdministrationClient(ConnectionString(http.Port));
        await admin.CreateQueueAsync(new CreateQueueOptions("short-lock")
        {
            LockDuration = TimeSpan.FromSeconds(2)
        }, ct);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("short-lock");
        await using var receiver = client.CreateReceiver("short-lock");
        await sender.SendMessageAsync(new ServiceBusMessage("expires"), ct);
        var received = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(received);

        var untilExpiry = received.LockedUntil - DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(500);
        if (untilExpiry > TimeSpan.Zero)
            await Task.Delay(untilExpiry, ct);

        var exception = await Assert.ThrowsAsync<ServiceBusException>(() =>
            receiver.CompleteMessageAsync(received, ct));
        Assert.Equal(ServiceBusFailureReason.MessageLockLost, exception.Reason);
    }

    [Fact]
    public async Task Receiving_from_a_missing_queue_fails_with_MessagingEntityNotFound()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var client = CreateClient(port);
        await using var receiver = client.CreateReceiver("does-not-exist");

        var exception = await Assert.ThrowsAsync<ServiceBusException>(() =>
            receiver.ReceiveMessageAsync(CallTimeout));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, exception.Reason);
    }

    [Fact]
    public async Task Sending_an_oversized_message_fails_with_MessageSizeExceeded()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");

        // The broker advertises a 256 KiB message limit; exceed it by a margin.
        var oversized = new ServiceBusMessage(new byte[257 * 1024]);
        var exception = await Assert.ThrowsAsync<ServiceBusException>(() =>
            sender.SendMessageAsync(oversized));
        Assert.Equal(ServiceBusFailureReason.MessageSizeExceeded, exception.Reason);
    }

    private static ServiceBusClient CreateClient(int port) =>
        new(ConnectionString(port), new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout }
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
