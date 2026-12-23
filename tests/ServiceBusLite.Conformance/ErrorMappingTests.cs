using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using Amqp;
using Amqp.Sasl;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

/// <summary>
/// Official SDK conformance for broker error mapping: stale and expired locks, missing
/// entities, oversized messages, and busy storage. Each case asserts the typed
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
        {
            await Task.Delay(untilExpiry, ct);
        }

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

    [Fact]
    public async Task Oversized_frame_is_rejected_without_stopping_the_listener()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(CallTimeout);
        var ct = timeout.Token;
        using var peer = new TcpClient();
        await peer.ConnectAsync(IPAddress.Loopback, port, ct);
        using var stream = peer.GetStream();

        byte[] protocolHeader = [(byte)'A', (byte)'M', (byte)'Q', (byte)'P', 3, 1, 0, 0];
        await stream.WriteAsync(protocolHeader, ct);
        var serverHeader = new byte[protocolHeader.Length];
        await stream.ReadExactlyAsync(serverHeader, ct);
        Assert.Equal(protocolHeader, serverHeader);
        await ReadNegotiationFrameAsync(stream, ct);
        using var saslInit = Microsoft.Azure.Amqp.Framing.Frame.EncodeCommand(
            Microsoft.Azure.Amqp.Framing.FrameType.Sasl, 0,
            new Microsoft.Azure.Amqp.Sasl.SaslInit { Mechanism = "ANONYMOUS" }, 0);
        await stream.WriteAsync(saslInit.Buffer.AsMemory(saslInit.Offset, saslInit.Length), ct);
        await ReadNegotiationFrameAsync(stream, ct);

        // A JavaScript peer must be able to finish reading SASL without also
        // receiving the entire AMQP handshake in the same TCP read.
        Assert.False(peer.Client.Poll(TimeSpan.FromMilliseconds(150), SelectMode.SelectRead));
        protocolHeader[4] = 0;
        await stream.WriteAsync(protocolHeader, ct);
        using var open = Microsoft.Azure.Amqp.Framing.Frame.EncodeCommand(
            Microsoft.Azure.Amqp.Framing.FrameType.Amqp, 0,
            new Microsoft.Azure.Amqp.Framing.Open { ContainerId = "oversized-frame-probe" }, 0);
        await stream.WriteAsync(open.Buffer.AsMemory(open.Offset, open.Length), ct);
        await stream.ReadExactlyAsync(serverHeader, ct);
        Assert.Equal(protocolHeader, serverHeader);
        await ReadNegotiationFrameAsync(stream, ct);

        // A frame over the transport limit is rejected before its body is read.
        var frameSize = new byte[sizeof(uint)];
        BinaryPrimitives.WriteUInt32BigEndian(frameSize, 256 * 1024 + 1);
        await stream.WriteAsync(frameSize, ct);
        await stream.CopyToAsync(Stream.Null, ct);

        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("listener still available"), ct);
    }

    [Fact]
    public async Task Broker_rejects_an_oversized_delivery_without_storing_it()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(CallTimeout);
        var ct = timeout.Token;
        var factory = new ConnectionFactory();
        factory.SASL.Profile = SaslProfile.Anonymous;
        var connection = await factory.CreateAsync(new Address($"amqp://127.0.0.1:{port}"), ct);
        try
        {
            var session = new Session(connection);
            var sender = new SenderLink(session, "size-check", "orders");
            using var message = new Message(new byte[257 * 1024]);
            var error = await Assert.ThrowsAsync<AmqpException>(() => sender.SendAsync(message, CallTimeout));
            Assert.Equal("amqp:link:message-size-exceeded", error.Error.Condition.ToString());
        }
        finally
        {
            await connection.CloseAsync(CallTimeout);
        }

        await using var client = CreateClient(port);
        await using var receiver = client.CreateReceiver("orders");
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: ct));
    }

    [Fact]
    public async Task Dead_lettering_a_message_already_in_the_dead_letter_queue_is_not_allowed()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(CallTimeout);
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await using var deadLetters = client.CreateReceiver("orders", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        await sender.SendMessageAsync(new ServiceBusMessage("dead-letter"), ct);
        var message = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(message);
        await receiver.DeadLetterMessageAsync(message, cancellationToken: ct);
        var deadLetter = await deadLetters.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(deadLetter);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            deadLetters.DeadLetterMessageAsync(deadLetter, cancellationToken: ct));
        Assert.Contains("cannot be settled", error.Message);
        await deadLetters.CompleteMessageAsync(deadLetter, ct);
        Assert.Null(await deadLetters.PeekMessageAsync(cancellationToken: ct));

        await using var deadLetterSender = client.CreateSender("orders/$DeadLetterQueue");
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            deadLetterSender.ScheduleMessageAsync(new ServiceBusMessage("invalid"), DateTimeOffset.UtcNow.AddMinutes(1), ct));
    }

    [Fact]
    public async Task Sending_with_busy_storage_fails_with_ServiceBusy_and_can_be_retried()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            using var store = new QueueMetadataStore(path);
            Assert.True(store.TryAdd(new QueueMetadata("orders", "<QueueDescription />")));
            var port = GetFreeLoopbackPort();
            using var host = new AmqpHost(port, store);
            host.Start();
            await using var client = CreateClient(port);
            await using var sender = client.CreateSender("orders");
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;

            using var database = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Pooling = false
            }.ToString());
            database.Open();
            using (var writeLock = database.BeginTransaction(deferred: false))
            {
                var exception = await Assert.ThrowsAsync<ServiceBusException>(() =>
                    sender.SendMessageAsync(new ServiceBusMessage("failed"), ct));
                Assert.Equal(ServiceBusFailureReason.ServiceBusy, exception.Reason);
                Assert.True(exception.IsTransient);
            }

            await sender.SendMessageAsync(new ServiceBusMessage("retry"), ct);
            await using var receiver = client.CreateReceiver("orders");
            var message = await receiver.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(message);
            Assert.Equal("retry", message.Body.ToString());
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static async Task ReadNegotiationFrameAsync(Stream stream, CancellationToken ct)
    {
        var sizeBytes = new byte[sizeof(int)];
        await stream.ReadExactlyAsync(sizeBytes, ct);
        var frameSize = BinaryPrimitives.ReadInt32BigEndian(sizeBytes);
        Assert.InRange(frameSize, 8, 4096);
        await stream.ReadExactlyAsync(new byte[frameSize - sizeBytes.Length], ct);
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
