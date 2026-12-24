using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class SettlementPropertiesModifyTests
{
    [Fact]
    public async Task Abandon_properties_to_modify_adds_overwrites_and_removes_application_properties()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        await sender.SendMessageAsync(new ServiceBusMessage("abandon-modify")
        {
            ApplicationProperties =
            {
                ["existing"] = "old",
                ["removed"] = "gone",
            }
        }, ct);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);

        await receiver.AbandonMessageAsync(received, new Dictionary<string, object>
        {
            ["existing"] = "updated",
            ["added"] = 42,
            ["removed"] = null!,
        }, ct);

        var redelivered = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(redelivered);
        Assert.Equal("abandon-modify", redelivered.Body.ToString());
        Assert.Equal("updated", redelivered.ApplicationProperties["existing"]);
        Assert.Equal(42, redelivered.ApplicationProperties["added"]);
        Assert.False(redelivered.ApplicationProperties.ContainsKey("removed"));
        await receiver.CompleteMessageAsync(redelivered, ct);
    }

    [Fact]
    public async Task Defer_properties_to_modify_survive_receive_deferred()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        await sender.SendMessageAsync(new ServiceBusMessage("defer-modify")
        {
            ApplicationProperties = { ["existing"] = "old" }
        }, ct);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);

        await receiver.DeferMessageAsync(received, new Dictionary<string, object>
        {
            ["existing"] = "updated",
            ["added"] = "new",
        }, ct);

        var deferred = await receiver.ReceiveDeferredMessageAsync(received.SequenceNumber, ct);
        Assert.NotNull(deferred);
        Assert.Equal("defer-modify", deferred.Body.ToString());
        Assert.Equal("updated", deferred.ApplicationProperties["existing"]);
        Assert.Equal("new", deferred.ApplicationProperties["added"]);
        await receiver.CompleteMessageAsync(deferred, ct);
    }

    [Fact]
    public async Task Dead_letter_properties_to_modify_survive_with_reason_and_description()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await using var deadLetters = client.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter,
        });

        await sender.SendMessageAsync(new ServiceBusMessage("dead-modify")
        {
            ApplicationProperties =
            {
                ["existing"] = "old",
                ["removed"] = "gone",
            }
        }, ct);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);

        await receiver.DeadLetterMessageAsync(
            received,
            new Dictionary<string, object>
            {
                ["existing"] = "updated",
                ["added"] = "new",
                ["removed"] = null!,
            },
            "custom-reason",
            "custom-description",
            ct);

        var dead = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(dead);
        Assert.Equal("dead-modify", dead.Body.ToString());
        Assert.Equal("custom-reason", dead.DeadLetterReason);
        Assert.Equal("custom-description", dead.DeadLetterErrorDescription);
        Assert.Equal("updated", dead.ApplicationProperties["existing"]);
        Assert.Equal("new", dead.ApplicationProperties["added"]);
        Assert.False(dead.ApplicationProperties.ContainsKey("removed"));
        await deadLetters.CompleteMessageAsync(dead, ct);
    }

    [Fact]
    public async Task Modified_properties_survive_sqlite_restart()
    {
        var directory = Directory.CreateTempSubdirectory("servicebus-lite-settlement-");
        try
        {
            var databasePath = Path.Combine(directory.FullName, "queues.db");
            const string abandonedQueue = "persisted-abandon";
            const string deferredQueue = "persisted-defer";
            const string deadLetterQueue = "persisted-deadletter";
            long deferredSequence;

            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(databasePath);
                Assert.True(store.TryAdd(new QueueMetadata(abandonedQueue, AmqpHost.DefaultQueueXml)));
                Assert.True(store.TryAdd(new QueueMetadata(deferredQueue, AmqpHost.DefaultQueueXml)));
                Assert.True(store.TryAdd(new QueueMetadata(deadLetterQueue, AmqpHost.DefaultQueueXml)));
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = CreateClient(port);

                await using (var sender = client.CreateSender(abandonedQueue))
                await using (var receiver = client.CreateReceiver(abandonedQueue))
                {
                    await sender.SendMessageAsync(new ServiceBusMessage("abandon-restart")
                    {
                        ApplicationProperties = { ["existing"] = "old" }
                    }, timeout.Token);
                    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                    Assert.NotNull(received);
                    await receiver.AbandonMessageAsync(received, new Dictionary<string, object>
                    {
                        ["existing"] = "persisted",
                        ["added"] = "new",
                    }, timeout.Token);
                }

                await using (var sender = client.CreateSender(deferredQueue))
                await using (var receiver = client.CreateReceiver(deferredQueue))
                {
                    await sender.SendMessageAsync(new ServiceBusMessage("defer-restart")
                    {
                        ApplicationProperties = { ["existing"] = "old" }
                    }, timeout.Token);
                    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                    Assert.NotNull(received);
                    deferredSequence = received.SequenceNumber;
                    await receiver.DeferMessageAsync(received, new Dictionary<string, object>
                    {
                        ["existing"] = "deferred",
                        ["added"] = "new",
                    }, timeout.Token);
                }

                await using (var sender = client.CreateSender(deadLetterQueue))
                await using (var receiver = client.CreateReceiver(deadLetterQueue))
                {
                    await sender.SendMessageAsync(new ServiceBusMessage("deadletter-restart")
                    {
                        ApplicationProperties =
                        {
                            ["existing"] = "old",
                            ["removed"] = "gone",
                        }
                    }, timeout.Token);
                    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                    Assert.NotNull(received);
                    await receiver.DeadLetterMessageAsync(
                        received,
                        new Dictionary<string, object>
                        {
                            ["existing"] = "dead",
                            ["added"] = "new",
                            ["removed"] = null!,
                        },
                        "persisted-reason",
                        "persisted-description",
                        timeout.Token);
                }
            }

            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var port = GetFreeLoopbackPort();
                using var store = new QueueMetadataStore(databasePath);
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var client = CreateClient(port);

                await using (var receiver = client.CreateReceiver(abandonedQueue))
                {
                    var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                    Assert.NotNull(received);
                    Assert.Equal("abandon-restart", received.Body.ToString());
                    Assert.Equal("persisted", received.ApplicationProperties["existing"]);
                    Assert.Equal("new", received.ApplicationProperties["added"]);
                    await receiver.CompleteMessageAsync(received, timeout.Token);
                }

                await using (var receiver = client.CreateReceiver(deferredQueue))
                {
                    var deferred = await receiver.ReceiveDeferredMessageAsync(deferredSequence, timeout.Token);
                    Assert.NotNull(deferred);
                    Assert.Equal("defer-restart", deferred.Body.ToString());
                    Assert.Equal("deferred", deferred.ApplicationProperties["existing"]);
                    Assert.Equal("new", deferred.ApplicationProperties["added"]);
                    await receiver.CompleteMessageAsync(deferred, timeout.Token);
                }

                await using (var deadLetters = client.CreateReceiver(deadLetterQueue, new ServiceBusReceiverOptions
                {
                    SubQueue = SubQueue.DeadLetter,
                }))
                {
                    var dead = await deadLetters.ReceiveMessageAsync(TimeSpan.FromSeconds(5), timeout.Token);
                    Assert.NotNull(dead);
                    Assert.Equal("deadletter-restart", dead.Body.ToString());
                    Assert.Equal("persisted-reason", dead.DeadLetterReason);
                    Assert.Equal("persisted-description", dead.DeadLetterErrorDescription);
                    Assert.Equal("dead", dead.ApplicationProperties["existing"]);
                    Assert.Equal("new", dead.ApplicationProperties["added"]);
                    Assert.False(dead.ApplicationProperties.ContainsKey("removed"));
                    await deadLetters.CompleteMessageAsync(dead, timeout.Token);
                }
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Time_to_live_round_trips_without_drift()
    {
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        var ttl = TimeSpan.FromMinutes(15);
        await sender.SendMessageAsync(new ServiceBusMessage("ttl") { TimeToLive = ttl }, ct);
        var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        Assert.Equal(ttl, received.TimeToLive);
        Assert.Equal(ttl, received.ExpiresAt - received.EnqueuedTime);
        await receiver.CompleteMessageAsync(received, ct);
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
