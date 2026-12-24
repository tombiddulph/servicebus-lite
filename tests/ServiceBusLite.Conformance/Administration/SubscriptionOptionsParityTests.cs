using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class SubscriptionOptionsParityTests
{
    [Fact]
    public async Task Subscription_options_round_trip_create_get_and_update()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        await using var server = await QueueAdministrationServer.StartAsync(store, ct);
        var admin = CreateAdminClient(server.Port);

        await admin.CreateTopicAsync("events", ct);
        var created = (await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("events", "workers")
        {
            UserMetadata = "owner=team-a",
            EnableBatchedOperations = false,
            EnableDeadLetteringOnFilterEvaluationExceptions = false,
        }, ct)).Value;

        Assert.Equal("owner=team-a", created.UserMetadata);
        Assert.False(created.EnableBatchedOperations);
        Assert.False(created.EnableDeadLetteringOnFilterEvaluationExceptions);

        var fetched = (await admin.GetSubscriptionAsync("events", "workers", ct)).Value;
        Assert.Equal("owner=team-a", fetched.UserMetadata);
        Assert.False(fetched.EnableBatchedOperations);
        Assert.False(fetched.EnableDeadLetteringOnFilterEvaluationExceptions);

        fetched.UserMetadata = "owner=team-b";
        fetched.EnableBatchedOperations = true;
        fetched.EnableDeadLetteringOnFilterEvaluationExceptions = true;
        var updated = (await admin.UpdateSubscriptionAsync(fetched, ct)).Value;

        Assert.Equal("owner=team-b", updated.UserMetadata);
        Assert.True(updated.EnableBatchedOperations);
        Assert.True(updated.EnableDeadLetteringOnFilterEvaluationExceptions);

        var afterUpdate = (await admin.GetSubscriptionAsync("events", "workers", ct)).Value;
        Assert.Equal("owner=team-b", afterUpdate.UserMetadata);
        Assert.True(afterUpdate.EnableBatchedOperations);
        Assert.True(afterUpdate.EnableDeadLetteringOnFilterEvaluationExceptions);
    }

    [Fact]
    public async Task Subscription_options_survive_sqlite_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-sub-options-");
        var databasePath = Path.Combine(directory.FullName, "broker.db");
        try
        {
            using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
            {
                using var store = new QueueMetadataStore(databasePath);
                await using var server = await QueueAdministrationServer.StartAsync(store, timeout.Token);
                var admin = CreateAdminClient(server.Port);

                await admin.CreateTopicAsync("events", timeout.Token);
                await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("events", "workers")
                {
                    UserMetadata = "persisted-metadata",
                    EnableBatchedOperations = false,
                    EnableDeadLetteringOnFilterEvaluationExceptions = false,
                }, timeout.Token);
            }

            using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30)))
            {
                using var store = new QueueMetadataStore(databasePath);
                await using var server = await QueueAdministrationServer.StartAsync(store, timeout.Token);
                var admin = CreateAdminClient(server.Port);

                var fetched = (await admin.GetSubscriptionAsync("events", "workers", timeout.Token)).Value;
                Assert.Equal("persisted-metadata", fetched.UserMetadata);
                Assert.False(fetched.EnableBatchedOperations);
                Assert.False(fetched.EnableDeadLetteringOnFilterEvaluationExceptions);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Transfer_dead_letter_receivers_return_empty_for_existing_entities_and_not_found_for_missing_parents()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var http = await QueueAdministrationServer.StartAsync(store, ct);
        var admin = CreateAdminClient(http.Port);

        await admin.CreateQueueAsync("orders", ct);
        await admin.CreateTopicAsync("events", ct);
        await admin.CreateSubscriptionAsync("events", "workers", ct);
        await using var client = CreateClient(port);

        var transferOptions = new ServiceBusReceiverOptions { SubQueue = SubQueue.TransferDeadLetter };
        await using (var queueTransfer = client.CreateReceiver("orders", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.TransferDeadLetter
        }))
        {
            Assert.Null(await queueTransfer.PeekMessageAsync(cancellationToken: ct));
            Assert.Null(await queueTransfer.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        }

        await using (var subscriptionTransfer = client.CreateReceiver("events", "workers", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.TransferDeadLetter
        }))
        {
            Assert.Null(await subscriptionTransfer.PeekMessageAsync(cancellationToken: ct));
            Assert.Null(await subscriptionTransfer.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
        }

        await using (var missingQueueTransfer = client.CreateReceiver("missing-orders", transferOptions))
        {
            var error = await Assert.ThrowsAsync<ServiceBusException>(() =>
                missingQueueTransfer.PeekMessageAsync(cancellationToken: ct));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, error.Reason);
        }

        await using (var missingQueueReceive = client.CreateReceiver("missing-orders", new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.TransferDeadLetter
        }))
        {
            var error = await Assert.ThrowsAsync<ServiceBusException>(() =>
                missingQueueReceive.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, error.Reason);
        }

        await using (var missingSubscriptionTransfer = client.CreateReceiver("missing-events", "workers", transferOptions))
        {
            var error = await Assert.ThrowsAsync<ServiceBusException>(() =>
                missingSubscriptionTransfer.ReceiveMessageAsync(TimeSpan.FromMilliseconds(300), ct));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, error.Reason);
        }

        await using (var transferSender = client.CreateSender("orders/$Transfer/$DeadLetterQueue"))
        {
            var error = await Assert.ThrowsAsync<ServiceBusException>(() =>
                transferSender.SendMessageAsync(new ServiceBusMessage("blocked"), ct));
            Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, error.Reason);
        }
    }

    private static ServiceBusAdministrationClient CreateAdminClient(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusAdministrationClientOptions
        {
            Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
        });

    private static ServiceBusClient CreateClient(int port) => new(
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions
        {
            RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
        });

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
