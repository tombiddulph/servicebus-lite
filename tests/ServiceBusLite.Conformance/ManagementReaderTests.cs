using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class ManagementReaderTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Explorer_observes_live_messages_without_consuming_or_retargeting(bool durable)
    {
        var directory = Directory.CreateTempSubdirectory("sbl-reader-");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        try
        {
            using var store = new QueueMetadataStore(durable ? Path.Combine(directory.FullName, "broker.db") : null);
            var config = ConfigJsonParser.Parse(await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json"), ct));
            store.SeedQueues(config, _ => { });
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            int port = ((IPEndPoint)listener.LocalEndpoint).Port;
            using var host = new AmqpHost(port, store);
            var reader = host.CreateManagementReader();
            Assert.False((await reader.GetBrokerAsync(ct)).Ready);
            listener.Stop();
            host.Start();
            Assert.True((await reader.GetBrokerAsync(ct)).Ready);
            await using var client = new ServiceBusClient(
                $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
                new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0 } });
            var orders = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), ct)).Items);
            Assert.True(orders.CanEdit);
            Assert.Equal(3, orders.Settings?.MaxDeliveryCount);
            var queue = orders.Id;
            var bytes = new byte[] { 0, 255, 1 };
            var message = new ServiceBusMessage(bytes)
            {
                MessageId = "order-97",
                CorrelationId = "test",
                Subject = "created",
                ContentType = "application/octet-stream",
                ApplicationProperties = { ["region"] = "west", ["number"] = 9_007_199_254_740_993L }
            };
            await using (var sender = client.CreateSender("orders"))
            {
                await sender.SendMessageAsync(message, ct);
            }

            var row = Assert.Single((await reader.ListMessagesAsync(new(queue), ct)).Items);
            Assert.Equal(message.MessageId, row.MessageId);
            Assert.Equal(message.CorrelationId, row.CorrelationId);
            Assert.Equal(message.Subject, row.Subject);
            Assert.Equal(message.ContentType, row.ContentType);
            Assert.NotNull(row.ExpiresAt);
            var key = row.Key;
            var detail = await reader.GetMessageAsync(key, ct);
            Assert.Equal(bytes, detail.Body.ToArray());
            Assert.Equal("9007199254740993", detail.ApplicationProperties["number"].Value);
            Assert.Equal(1, (await reader.GetCountsAsync(queue with { Name = "ORDERS" }, ct)).Active);
            await using (var receiver = client.CreateReceiver("orders"))
            {
                var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                Assert.NotNull(received);
                Assert.Equal(1, received.DeliveryCount);
                var locked = await reader.GetMessageAsync(key, ct);
                Assert.Equal(DeliveryState.Locked, locked.Summary.State);
                Assert.NotNull(locked.Summary.LockedUntil);
                Assert.DoesNotContain(received.LockToken, JsonSerializer.Serialize(locked), StringComparison.OrdinalIgnoreCase);
                var observing = Task.Run(() => ObserveUntilRemoved(key, ManagementError.NotFound), ct);
                await receiver.DeadLetterMessageAsync(received, "Rejected", "Invalid order", ct);
                await observing;
            }
            Assert.Equal(1, (await reader.GetCountsAsync(queue, ct)).DeadLetter);
            var failed = Assert.Single((await reader.ListMessagesAsync(new(queue, Subqueue.DeadLetter), ct)).Items);
            var dead = await reader.GetMessageAsync(failed.Key, ct);
            Assert.Equal("Rejected", dead.Summary.DeadLetterReason);
            Assert.Equal("Invalid order", dead.DeadLetterDescription);

            var topic = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), ct)).Items);
            Assert.True(topic.ConfigurationOwned);
            Assert.False(topic.CanReceive);
            var query = new EntityQuery(EntityKind.Subscription, topic.Id, Limit: 1);
            var page = await reader.ListEntitiesAsync(query, ct);
            var all = Assert.Single(page.Items).Id;
            Assert.Equal("all", all.Name);
            var west = Assert.Single((await reader.ListEntitiesAsync(query with { Continuation = page.Continuation }, ct)).Items);
            Assert.False(west.CanEdit);
            Assert.Equal("west", west.Id.Name);
            await using var publisher = client.CreateSender("events");
            var scheduled = await publisher.ScheduleMessageAsync(new ServiceBusMessage("later"), DateTimeOffset.UtcNow.AddMinutes(2), ct);
            var pending = Assert.Single((await reader.ListMessagesAsync(new(topic.Id), ct)).Items);
            Assert.Equal(scheduled, pending.Key.SequenceNumber);
            Assert.NotNull(pending.ScheduledFor);
            Assert.Equal(0, (await reader.GetCountsAsync(all, ct)).Active);
            await publisher.CancelScheduledMessageAsync(scheduled, ct);
            await publisher.SendMessageAsync(message, ct);
            Assert.Equal(0, (await reader.GetCountsAsync(topic.Id, ct)).Scheduled);
            Assert.Equal(1, (await reader.GetCountsAsync(all, ct)).Active);
            var routed = Assert.Single((await reader.ListMessagesAsync(new(west.Id), ct)).Items);
            Assert.Equal("yes", (await reader.GetMessageAsync(routed.Key, ct)).ApplicationProperties["routed"].Value);

            var metadata = store.Get("orders")!;
            var racing = Task.Run(() => ObserveUntilRemoved(failed.Key, ManagementError.StaleTarget), ct);
            Assert.True(store.TryRemove("orders"));
            Assert.True(store.TryAdd(metadata));
            await racing;
            await using (var sender = client.CreateSender("orders"))
            {
                await sender.SendMessageAsync(new ServiceBusMessage("replacement"), ct);
            }

            var replacement = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), ct)).Items);
            Assert.NotEqual(queue.InstanceId, replacement.Id.InstanceId);
            Assert.Equal(key.SequenceNumber, Assert.Single((await reader.ListMessagesAsync(new(replacement.Id), ct)).Items).Key.SequenceNumber);
            var stale = await Assert.ThrowsAsync<ManagementException>(() => reader.GetMessageAsync(key, ct));
            Assert.Equal(ManagementError.StaleTarget, stale.Error);

            async Task ObserveUntilRemoved(MessageKey selected, ManagementError expected)
            {
                var error = await Assert.ThrowsAsync<ManagementException>(async () =>
                {
                    while (true)
                    {
                        Assert.Equal(bytes, (await reader.GetMessageAsync(selected, ct)).Body.ToArray());
                        await Task.Yield();
                    }
                });
                Assert.Equal(expected, error.Error);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }
}
