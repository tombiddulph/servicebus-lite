using System.Xml.Linq;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class NativeReaderTests
{
    private const string QueueXml = """
        <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
          <MaxDeliveryCount>3</MaxDeliveryCount>
        </QueueDescription>
        """;

    [Fact]
    public async Task Broker_summary_entities_and_message_reads_use_registry_and_shared_store()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml)));
        using var host = new AmqpHost(FreePort(), store);
        var reader = new NativeReader(host, store, TimeProvider.System, configFile: true);

        var before = await reader.GetBrokerAsync(default);
        Assert.False(before.Ready);
        Assert.Equal("in-memory", before.StorageMode);
        Assert.True(before.ConfigFile);
        Assert.Equal(store.SqlOptions.MaxLength, before.MaxSqlLength);
        Assert.Equal(store.SqlOptions.MaxExpressions, before.MaxSqlExpressions);

        host.Start();
        Assert.True((await reader.GetBrokerAsync(default)).Ready);
        var summary = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items);
        Assert.Equal("orders", summary.Id.Name);
        Assert.True(summary.CanEdit);
        Assert.True(summary.CanSend);
        Assert.True(summary.CanReceive);
        Assert.Equal(3, summary.Settings?.MaxDeliveryCount);

        var sender = (IMessageSender)reader;
        var sent = await sender.SendAsync(new(summary.Id, "body"u8.ToArray(), MessageId: "m1", Subject: "subject"), default);
        Assert.Equal("m1", sent.MessageId);
        Assert.True(sent.SequenceNumber > 0);
        var row = Assert.Single((await reader.ListMessagesAsync(new(summary.Id), default)).Items);
        Assert.Equal("m1", row.MessageId);
        Assert.Equal("subject", row.Subject);
        Assert.Equal(DeliveryState.Active, row.State);
        var detail = await reader.GetMessageAsync(row.Key, default);
        Assert.Equal("body"u8.ToArray(), detail.Body.ToArray());
        var counts = await reader.GetCountsAsync(summary.Id with { Name = "ORDERS" }, default);
        Assert.Equal(1, counts.Active);
        Assert.Equal(0, counts.DeadLetter);
    }

    [Fact]
    public async Task Topic_and_subscription_metadata_are_listed_from_the_shared_store()
    {
        using var store = new QueueMetadataStore();
        var topic = TopicMetadataOptionsMapper.FromDescription("events",
            XElement.Parse("""<TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>Active</Status></TopicDescription>"""));
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(topic));
        Assert.Equal(TopicMutationResult.Success, store.TryAddSubscription("events",
            new SubscriptionConfiguration("all", new SubscriptionProperties(false, null, null, null, null, null, null), [])));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);

        var listedTopic = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items);
        Assert.Equal("events", listedTopic.Id.Name);
        Assert.False(listedTopic.ConfigurationOwned);
        Assert.True(listedTopic.CanEdit);
        Assert.True(listedTopic.CanSend);
        Assert.False(listedTopic.CanReceive);
        var subscription = Assert.Single((await reader.ListEntitiesAsync(
            new(EntityKind.Subscription, listedTopic.Id), default)).Items);
        Assert.Equal("all", subscription.Id.Name);
        Assert.Equal("events", subscription.Id.Topic);
        Assert.True(subscription.CanReceive);
        Assert.False(subscription.CanSend);
    }

    [Fact]
    public async Task Receive_session_locks_settles_defers_and_receive_and_delete_commits()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml)));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var sender = (IMessageSender)reader;
        await sender.SendAsync(new(queue, "first"u8.ToArray()), default);
        await sender.SendAsync(new(queue, "second"u8.ToArray()), default);
        using var session = ((IManagementReceiver)reader).CreateSession();

        var received = await session.ReceiveAsync(new(queue, MaxMessages: 2), default);
        Assert.Equal(2, received.Items.Count);
        Assert.All(received.Items, delivery => Assert.NotNull(delivery.Handle));
        Assert.Equal(["first", "second"], received.Items.Select(item => System.Text.Encoding.UTF8.GetString(item.Message.Body.Span)));
        Assert.Equal(2, (await reader.GetCountsAsync(queue, default)).Locked);
        var settled = await session.SettleAsync(new(queue, [.. received.Items.Select(item => item.Handle!.Value)],
            SettlementAction.Complete), default);
        Assert.All(settled, result => Assert.Equal(SettlementOutcome.Succeeded, result.Outcome));
        Assert.Equal(0, (await reader.GetCountsAsync(queue, default)).Locked);
        Assert.True((await session.ReceiveAsync(new(queue), default)).TimedOut);

        await sender.SendAsync(new(queue, "deferred"u8.ToArray()), default);
        var held = Assert.Single((await session.ReceiveAsync(new(queue), default)).Items);
        var deferred = await session.SettleAsync(new(queue, [held.Handle!.Value], SettlementAction.Defer), default);
        Assert.Equal(SettlementOutcome.Succeeded, Assert.Single(deferred).Outcome);
        Assert.True((await session.ReceiveAsync(new(queue), default)).TimedOut);
        var retrieved = Assert.Single((await session.ReceiveDeferredAsync(
            new(queue, [held.Message.Summary.Key.SequenceNumber]), default)).Items);
        Assert.Equal("deferred"u8.ToArray(), retrieved.Message.Body.ToArray());
        var abandoned = await session.SettleAsync(new(queue, [retrieved.Handle!.Value], SettlementAction.Abandon), default);
        Assert.Equal(SettlementOutcome.Succeeded, Assert.Single(abandoned).Outcome);
        Assert.Equal(1, (await reader.GetCountsAsync(queue, default)).Active);
        var redelivered = Assert.Single((await session.ReceiveAsync(new(queue), default)).Items);
        Assert.Equal("deferred"u8.ToArray(), redelivered.Message.Body.ToArray());
        Assert.Equal(SettlementOutcome.Succeeded, Assert.Single(await session.SettleAsync(
            new(queue, [redelivered.Handle!.Value], SettlementAction.Complete), default)).Outcome);
        Assert.Equal(0, (await reader.GetCountsAsync(queue, default)).Active);

        await sender.SendAsync(new(queue, "deleted"u8.ToArray()), default);
        var deleted = Assert.Single((await session.ReceiveAsync(new(queue,
            Mode: DeliveryMode.ReceiveAndDelete, ConfirmDelete: true), default)).Items);
        Assert.Null(deleted.Handle);
        Assert.Equal("deleted"u8.ToArray(), deleted.Message.Body.ToArray());
        Assert.Equal(0, (await reader.GetCountsAsync(queue, default)).Active);
    }

    [Fact]
    public async Task Removal_review_uses_the_injected_clock_and_consumes_confirmation()
    {
        var start = new DateTimeOffset(2030, 5, 6, 7, 8, 9, TimeSpan.Zero);
        var clock = new NativeReaderClock(start);
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml)));
        using var host = new AmqpHost(FreePort(), store, timeProvider: clock);
        host.Start();
        var reader = new NativeReader(host, store, clock, false);
        Assert.Equal(start, (await reader.GetBrokerAsync(default)).StartedAt);
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var sender = (IMessageSender)reader;
        var sent = await sender.SendAsync(new(queue, "remove"u8.ToArray()), default);
        var sequence = sent.SequenceNumber!.Value;

        var removal = ((IMessageRemoval)reader).CreateRemovalSession();
        var review = removal.Preview(new RemovalSelection(queue, Subqueue.Main, [sequence]), default);
        Assert.Equal(start.AddMinutes(2), review.ExpiresAt);
        Assert.Equal([sequence], review.Eligible);
        var removed = removal.Remove(new ConfirmRemoval(review.ReviewId, queue, Subqueue.Main, queue.Name), default);
        Assert.Equal([sequence], removed.Removed);
        Assert.Empty((await reader.ListMessagesAsync(new(queue), default)).Items);

        var second = await sender.SendAsync(new(queue, "later"u8.ToArray()), default);
        var expiring = removal.Preview(new RemovalSelection(queue, Subqueue.Main, [second.SequenceNumber!.Value]), default);
        clock.Now = expiring.ExpiresAt;
        var stale = Assert.Throws<ManagementException>(() => removal.Remove(
            new ConfirmRemoval(expiring.ReviewId, queue, Subqueue.Main, queue.Name), default));
        Assert.Equal(ManagementError.StaleTarget, stale.Error);
        Assert.Equal(clock.Now, (await reader.GetCountsAsync(queue, default)).ObservedAt);
    }

    [Fact]
    public async Task Recreated_queue_invalidates_old_entity_handles_and_durable_store_reports_sqlite()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-native-reader-");
        try
        {
            var path = Path.Combine(directory.FullName, "broker.db");
            EntityId original;
            using (var store = new QueueMetadataStore(path))
            {
                Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml)));
                using var host = new AmqpHost(FreePort(), store);
                host.Start();
                var reader = new NativeReader(host, store, TimeProvider.System, null);
                Assert.Equal("SQLite", (await reader.GetBrokerAsync(default)).StorageMode);
                original = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
                Assert.True(store.TryRemove("orders"));
                Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml)));
                var stale = await Assert.ThrowsAsync<ManagementException>(() =>
                    reader.GetCountsAsync(original, default));
                Assert.Equal(ManagementError.StaleTarget, stale.Error);
                var replacement = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items);
                Assert.NotEqual(original.InstanceId, replacement.Id.InstanceId);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static int FreePort()
    {
        using var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        return ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class NativeReaderClock(DateTimeOffset now) : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = now;

        public override DateTimeOffset GetUtcNow() => Now;
    }
}
