using System.Xml.Linq;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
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
        var port = FreePort();
        using var host = new AmqpHost(port, store);
        var reader = new NativeReader(host, store, TimeProvider.System, configFile: true);

        var before = await reader.GetBrokerAsync(default);
        Assert.False(before.Ready);
        Assert.Equal("in-memory", before.StorageMode);
        Assert.True(before.ConfigFile);
        Assert.Equal(port, before.LocalAmqpPort);
        Assert.Equal(host.StartedAt, before.StartedAt);
        Assert.Equal(store.SqlOptions.MaxLength, before.MaxSqlLength);
        Assert.Equal(store.SqlOptions.MaxExpressions, before.MaxSqlExpressions);

        host.Start();
        var started = await reader.GetBrokerAsync(default);
        Assert.True(started.Ready);
        Assert.Equal(port, started.LocalAmqpPort);
        var summary = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items);
        Assert.Equal("orders", summary.Id.Name);
        Assert.True(summary.CanEdit);
        Assert.True(summary.CanSend);
        Assert.True(summary.CanReceive);
        Assert.Equal(3, summary.Settings?.MaxDeliveryCount);

        var sent = await reader.SendAsync(new(summary.Id, "body"u8.ToArray(), MessageId: "m1", Subject: "subject"), default);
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

        var withoutInline = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items);
        Assert.Null(withoutInline.Counts);
        var withInline = Assert.Single((await reader.ListEntitiesAsync(
            new(EntityKind.Queue, IncludeCounts: true), default)).Items);
        Assert.NotNull(withInline.Counts);
        Assert.Equal(1, withInline.Counts.Active);
        Assert.Equal(0, withInline.Counts.DeadLetter);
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
        Assert.Empty((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items);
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
        await reader.SendAsync(new(queue, "first"u8.ToArray()), default);
        await reader.SendAsync(new(queue, "second"u8.ToArray()), default);
        using var session = reader.CreateSession();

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

        await reader.SendAsync(new(queue, "deferred"u8.ToArray()), default);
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

        await reader.SendAsync(new(queue, "deleted"u8.ToArray()), default);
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
        var sent = await reader.SendAsync(new(queue, "remove"u8.ToArray()), default);
        var sequence = sent.SequenceNumber!.Value;

        var removal = reader.CreateRemovalSession();
        var review = removal.Preview(new RemovalSelection(queue, Subqueue.Main, [sequence]), default);
        Assert.Equal(start.AddMinutes(2), review.ExpiresAt);
        Assert.Equal([sequence], review.Eligible);
        var removed = removal.Remove(new ConfirmRemoval(review.ReviewId, queue, Subqueue.Main, queue.Name), default);
        Assert.Equal([sequence], removed.Removed);
        Assert.Empty((await reader.ListMessagesAsync(new(queue), default)).Items);

        var second = await reader.SendAsync(new(queue, "later"u8.ToArray()), default);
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

    [Fact]
    public async Task Topic_send_preview_scheduled_cancel_and_forwarding_use_live_routing()
    {
        using var store = new QueueMetadataStore();
        var topic = new TopicConfiguration("events", new TopicProperties(null, null, null),
        [
            new SubscriptionConfiguration("all",
                new SubscriptionProperties(false, null, null, null, null, null, null), []),
            new SubscriptionConfiguration("west",
                new SubscriptionProperties(false, null, null, null, null, null, null),
                [new RuleConfiguration("west", new SqlRuleFilter("region = 'west'"), "SET routed = 'yes'")],
                CreateDefaultRuleWhenEmpty: false)
        ]);
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(topic)));
        Assert.True(store.TryAdd(new QueueMetadata("incoming", """
            <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
              <ForwardTo>events</ForwardTo>
            </QueueDescription>
            """)));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);
        var topicId = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items).Id;
        var subscriptions = (await reader.ListEntitiesAsync(new(EntityKind.Subscription, topicId), default)).Items;
        var all = subscriptions.Single(item => item.Id.Name == "all").Id;
        var west = subscriptions.Single(item => item.Id.Name == "west").Id;
        var properties = new Dictionary<string, PropertyValue> { ["region"] = new("string", "west") };
        var draft = new SendRequest(topicId, "draft"u8.ToArray(), properties);

        var preview = reader.Preview(draft, default);
        Assert.Equal(2, preview.Subscriptions.Count);
        Assert.Equal(1, preview.Subscriptions.Single(item => item.Name == "all").Copies);
        var westPreview = preview.Subscriptions.Single(item => item.Name == "west");
        Assert.Equal(1, westPreview.Copies);
        var change = Assert.Single(Assert.Single(westPreview.Rules).Changes);
        Assert.Equal("routed", change.Name);
        Assert.Null(change.Before);
        Assert.Equal("yes", change.After.Value);

        var sent = await reader.SendAsync(draft with { Body = "hello"u8.ToArray(), MessageId = "t1" }, default);
        Assert.Null(sent.SequenceNumber);
        Assert.Equal("t1", sent.MessageId);
        Assert.Equal("t1", Assert.Single((await reader.ListMessagesAsync(new(all), default)).Items).MessageId);
        var westRow = Assert.Single((await reader.ListMessagesAsync(new(west), default)).Items);
        Assert.Equal("yes", (await reader.GetMessageAsync(westRow.Key, default))
            .ApplicationProperties["routed"].Value);
        Assert.Equal(0, (await reader.GetCountsAsync(topicId, default)).Scheduled);

        var due = DateTimeOffset.FromUnixTimeMilliseconds(
            DateTimeOffset.UtcNow.AddMinutes(5).ToUnixTimeMilliseconds());
        var scheduled = await reader.SendAsync(
            draft with { Body = "later"u8.ToArray(), MessageId = "t2", ScheduledFor = due }, default);
        Assert.True(scheduled.SequenceNumber > 0);
        var pending = Assert.Single((await reader.ListMessagesAsync(new(topicId), default)).Items);
        Assert.Equal(scheduled.SequenceNumber, pending.Key.SequenceNumber);
        Assert.Equal(due, pending.ScheduledFor);
        Assert.Equal(1, (await reader.GetCountsAsync(topicId, default)).Scheduled);
        Assert.Single((await reader.ListMessagesAsync(new(west), default)).Items);
        await reader.CancelAsync(pending.Key, default);
        var missing = await Assert.ThrowsAsync<ManagementException>(() => reader.CancelAsync(pending.Key, default));
        Assert.Equal(ManagementError.NotFound, missing.Error);

        var incoming = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var rejected = await Assert.ThrowsAsync<ManagementException>(() => reader.SendAsync(
            new(incoming, "later"u8.ToArray(), ScheduledFor: due), default));
        Assert.Equal(ManagementError.InvalidRequest, rejected.Error);
        Assert.Equal("Scheduling messages on a forwarding queue is not supported.", rejected.Message);
        Assert.Equal(0, (await reader.GetCountsAsync(topicId, default)).Scheduled);
        var forwarded = await reader.SendAsync(
            new(incoming, "forward"u8.ToArray(), properties, MessageId: "f1"), default);
        Assert.Equal("f1", forwarded.MessageId);
        Assert.Equal("f1", Assert.Single((await reader.ListMessagesAsync(new(all), default)).Items,
            item => item.MessageId == "f1").MessageId);
        Assert.Equal("yes", (await reader.GetMessageAsync(
            Assert.Single((await reader.ListMessagesAsync(new(west), default)).Items,
                item => item.MessageId == "f1").Key, default)).ApplicationProperties["routed"].Value);
    }

    [Fact]
    public async Task Single_and_bulk_dead_letter_redrive_follow_reviewed_confirmations()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml)));
        Assert.True(store.TryAdd(new QueueMetadata("bulkorders", QueueXml)));
        var topic = new TopicConfiguration("events", new TopicProperties(null, null, null),
        [
            new SubscriptionConfiguration("west",
                new SubscriptionProperties(false, null, null, null, null, null, null),
                [
                    new RuleConfiguration("first", new SqlRuleFilter("1=1"), "SET routed = 'first'"),
                    new RuleConfiguration("second", new SqlRuleFilter("1=1"), "SET routed = 'second'")
                ],
                CreateDefaultRuleWhenEmpty: false)
        ]);
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(topic)));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);
        var queues = (await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items;
        var orders = queues.Single(item => item.Id.Name == "orders").Id;
        var bulkOrders = queues.Single(item => item.Id.Name == "bulkorders").Id;
        var topicId = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items).Id;
        var sub = Assert.Single((await reader.ListEntitiesAsync(
            new(EntityKind.Subscription, topicId), default)).Items).Id;

        await reader.SendAsync(new(orders, "old"u8.ToArray()), default);
        await DeadLetterOneAsync(reader, orders);
        var dead = Assert.Single((await reader.ListMessagesAsync(new(orders, Subqueue.DeadLetter), default)).Items);
        var queueReplay = new RedriveRequest(dead.Key, new SendRequest(orders, "new"u8.ToArray()), orders.Name);
        var moved = await reader.RedriveAsync(queueReplay, default);
        Assert.True(moved.SequenceNumber > dead.Key.SequenceNumber);
        var active = Assert.Single((await reader.ListMessagesAsync(new(orders), default)).Items);
        Assert.Equal(moved.SequenceNumber, active.Key.SequenceNumber);
        Assert.Equal(moved.MessageId, active.MessageId);
        Assert.Equal("new"u8.ToArray(), (await reader.GetMessageAsync(active.Key, default)).Body.ToArray());
        await Assert.ThrowsAsync<ManagementException>(() => reader.RedriveAsync(queueReplay, default));
        Assert.Empty((await reader.ListMessagesAsync(new(orders, Subqueue.DeadLetter), default)).Items);

        await reader.SendAsync(new(bulkOrders, "bulk"u8.ToArray()), default);
        await DeadLetterOneAsync(reader, bulkOrders);
        var bulkSession = reader.CreateRemovalSession();
        var bulkSource = Assert.Single((await reader.ListMessagesAsync(
            new(bulkOrders, Subqueue.DeadLetter), default)).Items).Key;
        var bulkReview = bulkSession.PreviewRedrive(
            new(bulkOrders, Subqueue.DeadLetter, [bulkSource.SequenceNumber]), default);
        Assert.Equal(bulkOrders, bulkReview.Destination);
        Assert.Equal(1, Assert.Single(bulkReview.Items).Copies["bulkorders"]);
        var bulkResults = bulkSession.Redrive(
            new(bulkReview.ReviewId, bulkOrders, Subqueue.DeadLetter, bulkOrders.Name), default);
        var bulkResult = Assert.Single(bulkResults);
        Assert.Equal(RedriveOutcome.Committed, bulkResult.Outcome);
        Assert.Equal(bulkSource.SequenceNumber + 1, bulkResult.NewSequenceNumber);
        Assert.Empty((await reader.ListMessagesAsync(new(bulkOrders, Subqueue.DeadLetter), default)).Items);
        Assert.Single((await reader.ListMessagesAsync(new(bulkOrders), default)).Items);

        await reader.SendAsync(new(topicId, "seed"u8.ToArray(),
            new Dictionary<string, PropertyValue> { ["region"] = new("string", "west") }, MessageId: "m1"), default);
        using (var receiver = reader.CreateSession())
        {
            var received = await receiver.ReceiveAsync(new(sub, MaxMessages: 2), default);
            Assert.Equal(2, received.Items.Count);
            var deadLettered = await receiver.SettleAsync(new(sub, [.. received.Items.Select(item => item.Handle!.Value)],
                SettlementAction.DeadLetter, Reason: "Test"), default);
            Assert.All(deadLettered, result => Assert.Equal(SettlementOutcome.Succeeded, result.Outcome));
        }

        var session = reader.CreateRemovalSession();
        var review = session.PreviewRedrive(new(sub, Subqueue.DeadLetter, [1, 2]), default);
        Assert.Equal(topicId, review.Destination);
        Assert.All(review.Items, item => Assert.Equal(2, item.Copies["events/Subscriptions/west"]));
        using var stop = new CancellationTokenSource();
        var results = session.Redrive(new(review.ReviewId, sub, Subqueue.DeadLetter, sub.Name), stop.Token,
            _ => stop.Cancel());
        Assert.Equal([RedriveOutcome.Committed, RedriveOutcome.Cancelled], results.Select(result => result.Outcome));
        Assert.Throws<ManagementException>(() =>
            session.Redrive(new(review.ReviewId, sub, Subqueue.DeadLetter, sub.Name), default));
        Assert.Equal(2, (await reader.GetCountsAsync(sub, default)).Active);
        var remaining = Assert.Single((await reader.ListMessagesAsync(new(sub, Subqueue.DeadLetter), default)).Items);
        Assert.Equal(2, remaining.Key.SequenceNumber);
        var actions = new List<string?>();
        foreach (var row in (await reader.ListMessagesAsync(new(sub), default)).Items)
        {
            actions.Add((await reader.GetMessageAsync(row.Key, default)).ApplicationProperties["routed"].Value);
        }

        Assert.Equal(["first", "second"], actions);

        var deadDetail = await reader.GetMessageAsync(remaining.Key, default);
        var singleReplay = await reader.RedriveAsync(new RedriveRequest(remaining.Key,
            new SendRequest(topicId, deadDetail.Body, deadDetail.ApplicationProperties), sub.Name), default);
        Assert.Null(singleReplay.SequenceNumber);
        Assert.Equal(0, (await reader.GetCountsAsync(sub, default)).DeadLetter);
        var rows = (await reader.ListMessagesAsync(new(sub), default)).Items;
        Assert.Equal(4, rows.Count);
        foreach (var row in rows)
        {
            var detail = await reader.GetMessageAsync(row.Key, default);
            Assert.DoesNotContain("DeadLetterReason", detail.ApplicationProperties.Keys);
            Assert.DoesNotContain("DeadLetterErrorDescription", detail.ApplicationProperties.Keys);
        }
    }

    [Fact]
    public async Task Explorer_interfaces_are_available_on_the_native_reader()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml)));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);

        Assert.IsAssignableFrom<IRedrive>(reader);
        Assert.IsAssignableFrom<IRoutingPreview>(reader);
        Assert.IsAssignableFrom<IActivityReader>(reader);
        Assert.IsAssignableFrom<IActivityCapture>(reader);
        Assert.IsAssignableFrom<IMetricReader>(reader);
        Assert.NotNull(reader.GetMetrics());
        Assert.NotNull(reader.GetActivityStatus());
        reader.SetCapture(false);
        reader.SetBodyCapture(false);
        reader.ClearHistory();
    }

    [Fact]
    public async Task Property_projection_uses_the_encoded_timestamp_precision_after_a_sql_action()
    {
        using var store = new QueueMetadataStore();
        const string action = "SET sys.ScheduledEnqueueTimeUtc = '2026-01-02T03:04:05.1234567Z'; " +
            "SET user.copied = sys.ScheduledEnqueueTimeUtc";
        var topic = new TopicConfiguration("events", new TopicProperties(null, null, null),
        [
            new SubscriptionConfiguration("acted",
                new SubscriptionProperties(false, null, null, null, null, null, null),
                [new RuleConfiguration("copy", new SqlRuleFilter("1=1"), action)], CreateDefaultRuleWhenEmpty: false)
        ]);
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(topic)));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);
        var target = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items).Id;
        var sub = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Subscription, target), default)).Items).Id;
        await reader.SendAsync(new(target, "body"u8.ToArray()), default);
        var page = await reader.ListMessagesAsync(new(sub) { PropertyNames = ["copied"] }, default);
        var row = Assert.Single(page.Items);
        var detail = await reader.GetMessageAsync(row.Key, default);
        Assert.Equal("2026-01-02T03:04:05.1230000Z", detail.ApplicationProperties["copied"].Value);
        Assert.Equal(detail.ApplicationProperties["copied"].Value, row.PropertyValues!["copied"]);
    }

    [Fact]
    public async Task Property_projection_round_trips_only_requested_cells_on_main_and_dead_letter_pages()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("orders", QueueXml)));
        using var host = new AmqpHost(FreePort(), store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, null);
        var orders = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var instance = $"grid-{Guid.NewGuid():N}"[..16];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true, Instance = instance, Reader = reader
        });
        await using var client = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance, Capability = server.Capability
        });
        var body = new byte[128 * 1024];
        var properties = new Dictionary<string, PropertyValue>
        {
            ["note"] = new("string", new string('x', 300)),
            ["empty"] = new("null", null),
            ["private"] = new("string", "not-for-grid")
        };
        var query = new MessageQuery(orders) { PropertyNames = ["note", "empty", "missing"] };
        await reader.SendAsync(new(orders, body, properties), default);
        await reader.SendAsync(new(orders, body), default);
        var page = await client.ListMessagesAsync(query with { Limit = 1 }, default);
        var row = Assert.Single(page.Items);
        Assert.NotNull(page.NextSequence);
        Assert.NotNull(row.PropertyValues);
        Assert.Equal(2, row.PropertyValues.Count);
        Assert.Null(row.PropertyValues["empty"]);
        Assert.Equal(new string('x', 256) + "…", row.PropertyValues["note"]);
        var plain = (await client.ListMessagesAsync(new(orders), default)).Items[0];
        Assert.Null(plain.PropertyValues);
        Assert.Equal(plain.Key, row.Key);
        var detail = await client.GetMessageAsync(row.Key, default);
        Assert.Equal(body, detail.Body.ToArray());
        Assert.Equal(properties["private"], detail.ApplicationProperties["private"]);
        Assert.Equal(properties["note"], detail.ApplicationProperties["note"]);

        await DeadLetterOneAsync(reader, orders);
        var remaining = Assert.Single((await client.ListMessagesAsync(query, default)).Items);
        Assert.Equal(page.NextSequence, remaining.Key.SequenceNumber);
        Assert.Empty(remaining.PropertyValues!);
        var dead = Assert.Single((await client.ListMessagesAsync(query with
        {
            Subqueue = Subqueue.DeadLetter, PropertyNames = ["DeadLetterReason", "empty"]
        }, default)).Items);
        Assert.Equal(row.Key with { Subqueue = Subqueue.DeadLetter }, dead.Key);
        Assert.Equal("Test", dead.PropertyValues!["DeadLetterReason"]);
        Assert.Null(dead.PropertyValues["empty"]);
        var stale = await Assert.ThrowsAsync<ManagementException>(() => client.ListMessagesAsync(
            query with { Entity = orders with { InstanceId = Guid.NewGuid() } }, default));
        Assert.Equal(ManagementError.StaleTarget, stale.Error);
        foreach (var names in new string[][] { ["a", "b", "c", "d"], ["a", "a"], [new string('a', 120), "b"], [" "] })
        {
            var invalid = await Assert.ThrowsAsync<ManagementException>(() => client.ListMessagesAsync(
                query with { PropertyNames = names }, default));
            Assert.Equal(ManagementError.InvalidRequest, invalid.Error);
        }
    }

    private static async Task DeadLetterOneAsync(NativeReader reader, EntityId entity)
    {
        using var receiver = reader.CreateSession();
        var delivery = Assert.Single((await receiver.ReceiveAsync(new(entity), default)).Items);
        var settled = await receiver.SettleAsync(new(entity, [delivery.Handle!.Value], SettlementAction.DeadLetter,
            Reason: "Test"), default);
        Assert.Equal(SettlementOutcome.Succeeded, Assert.Single(settled).Outcome);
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
