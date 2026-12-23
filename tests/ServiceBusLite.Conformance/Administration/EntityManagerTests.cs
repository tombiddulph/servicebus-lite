using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Xml.Linq;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class EntityManagerTests
{
    private static readonly EntityTarget Queue = new(EntityKind.Queue, "orders");
    private static readonly EntityTarget Topic = new(EntityKind.Topic, "events");
    private static readonly EntityTarget Subscription = new(EntityKind.Subscription, "all", "events");

    [Fact]
    public async Task Changes_reach_sdk_and_live_deliveries_and_survive_sqlite_restart()
    {
        var work = Directory.CreateTempSubdirectory("sbl-entities-");
        var path = Path.Combine(work.FullName, "test.db");
        try
        {
            EntitySnapshot queue, topic, subscription;
            using (var store = new QueueMetadataStore(path))
            {
                using var listener = new TcpListener(IPAddress.Loopback, 0);
                listener.Start();
                var port = ((IPEndPoint)listener.LocalEndpoint).Port;
                using var host = new AmqpHost(port, store);
                listener.Stop();
                host.Start();
                var reader = host.CreateManagementReader();
                await using var server = await QueueAdministrationServer.StartAsync(store);
                var admin = new ServiceBusAdministrationClient(Connection(server.Port));
                await using var client = new ServiceBusClient(Connection(port));
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var ct = timeout.Token;
                var manager = new EntityManager(store);
                queue = await manager.CreateAsync(new(Queue, new(TimeSpan.FromHours(1), 4)), ct);
                topic = await manager.CreateAsync(new(Topic), ct);
                subscription = await manager.CreateAsync(new(Subscription, new(null, 5), topic.Version), ct);
                await Reject(ManagementError.StaleTarget, () => manager.DeleteAsync(new(Topic, topic.Version, "events"), ct));

                await using var direct = client.CreateSender("orders");
                await using var orders = client.CreateReceiver("orders");
                await direct.SendMessageAsync(new ServiceBusMessage("first"), ct);
                var locked = await orders.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                Assert.NotNull(locked);
                var id = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), ct)).Items).Id;
                var before = Assert.Single((await reader.ListMessagesAsync(new(id), ct)).Items);
                Assert.NotNull(before.LockedUntil);
                queue = await manager.UpdateAsync(new(Queue, queue.Version,
                    new(TimeSpan.FromMinutes(3), LockDuration: TimeSpan.FromSeconds(40), DeadLetterOnExpiration: true)), ct);
                var settings = (await admin.GetQueueAsync("orders", ct)).Value;
                Assert.Equal(4, settings.MaxDeliveryCount);
                Assert.Equal(TimeSpan.FromSeconds(40), settings.LockDuration);
                Assert.True(settings.DeadLetteringOnMessageExpiration);
                Assert.Equal(TimeSpan.FromMinutes(3), settings.DefaultMessageTimeToLive);
                await direct.SendMessageAsync(new ServiceBusMessage("second"), ct);
                var messages = (await reader.ListMessagesAsync(new(id), ct)).Items;
                Assert.Equal(before.ExpiresAt, messages[0].ExpiresAt);
                Assert.Equal(before.LockedUntil, messages[0].LockedUntil);
                Assert.Equal(TimeSpan.FromMinutes(3), messages[1].ExpiresAt - messages[1].EnqueuedAt);
                await orders.CompleteMessageAsync(locked, ct);

                subscription = await manager.UpdateAsync(new(Subscription, subscription.Version, new(null, 7)), ct);
                topic = await manager.GetAsync(Topic, ct);
                topic = await manager.UpdateAsync(new(Topic, topic.Version, new(TimeSpan.FromMinutes(2))), ct);
                Assert.Equal(TimeSpan.FromMinutes(2), (await admin.GetTopicAsync("events", ct)).Value.DefaultMessageTimeToLive);
                Assert.Equal(7, (await admin.GetSubscriptionAsync("events", "all", ct)).Value.MaxDeliveryCount);
                Assert.Equal("$Default", (await admin.GetRuleAsync("events", "all", "$Default", ct)).Value.Name);
                await using var sender = client.CreateSender("events");
                await using var receiver = client.CreateReceiver("events", "all");
                await sender.SendMessageAsync(new ServiceBusMessage("routed"), ct);
                var delivery = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                Assert.NotNull(delivery);
                Assert.Equal("routed", delivery.Body.ToString());
                await receiver.CompleteMessageAsync(delivery, ct);

                subscription = await manager.GetAsync(Subscription, ct);
                var rules = new RuleManager(store);
                var updated = await rules.UpdateAsync(new(Subscription, subscription.Version,
                    new("$Default", "1=1", "SET user.Route = 'updated'")), ct);
                await Reject(ManagementError.StaleTarget, () =>
                    manager.DeleteAsync(new(Subscription, subscription.Version, "all"), ct));
                await sender.SendMessageAsync(new ServiceBusMessage("changed"), ct);
                var routed = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
                Assert.NotNull(routed);
                Assert.Equal("updated", routed.ApplicationProperties["Route"]);
                await receiver.CompleteMessageAsync(routed, ct);
                await admin.DeleteRuleAsync("events", "all", "$Default", ct);
                await Reject(ManagementError.StaleTarget, () =>
                    manager.DeleteAsync(new(Subscription, updated.Version, "all"), ct));
                subscription = await manager.GetAsync(Subscription, ct);
                subscription = await manager.UpdateAsync(new(Subscription, subscription.Version,
                    new(null, DeadLetterOnExpiration: true)), ct);
                settings.MaxDeliveryCount = 6;
                await admin.UpdateQueueAsync(settings, ct);
                await Reject(ManagementError.StaleTarget, () => manager.DeleteAsync(new(Queue, queue.Version, "orders"), ct));
                queue = await manager.GetAsync(Queue, ct);
            }
            using (var store = new QueueMetadataStore(path))
            {
                var manager = new EntityManager(store);
                var reopened = await manager.GetAsync(Queue, default);
                Assert.Equal(queue.Settings, reopened.Settings);
                Assert.NotEqual(queue.Version, reopened.Version);
                Assert.Equal(topic.Settings, (await manager.GetAsync(Topic, default)).Settings);
                var child = await manager.GetAsync(Subscription, default);
                Assert.Equal(subscription.Settings, child.Settings);
                var stored = await new RuleManager(store).GetAsync(Subscription, default);
                Assert.Empty(stored.Rules);
                Assert.False(stored.ImplicitMatchAll);
                await manager.DeleteAsync(new(Subscription, child.Version, "all"), default);
                topic = await manager.GetAsync(Topic, default);
                await manager.DeleteAsync(new(Topic, topic.Version, "events"), default);
                await manager.DeleteAsync(new(Queue, reopened.Version, "orders"), default);
            }
            using var empty = new QueueMetadataStore(path);
            Assert.Empty(empty.GetTopics());
            Assert.Empty(empty.GetAll());
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Statuses_are_case_sensitive_and_limited_to_operations_available_on_each_kind()
    {
        using var store = new QueueMetadataStore();
        var manager = new EntityManager(store);
        var queue = await manager.CreateAsync(new(Queue), default);
        var topic = await manager.CreateAsync(new(Topic), default);
        var subscription = await manager.CreateAsync(new(Subscription, ParentVersion: topic.Version), default);
        Assert.Equal("Active", queue.Settings.Status);
        Assert.Equal("Active", topic.Settings.Status);
        Assert.Equal("Active", subscription.Settings.Status);

        foreach (var invalid in new[] { "active", "DISABLED", "SystemOnly", "", "Active " })
        {
            await Reject(ManagementError.InvalidRequest, () =>
                manager.UpdateAsync(new(Queue, queue.Version, new(Status: invalid)), default));
        }

        foreach (var status in new[] { "SendDisabled", "ReceiveDisabled", "Disabled", "Active" })
        {
            queue = await manager.UpdateAsync(new(Queue, queue.Version, new(Status: status)), default);
            Assert.Equal(status, queue.Settings.Status);
        }
        queue = await manager.UpdateAsync(new(Queue, queue.Version, new(Status: "Disabled")), default);
        queue = await manager.UpdateAsync(new(Queue, queue.Version, new(null, 8)), default);
        Assert.Equal("Disabled", queue.Settings.Status);
        Assert.Equal(8, queue.Settings.MaxDeliveryCount);

        topic = await manager.GetAsync(Topic, default);
        await Reject(ManagementError.InvalidRequest, () =>
            manager.UpdateAsync(new(Topic, topic.Version, new(Status: "ReceiveDisabled")), default));
        Assert.Equal(topic, await manager.GetAsync(Topic, default));
        foreach (var status in new[] { "Disabled", "SendDisabled", "Active" })
        {
            topic = await manager.UpdateAsync(new(Topic, topic.Version, new(Status: status)), default);
            Assert.Equal(status, topic.Settings.Status);
        }

        subscription = await manager.GetAsync(Subscription, default);
        await Reject(ManagementError.InvalidRequest, () =>
            manager.UpdateAsync(new(Subscription, subscription.Version, new(Status: "SendDisabled")), default));
        Assert.Equal(subscription.Version, (await manager.GetAsync(Subscription, default)).Version);
        foreach (var status in new[] { "Disabled", "ReceiveDisabled", "Active" })
        {
            subscription = await manager.UpdateAsync(new(Subscription, subscription.Version, new(Status: status)), default);
            Assert.Equal(status, subscription.Settings.Status);
        }

        await Reject(ManagementError.InvalidRequest, () =>
            manager.CreateAsync(new(new(EntityKind.Queue, "bad"), new(Status: "receiveDisabled")), default));
        await Reject(ManagementError.NotFound, () => manager.GetAsync(new(EntityKind.Queue, "bad"), default));
        await Reject(ManagementError.InvalidRequest, () =>
            manager.CreateAsync(new(Topic with { Name = "bad-topic" }, new(Status: "ReceiveDisabled")), default));
        await Reject(ManagementError.NotFound, () => manager.GetAsync(Topic with { Name = "bad-topic" }, default));
        topic = await manager.GetAsync(Topic, default);
        await Reject(ManagementError.InvalidRequest, () =>
            manager.CreateAsync(new(Subscription with { Name = "bad-sub" }, new(Status: "SendDisabled"), topic.Version), default));
        await Reject(ManagementError.NotFound, () =>
            manager.GetAsync(Subscription with { Name = "bad-sub" }, default));
    }

    [Fact]
    public async Task Statuses_persist_across_reopen_and_admin_reads_while_omitted_status_is_preserved()
    {
        var work = Directory.CreateTempSubdirectory("sbl-status-");
        var path = Path.Combine(work.FullName, "test.db");
        try
        {
            EntitySnapshot queue, topic, subscription;
            using (var store = new QueueMetadataStore(path))
            {
                var manager = new EntityManager(store);
                queue = await manager.CreateAsync(new(Queue, new(Status: "Disabled")), default);
                topic = await manager.CreateAsync(new(Topic, new(Status: "SendDisabled")), default);
                subscription = await manager.CreateAsync(new(Subscription, new(Status: "ReceiveDisabled"), topic.Version), default);
                queue = await manager.UpdateAsync(new(Queue, queue.Version, new(null, 6)), default);
                Assert.Equal("Disabled", queue.Settings.Status);
                topic = await manager.GetAsync(Topic, default);
                topic = await manager.UpdateAsync(new(Topic, topic.Version, new(TimeSpan.FromMinutes(4))), default);
                Assert.Equal("SendDisabled", topic.Settings.Status);
                subscription = await manager.GetAsync(Subscription, default);
                subscription = await manager.UpdateAsync(new(Subscription, subscription.Version, new(null, 3)), default);
                Assert.Equal("ReceiveDisabled", subscription.Settings.Status);

                await using var server = await QueueAdministrationServer.StartAsync(store);
                var admin = new ServiceBusAdministrationClient(Connection(server.Port));
                Assert.Equal(EntityStatus.Disabled, (await admin.GetQueueAsync("orders", default)).Value.Status);
                Assert.Equal(EntityStatus.SendDisabled, (await admin.GetTopicAsync("events", default)).Value.Status);
                Assert.Equal(EntityStatus.ReceiveDisabled, (await admin.GetSubscriptionAsync("events", "all", default)).Value.Status);
            }
            using (var store = new QueueMetadataStore(path))
            {
                var manager = new EntityManager(store);
                var reopenedQueue = await manager.GetAsync(Queue, default);
                var reopenedTopic = await manager.GetAsync(Topic, default);
                var reopenedSubscription = await manager.GetAsync(Subscription, default);
                Assert.Equal("Disabled", reopenedQueue.Settings.Status);
                Assert.Equal("SendDisabled", reopenedTopic.Settings.Status);
                Assert.Equal("ReceiveDisabled", reopenedSubscription.Settings.Status);
                Assert.NotEqual(queue.Version, reopenedQueue.Version);
                Assert.NotEqual(topic.Version, reopenedTopic.Version);
                Assert.NotEqual(subscription.Version, reopenedSubscription.Version);
            }
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    [Fact]
    public void Management_contract_carries_status_in_views_and_edits()
    {
        var settings = new EntitySettings(MaxDeliveryCount: 5, Status: "SendDisabled");
        var json = JsonSerializer.SerializeToElement(settings, JsonSerializerOptions.Web);
        Assert.Equal("SendDisabled", json.GetProperty("status").GetString());
        Assert.Equal(settings, json.Deserialize<EntitySettings>(JsonSerializerOptions.Web));
    }

    [Fact]
    public async Task Rule_commands_share_sdk_limits_confirm_deletion_and_preserve_the_previous_version_on_failure()
    {
        using var store = new QueueMetadataStore(sqlOptions: new Broker.Filters.SqlOptions { MaxExpressions = 2 });
        var manager = new EntityManager(store);
        var parent = await manager.CreateAsync(new(Topic), default);
        var child = await manager.CreateAsync(new(Subscription, ParentVersion: parent.Version), default);
        var rules = new RuleManager(store);
        await Reject(ManagementError.InvalidRequest, () =>
            rules.UpdateAsync(new(Subscription, child.Version, new("$Default", "a = 1 AND b = 2")), default));
        await Reject(ManagementError.InvalidRequest, () =>
            rules.DeleteAsync(new(Subscription, child.Version, "$Default", "$default"), default));
        Assert.Equal("1=1", Assert.Single((await rules.GetAsync(Subscription, default)).Rules).SqlFilter);
        var set = await rules.DeleteAsync(new(Subscription, child.Version, "$Default", "$Default"), default);
        Assert.Empty(set.Rules);
        var properties = new Dictionary<string, PropertyValue> { ["region"] = new("string", "west") };
        set = await rules.CreateAsync(new(Subscription, set.Version,
            new("west", Correlation: new(ApplicationProperties: properties))), default);
        await using var server = await QueueAdministrationServer.StartAsync(store);
        var admin = new ServiceBusAdministrationClient(Connection(server.Port));
        var stored = (await admin.GetRuleAsync("events", "all", "west")).Value;
        Assert.Equal("west", Assert.IsType<CorrelationRuleFilter>(stored.Filter).ApplicationProperties["region"]);
        await Reject(ManagementError.InvalidRequest, () =>
            rules.CreateAsync(new(Subscription, set.Version, new("WEST", "1=1")), default));
        set = await rules.UpdateAsync(new(Subscription, set.Version, new("west", "region = 'east'")), default);
        Assert.Equal("region = 'east'", Assert.Single(set.Rules).SqlFilter);
        var review = await manager.GetAsync(Subscription, default);
        Assert.Equal(set.Version, review.Version);
        Assert.Equal(set.Rules, review.Rules);
        Assert.Equal("region = 'east'", Assert.IsType<SqlRuleFilter>(
            (await admin.GetRuleAsync("events", "all", "west")).Value.Filter).SqlExpression);
        await manager.UpdateAsync(new(Subscription, set.Version, new(MaxDeliveryCount: 4)), default);
        await Reject(ManagementError.StaleTarget, () =>
            rules.DeleteAsync(new(Subscription, set.Version, "west", "west"), default));
    }

    [Fact]
    public async Task Busy_storage_returns_a_safe_error_and_preserves_metadata_and_version()
    {
        using var store = new QueueMetadataStore();
        var manager = new EntityManager(store);
        var topic = await manager.CreateAsync(new(Topic), default);
        store.UpdateLiveTopic = (_, _) => throw new Microsoft.Data.Sqlite.SqliteException("private path", 5);
        var error = await Assert.ThrowsAsync<ManagementException>(() =>
            manager.UpdateAsync(new(Topic, topic.Version, new(TimeSpan.FromHours(2))), default));
        Assert.Equal(ManagementError.Busy, error.Error);
        Assert.DoesNotContain("private path", error.Message);
        Assert.Equal(topic, await manager.GetAsync(Topic, default));
    }

    [Fact]
    public async Task Versions_prevent_concurrent_updates_and_stale_deletes_even_after_identical_recreation()
    {
        using var store = new QueueMetadataStore();
        var manager = new EntityManager(store);
        var queue = await manager.CreateAsync(new(Queue), default);
        async Task<ManagementError?> Edit()
        {
            try
            {
                await new EntityManager(store).UpdateAsync(new(Queue, queue.Version, new(null, 10)), default);
                return null;
            }
            catch (ManagementException ex) { return ex.Error; }
        }
        var results = await Task.WhenAll(Task.Run(Edit), Task.Run(Edit));
        Assert.Single(results, error => error is null);
        Assert.Single(results, error => error == ManagementError.StaleTarget);
        var updated = await manager.GetAsync(Queue, default);
        await Reject(ManagementError.InvalidRequest, () => manager.DeleteAsync(new(Queue, updated.Version, "ORDERS"), default));
        var original = store.Get("orders")!;
        Assert.True(store.TryRemove("ORDERS"));
        Assert.True(store.TryAdd(original));
        await Reject(ManagementError.StaleTarget, () => manager.DeleteAsync(new(Queue, updated.Version, "orders"), default));

        var topic = await manager.CreateAsync(new(Topic), default);
        var child = await manager.CreateAsync(new(Subscription, ParentVersion: topic.Version), default);
        topic = await manager.GetAsync(Topic, default);
        await manager.DeleteAsync(new(Topic, topic.Version, "events"), default);
        var replacement = await manager.CreateAsync(new(Topic), default);
        await Reject(ManagementError.StaleTarget, () =>
            manager.CreateAsync(new(Subscription, ParentVersion: topic.Version), default));
        await manager.CreateAsync(new(Subscription, ParentVersion: replacement.Version), default);
        await Reject(ManagementError.StaleTarget, () => manager.DeleteAsync(new(Subscription, child.Version, "all"), default));
    }

    [Fact]
    public async Task Seeded_queues_remain_editable_but_configured_topics_and_children_are_read_only()
    {
        using var store = new QueueMetadataStore();
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json")));
        store.SeedQueues(config, Assert.Fail);
        var manager = new EntityManager(store);
        foreach (var target in new[] { Topic, Subscription })
        {
            var current = await manager.GetAsync(target, default);
            Assert.True(current.ConfigurationOwned);
            await Reject(ManagementError.InvalidRequest, () =>
                manager.UpdateAsync(new(target, current.Version, new(TimeSpan.FromHours(1))), default));
            await Reject(ManagementError.InvalidRequest, () =>
                manager.UpdateAsync(new(target, current.Version, new(Status: "Disabled")), default));
            await Reject(ManagementError.InvalidRequest, () =>
                manager.DeleteAsync(new(target, current.Version, target.Name), default));
        }
        var parent = await manager.GetAsync(Topic, default);
        await Reject(ManagementError.InvalidRequest, () =>
            manager.CreateAsync(new(Subscription with { Name = "new" }, ParentVersion: parent.Version), default));
        var child = await manager.GetAsync(Subscription, default);
        await Reject(ManagementError.InvalidRequest, () =>
            new RuleManager(store).DeleteAsync(new(Subscription, child.Version, "$Default", "$Default"), default));
        var queue = await manager.GetAsync(Queue, default);
        var edited = await manager.UpdateAsync(new(Queue, queue.Version, new(null, 9, Status: "Disabled")), default);
        Assert.Equal("Disabled", edited.Settings.Status);
        store.SeedQueues(config, _ => { });
        Assert.Equal(edited, await manager.GetAsync(Queue, default));
        await manager.DeleteAsync(new(Queue, edited.Version, "orders"), default);
        store.SeedQueues(config, Assert.Fail);
        Assert.Equal(queue.Settings, (await manager.GetAsync(Queue, default)).Settings);
    }

    [Fact]
    public async Task Invalid_requests_leave_metadata_untouched_and_patches_preserve_unmanaged_xml()
    {
        using var store = new QueueMetadataStore();
        var manager = new EntityManager(store);
        var ns = QueueMetadataStore.ServiceBusNamespace;
        var xml = new XElement(ns + "QueueDescription", new XElement(ns + "UserMetadata", "keep"));
        Assert.True(store.TryAdd(new("orders", xml.ToString())));
        var current = await manager.GetAsync(Queue, default);
        await Reject(ManagementError.NotFound, () => manager.CreateAsync(new(Subscription, ParentVersion: "missing"), default));
        await Reject(ManagementError.InvalidRequest, () => manager.CreateAsync(new(new(EntityKind.Topic, "ORDERS")), default));
        await Reject(ManagementError.InvalidRequest, () => manager.CreateAsync(new(new(EntityKind.Queue, "a/b")), default));
        foreach (var settings in new EntitySettings[]
            { new(TimeSpan.Zero), new(null, 0), new(null, LockDuration: TimeSpan.FromSeconds(-1)) })
        {
            await Reject(ManagementError.InvalidRequest, () =>
                manager.UpdateAsync(new(Queue, current.Version, settings), default));
        }

        Assert.Equal(current, await manager.GetAsync(Queue, default));
        Assert.Equal(xml.ToString(), store.Get("orders")!.DescriptionXml);
        await manager.UpdateAsync(new(Queue, current.Version, new(null, 11)), default);
        Assert.Equal("keep", XElement.Parse(store.Get("orders")!.DescriptionXml).Element(ns + "UserMetadata")!.Value);
        xml.Name = ns + "TopicDescription";
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(TopicMetadataOptionsMapper.FromDescription("events", xml)));
        var topic = await manager.GetAsync(Topic, default);
        await Reject(ManagementError.InvalidRequest, () =>
            manager.UpdateAsync(new(Topic, topic.Version, new(null, 10)), default));
        topic = await manager.UpdateAsync(new(Topic, topic.Version, new(TimeSpan.FromHours(2))), default);
        Assert.Equal("keep", XElement.Parse(store.GetTopic("events")!.DescriptionXml).Element(ns + "UserMetadata")!.Value);
        var child = await manager.CreateAsync(new(Subscription, ParentVersion: topic.Version), default);
        await Reject(ManagementError.InvalidRequest, () =>
            manager.UpdateAsync(new(Subscription, child.Version, new(null, 0)), default));
        Assert.Equal(child.Version, (await manager.GetAsync(Subscription, default)).Version);
    }

    private static async Task Reject(ManagementError error, Func<Task> operation) =>
        Assert.Equal(error, (await Assert.ThrowsAsync<ManagementException>(operation)).Error);

    private static string Connection(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
}
