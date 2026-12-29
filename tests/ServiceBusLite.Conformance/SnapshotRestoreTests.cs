using System.Text;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Management;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class SnapshotRestoreTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private static ServiceBusClient NewClient(ServiceBusLiteHost host) =>
        host.CreateClient(new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions
            {
                MaxRetries = 0,
                TryTimeout = TimeSpan.FromSeconds(10)
            }
        });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Snapshot_restores_full_topology_and_messaging_state(bool sqlite)
    {
        var directory = sqlite ? Directory.CreateTempSubdirectory("sbl-snapshot-").FullName : null;
        var databasePath = sqlite ? Path.Combine(directory!, "broker.db") : null;
        try
        {
            await using var host = await ServiceBusLiteHost.StartAsync(options =>
            {
                options.InitialTime = Start;
                options.DatabasePath = databasePath;
            });
            var admin = host.Administration;
            await admin.CreateQueueAsync(new CreateQueueOptions("orders")
            {
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10),
                LockDuration = TimeSpan.FromSeconds(30),
                MaxDeliveryCount = 3,
                AutoDeleteOnIdle = TimeSpan.FromMinutes(30)
            });
            await admin.CreateQueueAsync(new CreateQueueOptions("sessions")
            {
                RequiresSession = true,
                AutoDeleteOnIdle = TimeSpan.FromMinutes(30)
            });
            await admin.CreateQueueAsync(new CreateQueueOptions("optional")
            {
                AutoDeleteOnIdle = TimeSpan.FromMinutes(30)
            });
            await admin.CreateTopicAsync(new CreateTopicOptions("events")
            {
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(30),
                AutoDeleteOnIdle = TimeSpan.FromMinutes(30)
            });
            Assert.True((await admin.GetTopicAsync("events")).Value.RequiresDuplicateDetection);
            await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("events", "all")
            {
                AutoDeleteOnIdle = TimeSpan.FromMinutes(30)
            });
            await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions("events", "filtered")
            {
                AutoDeleteOnIdle = TimeSpan.FromMinutes(30)
            });
            await admin.DeleteRuleAsync("events", "filtered", "$Default");
            await admin.CreateRuleAsync("events", "filtered",
                new CreateRuleOptions("only-west", new SqlRuleFilter("region = 'west'"))
                {
                    Action = new SqlRuleAction("SET routed = 'yes'")
                });

            long deferredSequence;
            long scheduledSequence;
            long heldSequence;
            await using (var client = NewClient(host))
            {
                await using var orders = client.CreateSender("orders");
                await using var ordersReceiver = client.CreateReceiver("orders");

                // Accepted and consumed before the snapshot: only duplicate history remains.
                await orders.SendMessageAsync(new ServiceBusMessage("dup-body") { MessageId = "dup-consumed" });
                var duplicate = await ordersReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(duplicate);
                await ordersReceiver.CompleteMessageAsync(duplicate);

                await orders.SendMessageAsync(new ServiceBusMessage("deferred-1") { MessageId = "deferred-1" });
                var toDefer = await ordersReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(toDefer);
                deferredSequence = toDefer.SequenceNumber;
                await ordersReceiver.DeferMessageAsync(toDefer);

                await orders.SendMessageAsync(new ServiceBusMessage("dead-1") { MessageId = "dead-1" });
                var toDeadLetter = await ordersReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(toDeadLetter);
                await ordersReceiver.DeadLetterMessageAsync(toDeadLetter, "Invalid", "bad body");

                await orders.SendMessageAsync(new ServiceBusMessage("held-1") { MessageId = "held-1" });
                var held = await ordersReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(held);
                heldSequence = held.SequenceNumber;

                await orders.SendMessageAsync(new ServiceBusMessage("active-1") { MessageId = "active-1" });
                await orders.SendMessageAsync(new ServiceBusMessage("active-2") { MessageId = "active-2" });
                scheduledSequence = await orders.ScheduleMessageAsync(
                    new ServiceBusMessage("scheduled-1") { MessageId = "scheduled-1" },
                    host.UtcNow.AddMinutes(10));
                Assert.True(scheduledSequence > heldSequence);

                await using var sessions = client.CreateSender("sessions");
                await sessions.SendMessageAsync(new ServiceBusMessage("session-1")
                {
                    MessageId = "session-1",
                    SessionId = "s1"
                });
                await using var sessionReceiver = await client.AcceptNextSessionAsync("sessions");
                Assert.Equal("s1", sessionReceiver.SessionId);
                await sessionReceiver.SetSessionStateAsync(new BinaryData("session-state"));
                var sessionMessage = await sessionReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(sessionMessage);

                await using var events = client.CreateSender("events");
                await events.SendMessageAsync(new ServiceBusMessage("topic-west")
                {
                    MessageId = "topic-west",
                    ApplicationProperties = { ["region"] = "west" }
                });
                await events.SendMessageAsync(new ServiceBusMessage("topic-east")
                {
                    MessageId = "topic-east",
                    ApplicationProperties = { ["region"] = "east" }
                });
                await events.SendMessageAsync(new ServiceBusMessage("duplicate-topic")
                {
                    MessageId = "topic-west",
                    ApplicationProperties = { ["region"] = "west" }
                });
                await events.ScheduleMessageAsync(new ServiceBusMessage("topic-scheduled")
                {
                    MessageId = "topic-scheduled",
                    ApplicationProperties = { ["region"] = "west" }
                }, host.UtcNow.AddMinutes(15));

                await host.SnapshotAsync("baseline");
            }

            var listed = await host.ListSnapshotsAsync();
            var snapshot = Assert.Single(listed);
            Assert.Equal("baseline", snapshot.Name);
            Assert.Equal(Start, snapshot.CreatedAtUtc);
            Assert.Equal(3, snapshot.QueueCount);
            Assert.Equal(1, snapshot.TopicCount);
            Assert.Equal(2, snapshot.SubscriptionCount);
            Assert.True(snapshot.MessageCount >= 8);

            // Mutate topology, messages, session state and clock.
            await admin.DeleteQueueAsync("orders");
            await admin.DeleteQueueAsync("optional");
            await admin.DeleteTopicAsync("events");
            await admin.CreateQueueAsync("added-after");
            host.AdvanceTime(TimeSpan.FromMinutes(1));
            await using (var client = NewClient(host))
            {
                await using var added = client.CreateSender("added-after");
                await added.SendMessageAsync(new ServiceBusMessage("mutated"));
                await using var sessions = client.CreateSender("sessions");
                await sessions.SendMessageAsync(new ServiceBusMessage("mutated-session")
                {
                    MessageId = "mutated-session",
                    SessionId = "s1"
                });
                await using var sessionReceiver = await client.AcceptNextSessionAsync("sessions");
                await sessionReceiver.SetSessionStateAsync(new BinaryData("mutated-state"));
                var mutated = await sessionReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(mutated);
                await sessionReceiver.CompleteMessageAsync(mutated);
            }

            Assert.False((await admin.QueueExistsAsync("orders")).Value);
            Assert.True((await admin.QueueExistsAsync("added-after")).Value);

            await host.RestoreAsync("baseline");

            Assert.True((await admin.QueueExistsAsync("orders")).Value);
            Assert.True((await admin.QueueExistsAsync("optional")).Value);
            Assert.True((await admin.QueueExistsAsync("sessions")).Value);
            Assert.False((await admin.QueueExistsAsync("added-after")).Value);
            Assert.True((await admin.TopicExistsAsync("events")).Value);
            Assert.True((await admin.SubscriptionExistsAsync("events", "all")).Value);
            Assert.True((await admin.SubscriptionExistsAsync("events", "filtered")).Value);
            var rule = (await admin.GetRuleAsync("events", "filtered", "only-west")).Value;
            Assert.Equal("region = 'west'", Assert.IsType<SqlRuleFilter>(rule.Filter).SqlExpression);
            Assert.Equal("SET routed = 'yes'", Assert.IsType<SqlRuleAction>(rule.Action).SqlExpression);
            Assert.False((await admin.RuleExistsAsync("events", "filtered", "$Default")).Value);

            await using (var client = NewClient(host))
            {
                await using var orders = client.CreateSender("orders");
                await using var receiver = client.CreateReceiver("orders");

                // Locked state is released, active messages keep their sequence numbers and deliveries continue.
                var peekedBefore = await receiver.PeekMessagesAsync(100, fromSequenceNumber: 0);
                var activeBefore = peekedBefore.Where(message => message.State == ServiceBusMessageState.Active).ToList();
                Assert.Contains(activeBefore, message => message.MessageId == "active-1");
                Assert.Contains(activeBefore, message => message.MessageId == "active-2");
                Assert.Contains(activeBefore, message => message.MessageId == "held-1" &&
                    message.SequenceNumber == heldSequence);
                Assert.DoesNotContain(activeBefore, message => message.MessageId == "deferred-1");
                Assert.DoesNotContain(activeBefore, message => message.MessageId == "dead-1");
                Assert.DoesNotContain(activeBefore, message => message.MessageId == "scheduled-1");
                Assert.DoesNotContain(activeBefore, message => message.MessageId == "dup-consumed");
                var restoredDeferredPeek = Assert.Single(peekedBefore, message => message.SequenceNumber == deferredSequence);
                Assert.Equal(ServiceBusMessageState.Deferred, restoredDeferredPeek.State);
                Assert.Equal("deferred-1", restoredDeferredPeek.MessageId);
                var restoredScheduledPeek = Assert.Single(peekedBefore, message => message.SequenceNumber == scheduledSequence);
                Assert.Equal(ServiceBusMessageState.Scheduled, restoredScheduledPeek.State);
                Assert.Equal("scheduled-1", restoredScheduledPeek.MessageId);

                // Duplicate history survived queue deletion and restore.
                await orders.SendMessageAsync(new ServiceBusMessage("duplicate-send") { MessageId = "dup-consumed" });
                var afterDuplicate = await receiver.PeekMessagesAsync(100, fromSequenceNumber: 0);
                Assert.Equal(peekedBefore.Count, afterDuplicate.Count);
                Assert.DoesNotContain(afterDuplicate, message => message.MessageId == "dup-consumed");

                await orders.SendMessageAsync(new ServiceBusMessage("post-restore") { MessageId = "post-restore" });
                var afterUnique = await receiver.PeekMessagesAsync(100, fromSequenceNumber: 0);
                var postRestore = Assert.Single(afterUnique, message => message.MessageId == "post-restore");
                Assert.True(postRestore.SequenceNumber > scheduledSequence);

                var held = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(held);
                Assert.Equal("held-1", held.MessageId);
                Assert.Equal(2, held.DeliveryCount);
                await receiver.CompleteMessageAsync(held);

                var remaining = new List<ServiceBusReceivedMessage>();
                while (remaining.Count < 3)
                {
                    var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                    Assert.NotNull(message);
                    remaining.Add(message);
                    await receiver.CompleteMessageAsync(message);
                }

                var deferred = await receiver.ReceiveDeferredMessageAsync(deferredSequence);
                Assert.NotNull(deferred);
                Assert.Equal("deferred-1", deferred.Body.ToString());
                await receiver.CompleteMessageAsync(deferred);

                await using var dlq = client.CreateReceiver("orders", new ServiceBusReceiverOptions
                {
                    SubQueue = SubQueue.DeadLetter
                });
                var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(dead);
                Assert.Equal("dead-1", dead.Body.ToString());
                Assert.Equal("Invalid", dead.DeadLetterReason);
                Assert.Equal("bad body", dead.DeadLetterErrorDescription);
                await dlq.CompleteMessageAsync(dead);

                // Scheduled queue and topic publications are restored and activate on their original deadlines.
                Assert.Equal(1, (await admin.GetQueueRuntimePropertiesAsync("orders")).Value.ScheduledMessageCount);
                Assert.Equal(1, (await admin.GetTopicRuntimePropertiesAsync("events")).Value.ScheduledMessageCount);
                host.AdvanceTime(TimeSpan.FromMinutes(14));
                var scheduled = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(scheduled);
                Assert.Equal("scheduled-1", scheduled.MessageId);
                await receiver.CompleteMessageAsync(scheduled);

                await using var all = client.CreateReceiver("events", "all");
                await using var filtered = client.CreateReceiver("events", "filtered");
                var allMessages = new List<ServiceBusReceivedMessage>();
                while (allMessages.Count < 3)
                {
                    var message = await all.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                    Assert.NotNull(message);
                    allMessages.Add(message);
                    await all.CompleteMessageAsync(message);
                }

                Assert.Contains(allMessages, message => message.MessageId == "topic-west");
                Assert.Contains(allMessages, message => message.MessageId == "topic-east");
                Assert.Contains(allMessages, message => message.MessageId == "topic-scheduled");
                var filteredWest = await filtered.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(filteredWest);
                Assert.Equal("topic-west", filteredWest.MessageId);
                Assert.Equal("yes", filteredWest.ApplicationProperties["routed"]);
                await filtered.CompleteMessageAsync(filteredWest);
                var filteredScheduled = await filtered.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(filteredScheduled);
                Assert.Equal("topic-scheduled", filteredScheduled.MessageId);
                Assert.Equal("yes", filteredScheduled.ApplicationProperties["routed"]);
                await filtered.CompleteMessageAsync(filteredScheduled);

                await using var events = client.CreateSender("events");
                Assert.Null(await all.PeekMessageAsync(fromSequenceNumber: 0));
                await events.SendMessageAsync(new ServiceBusMessage("duplicate-topic-send")
                {
                    MessageId = "topic-west",
                    ApplicationProperties = { ["region"] = "west" }
                });
                Assert.Null(await all.PeekMessageAsync(fromSequenceNumber: 0));
                Assert.Null(await filtered.PeekMessageAsync(fromSequenceNumber: 0));

                await using var sessionReceiver = await client.AcceptNextSessionAsync("sessions");
                Assert.Equal("s1", sessionReceiver.SessionId);
                Assert.Equal("session-state", (await sessionReceiver.GetSessionStateAsync())?.ToString());
                var sessionMessage = await sessionReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(sessionMessage);
                Assert.Equal("session-1", sessionMessage.Body.ToString());
                await sessionReceiver.CompleteMessageAsync(sessionMessage);
            }
        }
        finally
        {
            if (directory is not null)
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }

    [Fact]
    public async Task Restore_closes_pre_restore_receiver_and_session_links_and_releases_locks()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(options => options.InitialTime = Start);
        await host.Administration.CreateQueueAsync(new CreateQueueOptions("orders"));
        await host.Administration.CreateQueueAsync(new CreateQueueOptions("sessions") { RequiresSession = true });
        await using var client = NewClient(host);
        await using var orders = client.CreateSender("orders");
        await orders.SendMessageAsync(new ServiceBusMessage("one") { MessageId = "one" });
        await using var sessions = client.CreateSender("sessions");
        await sessions.SendMessageAsync(new ServiceBusMessage("session-one")
        {
            MessageId = "session-one",
            SessionId = "s1"
        });
        await using (var sessionSetup = await client.AcceptNextSessionAsync("sessions"))
        {
            await sessionSetup.SetSessionStateAsync(new BinaryData("state"));
            await host.SnapshotAsync("base");
        }

        await using var receiver = client.CreateReceiver("orders");
        var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(locked);
        var sessionReceiver = await client.AcceptNextSessionAsync("sessions");
        Assert.Equal("s1", sessionReceiver.SessionId);
        var sessionMessage = await sessionReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(sessionMessage);

        await host.RestoreAsync("base");

        var oldSettlementFailed = false;
        try
        {
            await receiver.CompleteMessageAsync(locked);
        }
        catch (Exception ex) when (ex is ServiceBusException or InvalidOperationException or TimeoutException)
        {
            oldSettlementFailed = true;
        }

        Assert.True(oldSettlementFailed);
        await sessionReceiver.DisposeAsync();

        await using var fresh = client.CreateReceiver("orders");
        var delivered = await fresh.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(delivered);
        Assert.Equal("one", delivered.Body.ToString());
        Assert.Equal(1, delivered.DeliveryCount);
        await fresh.CompleteMessageAsync(delivered);

        await using var restartedSession = await client.AcceptNextSessionAsync("sessions");
        Assert.Equal("s1", restartedSession.SessionId);
        Assert.Equal("state", (await restartedSession.GetSessionStateAsync())?.ToString());
        var sessionDelivery = await restartedSession.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(sessionDelivery);
        Assert.Equal("session-one", sessionDelivery.Body.ToString());
        await restartedSession.CompleteMessageAsync(sessionDelivery);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Restore_preserves_auto_delete_idle_activity(bool sqlite)
    {
        var directory = sqlite ? Directory.CreateTempSubdirectory("sbl-snapshot-idle-").FullName : null;
        try
        {
            await using var host = await ServiceBusLiteHost.StartAsync(options =>
            {
                options.InitialTime = Start;
                options.DatabasePath = sqlite ? Path.Combine(directory!, "broker.db") : null;
            });
            await host.Administration.CreateQueueAsync(new CreateQueueOptions("idle")
            {
                AutoDeleteOnIdle = TimeSpan.FromMinutes(5)
            });
            await host.SnapshotAsync("base");
            host.AdvanceTime(TimeSpan.FromMinutes(4));
            await host.RestoreAsync("base");
            var restored = new List<string>();
            await foreach (var queue in host.Administration.GetQueuesAsync())
            {
                restored.Add(queue.Name);
            }

            Assert.Contains("idle", restored);

            // Restored activity is the snapshot's timestamp, so five minutes after it the queue is idle.
            // If restore had reset activity to the current clock (+4), it would remain until +9.
            host.AdvanceTime(TimeSpan.FromMinutes(1));
            var remaining = new List<string>();
            await foreach (var queue in host.Administration.GetQueuesAsync())
            {
                remaining.Add(queue.Name);
            }

            Assert.DoesNotContain("idle", remaining);
        }
        finally
        {
            if (directory is not null)
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }

    [Fact]
    public async Task Snapshot_names_quota_and_overwrite_are_bounded()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(options => options.InitialTime = Start);
        for (var index = 0; index < SnapshotRules.MaxSnapshots; index++)
        {
            await host.SnapshotAsync($"s{index}");
        }

        Assert.Equal(SnapshotRules.MaxSnapshots, (await host.ListSnapshotsAsync()).Count);
        await host.SnapshotAsync("s0");
        Assert.Equal(SnapshotRules.MaxSnapshots, (await host.ListSnapshotsAsync()).Count);
        var full = await Assert.ThrowsAsync<ManagementException>(() => host.SnapshotAsync("overflow"));
        Assert.Equal(ManagementError.InvalidRequest, full.Error);
        await host.DeleteSnapshotAsync("s1");
        await host.SnapshotAsync("overflow");
        Assert.Equal(SnapshotRules.MaxSnapshots, (await host.ListSnapshotsAsync()).Count);

        foreach (var invalid in new[] { "", "../escape", "with space", new string('a', 65) })
        {
            var error = await Assert.ThrowsAsync<ManagementException>(() => host.SnapshotAsync(invalid));
            Assert.Equal(ManagementError.InvalidRequest, error.Error);
            var restore = await Assert.ThrowsAsync<ManagementException>(() => host.RestoreAsync(invalid));
            Assert.Equal(ManagementError.InvalidRequest, restore.Error);
        }

        var missing = await Assert.ThrowsAsync<ManagementException>(() => host.RestoreAsync("missing"));
        Assert.Equal(ManagementError.NotFound, missing.Error);
    }

    [Fact]
    public async Task Failed_sqlite_restore_keeps_live_queues_and_routing_until_successful_retry()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-snapshot-rollback-").FullName;
        var databasePath = Path.Combine(directory, "broker.db");
        try
        {
            await using (
                var host = await ServiceBusLiteHost.StartAsync(options =>
                    options.DatabasePath = databasePath
                )
            )
            {
                var admin = host.Administration;
                await admin.CreateQueueAsync("orders");
                await using (var client = NewClient(host))
                {
                    await using var sender = client.CreateSender("orders");
                    await sender.SendMessageAsync(
                        new ServiceBusMessage("snapshot") { MessageId = "snapshot" }
                    );
                    await host.SnapshotAsync("baseline");
                    await using var receiver = client.CreateReceiver("orders");
                    var original = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                    Assert.NotNull(original);
                    await receiver.CompleteMessageAsync(original);
                    await sender.SendMessageAsync(
                        new ServiceBusMessage("live") { MessageId = "live" }
                    );
                }

                await admin.CreateTopicAsync("events");
                await admin.CreateSubscriptionAsync("events", "all");
                using var database = new SqliteConnection(
                    new SqliteConnectionStringBuilder
                    {
                        DataSource = databasePath,
                        Pooling = false,
                    }.ToString()
                );
                database.Open();
                using var sql = database.CreateCommand();
                sql.CommandText = """
                    CREATE TRIGGER fail_restore BEFORE INSERT ON queue_metadata
                    BEGIN
                        SELECT RAISE(ABORT, 'injected restore failure');
                    END;
                    """;
                sql.ExecuteNonQuery();
                var failure = await Assert.ThrowsAsync<SqliteException>(() =>
                    host.RestoreAsync("baseline")
                );
                Assert.Contains(
                    "injected restore failure",
                    failure.Message,
                    StringComparison.Ordinal
                );

                Assert.Equal(
                    1,
                    (await admin.GetQueueRuntimePropertiesAsync("orders")).Value.ActiveMessageCount
                );
                Assert.True((await admin.SubscriptionExistsAsync("events", "all")).Value);
                await using (var fresh = NewClient(host))
                {
                    await using var orders = fresh.CreateReceiver("orders");
                    Assert.Equal(
                        "live",
                        Assert.Single(await orders.PeekMessagesAsync(10)).MessageId
                    );
                    await using var sender = fresh.CreateSender("events");
                    await sender.SendMessageAsync(
                        new ServiceBusMessage("after") { MessageId = "after" }
                    );
                    await using var subscription = fresh.CreateReceiver("events", "all");
                    var routed = await subscription.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                    Assert.NotNull(routed);
                    Assert.Equal("after", routed.MessageId);
                    await subscription.CompleteMessageAsync(routed);
                }

                sql.CommandText = "DROP TRIGGER fail_restore;";
                sql.ExecuteNonQuery();
                await host.RestoreAsync("baseline");
                await AssertRestoredAsync(host);
            }

            await using var reopened = await ServiceBusLiteHost.StartAsync(options =>
                options.DatabasePath = databasePath
            );
            await AssertRestoredAsync(reopened);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }

        static async Task AssertRestoredAsync(ServiceBusLiteHost host)
        {
            Assert.False((await host.Administration.TopicExistsAsync("events")).Value);
            await using var client = NewClient(host);
            await using var receiver = client.CreateReceiver("orders");
            Assert.Equal("snapshot", Assert.Single(await receiver.PeekMessagesAsync(10)).MessageId);
        }
    }

    [Fact]
    public async Task Restored_sqlite_state_is_durable_across_broker_restart()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-snapshot-restart-").FullName;
        var databasePath = Path.Combine(directory, "broker.db");
        try
        {
            long scheduledSequence;
            await using (var host = await ServiceBusLiteHost.StartAsync(options =>
            {
                options.DatabasePath = databasePath;
                options.InitialTime = Start;
            }))
            {
                await host.Administration.CreateQueueAsync(new CreateQueueOptions("orders")
                {
                    RequiresDuplicateDetection = true,
                    DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10)
                });
                await using var client = NewClient(host);
                await using var sender = client.CreateSender("orders");
                await sender.SendMessageAsync(new ServiceBusMessage("consumed") { MessageId = "consumed-1" });
                await using var receiver = client.CreateReceiver("orders");
                var consumed = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(consumed);
                await receiver.CompleteMessageAsync(consumed);
                await sender.SendMessageAsync(new ServiceBusMessage("active") { MessageId = "active-1" });
                scheduledSequence = await sender.ScheduleMessageAsync(
                    new ServiceBusMessage("later") { MessageId = "later-1" }, Start.AddMinutes(10));

                await host.SnapshotAsync("durable");
                await host.Administration.DeleteQueueAsync("orders");
                await host.Administration.CreateQueueAsync("temp");
                await host.RestoreAsync("durable");
                Assert.True((await host.Administration.QueueExistsAsync("orders")).Value);
                Assert.False((await host.Administration.QueueExistsAsync("temp")).Value);
            }

            await using (var restarted = await ServiceBusLiteHost.StartAsync(options =>
            {
                options.DatabasePath = databasePath;
                options.InitialTime = Start;
            }))
            {
                Assert.True((await restarted.Administration.QueueExistsAsync("orders")).Value);
                var properties = (await restarted.Administration.GetQueueRuntimePropertiesAsync("orders")).Value;
                Assert.Equal(1, properties.ActiveMessageCount);
                Assert.Equal(1, properties.ScheduledMessageCount);
                await using var client = NewClient(restarted);
                await using var sender = client.CreateSender("orders");
                await using var receiver = client.CreateReceiver("orders");
                var peeked = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 0);
                var active = Assert.Single(peeked, message => message.State == ServiceBusMessageState.Active);
                Assert.Equal("active-1", active.MessageId);
                Assert.True(active.SequenceNumber > 0);
                var restoredScheduled = Assert.Single(peeked, message => message.State == ServiceBusMessageState.Scheduled);
                Assert.Equal("later-1", restoredScheduled.MessageId);
                await sender.SendMessageAsync(new ServiceBusMessage("duplicate") { MessageId = "consumed-1" });
                var afterDuplicate = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 0);
                Assert.Equal(2, afterDuplicate.Count);
                Assert.Single(afterDuplicate, message => message.State == ServiceBusMessageState.Active);
                await sender.SendMessageAsync(new ServiceBusMessage("new") { MessageId = "new-1" });
                Assert.Equal(2, (await receiver.PeekMessagesAsync(10, fromSequenceNumber: 0))
                    .Count(message => message.State == ServiceBusMessageState.Active));
                Assert.True(scheduledSequence > 0);
            }
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }
}
