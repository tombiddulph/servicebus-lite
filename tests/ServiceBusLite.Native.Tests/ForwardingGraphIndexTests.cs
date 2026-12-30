using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Native.Clock;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;
using Xunit;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Tests;

public sealed class ForwardingGraphIndexTests
{
    private static readonly DateTimeOffset Start = new(2026, 4, 1, 0, 0, 0, TimeSpan.Zero);

    private static QueueMetadata QueueXml(string name, string? forwardTo = null, string? deadLetterTo = null,
        string? autoDeleteOnIdle = null, int? maxDeliveryCount = null)
    {
        var parts = new List<string>();
        if (autoDeleteOnIdle is not null)
        {
            parts.Add($"<AutoDeleteOnIdle>{autoDeleteOnIdle}</AutoDeleteOnIdle>");
        }

        if (maxDeliveryCount is { } max)
        {
            parts.Add($"<MaxDeliveryCount>{max}</MaxDeliveryCount>");
        }

        if (forwardTo is not null)
        {
            parts.Add($"<ForwardTo>{forwardTo}</ForwardTo>");
        }

        if (deadLetterTo is not null)
        {
            parts.Add($"<ForwardDeadLetteredMessagesTo>{deadLetterTo}</ForwardDeadLetteredMessagesTo>");
        }

        return new QueueMetadata(
            name,
            $"""<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">{string.Join("", parts)}</QueueDescription>""");
    }

    private static TopicMetadata AdminTopic(string name, params SubscriptionConfiguration[] subscriptions)
    {
        var config = new TopicConfiguration(name, new TopicProperties(null, null, null), subscriptions);
        return TopicMetadataOptionsMapper.FromConfiguration(config) with { IsConfigurationOwned = false };
    }

    private static SubscriptionConfiguration Sub(string name, string? forwardTo = null, string? deadLetterTo = null) =>
        new(
            name,
            new SubscriptionProperties(null, null, null, null, null, deadLetterTo, forwardTo),
            [],
            CreateDefaultRuleWhenEmpty: true);

    [Fact]
    public void Registry_bindings_snapshot_is_lock_free_and_tracks_topology_version()
    {
        var registry = new NativeEntityRegistry();
        var clock = new ManualBrokerClock(Start);
        using var q1 = new MessageQueue("q1", new QueueOptions(), clock);
        using var q2 = new MessageQueue("q2", new QueueOptions(), clock);

        Assert.Equal(0, registry.TopologyVersion);
        Assert.Empty(registry.BindingsByName);

        var b1 = registry.Register("q1", q1);
        Assert.Equal(1, registry.TopologyVersion);
        Assert.True(registry.BindingsByName.TryGetValue("Q1", out var lookedUp));
        Assert.Same(b1, lookedUp);
        Assert.True(registry.IsCurrent(b1));

        var snapshotBefore = registry.BindingsByName;
        var b2 = registry.Register("q2", q2);
        Assert.Equal(2, registry.TopologyVersion);
        Assert.False(snapshotBefore.ContainsKey("q2"));
        Assert.True(registry.BindingsByName.ContainsKey("q2"));
        Assert.True(registry.IsCurrent(b2));

        registry.Update("q1", new QueueOptions { Status = MessagingStatus.SendDisabled });
        Assert.Equal(3, registry.TopologyVersion);
        Assert.True(registry.IsCurrent(b1));

        Assert.True(registry.Delete("q1"));
        Assert.Equal(4, registry.TopologyVersion);
        Assert.False(registry.BindingsByName.ContainsKey("q1"));
        Assert.False(registry.IsCurrent(b1));
        Assert.True(registry.IsCurrent(b2));
    }

    [Fact]
    public void Versioned_forwarder_expands_once_when_stable_and_re_expands_when_topology_changes()
    {
        var clock = new ManualBrokerClock(Start);
        var tracker = new MessageFlowTracker(clock);
        using var source = new MessageQueue("source", new QueueOptions { ForwardTo = "target" }, clock)
        {
            FlowTracker = tracker
        };
        using var target = new MessageQueue("target", new QueueOptions(), clock)
        {
            FlowTracker = tracker
        };

        int calls = 0;
        source.SetVersionedForwarder((from, message, scheduledFor, _) =>
        {
            calls++;
            return [(target, message.WithForwardingSource(from), scheduledFor)];
        });

        MessageQueue.EnqueueBatch([(source, new BrokerMessage { Payload = [1], MessageId = "single-pass" }, null)]);
        Assert.Equal(1, calls);
        Assert.Equal(1, target.Count);
        Assert.True(tracker.TryGetTrace("single-pass", out var trace));
        Assert.Single(trace.Steps, step => step.Kind == MessageFlowStepKind.Published);
        Assert.Single(trace.Steps, step => step.Kind == MessageFlowStepKind.Enqueued);

        // Simulate a concurrent topology bump during preview: LockAndExpand must re-run ExpandForwarding.
        var routingVersion = new RoutingVersion();
        calls = 0;
        source.SetVersionedForwarder((from, message, scheduledFor, _) =>
        {
            if (++calls == 1)
            {
                routingVersion.Bump();
            }

            return [(target, message.WithForwardingSource(from), scheduledFor)];
        }, routingVersion);

        MessageQueue.EnqueueBatch([(source, new BrokerMessage { Payload = [2], MessageId = "bumped-pass" }, null)]);
        Assert.Equal(2, calls);
        Assert.Equal(2, target.Count);
        Assert.True(tracker.TryGetTrace("bumped-pass", out var bumpedTrace));
        Assert.Single(bumpedTrace.Steps, step => step.Kind == MessageFlowStepKind.Published);
        Assert.Single(bumpedTrace.Steps, step => step.Kind == MessageFlowStepKind.Enqueued);
    }

    [Fact]
    public async Task Versioned_forwarder_is_isolated_from_unrelated_queues_and_registries_bumping_in_parallel()
    {
        var clock = new ManualBrokerClock(Start);
        using var source = new MessageQueue("isolated-source", new QueueOptions { ForwardTo = "isolated-target" }, clock);
        using var target = new MessageQueue("isolated-target", new QueueOptions(), clock);

        int calls = 0;
        source.SetVersionedForwarder((from, message, scheduledFor, _) =>
        {
            Interlocked.Increment(ref calls);
            return [(target, message.WithForwardingSource(from), scheduledFor)];
        });

        using var cts = new CancellationTokenSource();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var interference = Task.Run(() =>
        {
            var otherRegistry = new NativeEntityRegistry();
            using var otherQueue = new MessageQueue("other-queue", new QueueOptions(), clock);
            otherRegistry.Register("other-queue", otherQueue);
            started.SetResult();
            int i = 0;
            while (!cts.IsCancellationRequested)
            {
                otherQueue.UpdateOptions(new QueueOptions { MaxDeliveryCount = (i++ % 10) + 1 });
                otherRegistry.RoutingVersion.Bump();
            }
        });

        await started.Task;
        try
        {
            for (int iteration = 0; iteration < 50; iteration++)
            {
                Volatile.Write(ref calls, 0);
                MessageQueue.EnqueueBatch([(source, new BrokerMessage { Payload = [(byte)iteration], MessageId = $"iso-{iteration}" }, null)]);
                Assert.Equal(1, Volatile.Read(ref calls));
            }
        }
        finally
        {
            cts.Cancel();
            await interference;
        }

        Assert.Equal(50, target.Count);
    }

    [Fact]
    public void Forwarding_graph_index_stays_consistent_across_queue_topic_rule_and_reopen_operations()
    {
        var directory = Directory.CreateTempSubdirectory();
        var dbPath = Path.Combine(directory.FullName, "metadata.db");
        try
        {
            using (var store = new QueueMetadataStore(dbPath))
            {
                Assert.True(store.TryAdd(QueueXml("sink")));
                Assert.True(store.TryAdd(QueueXml("mid", forwardTo: "sink")));
                Assert.True(store.TryAdd(QueueXml("entry", forwardTo: "mid")));

                Assert.True(store.HasInboundForwarding("sink"));
                Assert.True(store.HasInboundForwarding("mid"));
                Assert.False(store.HasInboundForwarding("entry"));

                // Direct & transitive cycle detection via TryUpdate.
                var selfCycle = Assert.Throws<ArgumentException>(() => store.TryUpdate(QueueXml("sink", forwardTo: "sink")));
                Assert.Contains("sink -> sink", selfCycle.Message, StringComparison.Ordinal);

                var multiCycle = Assert.Throws<ArgumentException>(() => store.TryUpdate(QueueXml("sink", forwardTo: "entry")));
                Assert.Contains("sink -> entry -> mid -> sink", multiCycle.Message, StringComparison.Ordinal);

                // Non-forwarding update succeeds without altering inbound links.
                Assert.True(store.TryUpdate(QueueXml("mid", forwardTo: "sink", maxDeliveryCount: 5)));
                Assert.True(store.HasInboundForwarding("sink"));
                Assert.Throws<InvalidOperationException>(() => store.TryRemove("sink"));

                // Add topic with forwarding subscription + rule mutations.
                Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(AdminTopic("events", Sub("to-sink", forwardTo: "sink"))));
                Assert.Equal(TopicMutationResult.Success, store.TryAddRule("events", "to-sink",
                    new RuleConfiguration("r1", new SqlRuleFilter("1=1"), null)));
                Assert.Equal(TopicMutationResult.Success, store.TryUpdateRule("events", "to-sink",
                    new RuleConfiguration("r1", new SqlRuleFilter("sys.Subject = 'x'"), null)));
                Assert.Equal(TopicMutationResult.Success, store.TryRemoveRule("events", "to-sink", "r1"));

                // Topic cycle detection on TryUpdateSubscription.
                Assert.True(store.TryUpdate(QueueXml("sink", forwardTo: null)));
                Assert.True(store.TryUpdate(QueueXml("entry", forwardTo: "events")));
                var topicCycle = Assert.Throws<ArgumentException>(() =>
                    store.TryUpdateSubscription("events", Sub("to-sink", forwardTo: "entry")));
                Assert.Contains("events -> entry -> events", topicCycle.Message, StringComparison.Ordinal);

                // Removing queue edge still leaves topic edge blocking sink deletion.
                Assert.True(store.TryUpdate(QueueXml("mid", forwardTo: null)));
                Assert.True(store.HasInboundForwarding("sink"));
                var blockedByTopic = Assert.Throws<InvalidOperationException>(() => store.TryRemove("sink"));
                Assert.Contains("topic 'events'", blockedByTopic.Message, StringComparison.Ordinal);

                // Updating subscription to clear forwarding unblocks sink removal.
                Assert.Equal(TopicMutationResult.Success,
                    store.TryUpdateSubscription("events", Sub("to-sink", forwardTo: null)));
                Assert.False(store.HasInboundForwarding("sink"));
                Assert.True(store.TryRemove("sink"));

                // Deleting topic blocked while entry forwards to it.
                Assert.Throws<InvalidOperationException>(() => store.TryRemoveTopic("events"));
                Assert.True(store.TryRemove("entry"));
                Assert.False(store.HasInboundForwarding("events"));
                Assert.Equal(TopicMutationResult.Success, store.TryRemoveTopic("events"));

                // Leave a link persisted for reopen verification.
                Assert.True(store.TryAdd(QueueXml("reopen-target")));
                Assert.True(store.TryUpdate(QueueXml("mid", deadLetterTo: "reopen-target")));
            }

            // Reopen from SQLite and verify index is rebuilt cleanly from persisted metadata.
            using (var reopened = new QueueMetadataStore(dbPath))
            {
                Assert.True(reopened.HasInboundForwarding("reopen-target"));
                Assert.Throws<InvalidOperationException>(() => reopened.TryRemove("reopen-target"));
                var reopenCycle = Assert.Throws<ArgumentException>(() =>
                    reopened.TryUpdate(QueueXml("reopen-target", forwardTo: "mid")));
                Assert.Contains("reopen-target -> mid -> reopen-target", reopenCycle.Message, StringComparison.Ordinal);
                Assert.True(reopened.TryUpdate(QueueXml("mid", deadLetterTo: null)));
                Assert.False(reopened.HasInboundForwarding("reopen-target"));
                Assert.True(reopened.TryRemove("reopen-target"));
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public void Forwarding_graph_index_updates_across_configuration_reload_chains_and_snapshot_restore()
    {
        using var store = new QueueMetadataStore();

        // Build an 80-node chain where node 0 stays configured and nodes 1..79 are removed from Config.json.
        const int chainLength = 80;
        var initialQueues = new List<QueueConfiguration>(chainLength);
        for (int i = 0; i < chainLength; i++)
        {
            string? forwardTo = i < chainLength - 1 ? $"chain-{i + 1:D3}" : null;
            initialQueues.Add(new QueueConfiguration(
                $"chain-{i:D3}",
                new QueueProperties(null, null, null, null, null, null, null, null, ForwardTo: forwardTo)));
        }

        store.SeedQueues(new BrokerConfiguration("local", initialQueues, [], Logging: null), Assert.Fail);

        // Snapshot before reload.
        var snapshot = store.CaptureSnapshot();

        // Remove chain-001..chain-079 from config while keeping chain-000 -> chain-001.
        // All 79 downstream queues must be transitively retained in O(L).
        var reducedConfig = new BrokerConfiguration("local", [initialQueues[0]], [], Logging: null);
        var result = store.ApplyConfiguration(reducedConfig);
        Assert.True(result.Applied);
        Assert.Empty(result.Removed);
        Assert.Equal(chainLength - 1, result.Retained.Count);
        Assert.True(store.HasInboundForwarding("chain-079"));

        // Now clear chain-000's ForwardTo and remove chain-001..chain-079: all 79 must be removed!
        var detachedRoot = new QueueConfiguration("chain-000", new QueueProperties(null, null, null, null, null, null, null, null, ForwardTo: null));
        var removeAll = store.ApplyConfiguration(new BrokerConfiguration("local", [detachedRoot], [], Logging: null));
        Assert.True(removeAll.Applied);
        Assert.Equal(chainLength - 1, removeAll.Removed.Count);
        Assert.Empty(removeAll.Retained);
        Assert.False(store.HasInboundForwarding("chain-079"));
        Assert.Empty(store.GetForwardingTargets());

        // Restore snapshot and confirm forwarding index is restored too.
        store.RestoreSnapshot(snapshot, new Dictionary<string, MessageQueueSnapshot>());
        Assert.True(store.HasInboundForwarding("chain-001"));
        Assert.True(store.HasInboundForwarding("chain-079"));
        Assert.Throws<InvalidOperationException>(() => store.TryRemove("chain-079"));
    }

    [Theory]
    [InlineData(SqliteSynchronousMode.Normal)]
    [InlineData(SqliteSynchronousMode.Full)]
    public void Batched_activity_flush_writes_dirty_entities_once_and_skips_unchanged_entities(SqliteSynchronousMode mode)
    {
        var directory = Directory.CreateTempSubdirectory();
        var dbPath = Path.Combine(directory.FullName, "flush.db");
        try
        {
            var clock = new ManualBrokerClock(Start);
            using var metadata = new QueueMetadataStore(dbPath, sqliteSynchronous: mode) { Clock = clock };
            using var queues = new NativeQueues(metadata, clock);

            const int queueCount = 25;
            for (int i = 0; i < queueCount; i++)
            {
                Assert.True(metadata.TryAdd(QueueXml($"idle-{i:D2}", autoDeleteOnIdle: "PT10M")));
            }

            var topicConfig = new TopicConfiguration(
                "idle-topic",
                new TopicProperties(null, null, null, AutoDeleteOnIdle: TimeSpan.FromMinutes(10)),
                [
                    new SubscriptionConfiguration(
                        "idle-sub",
                        new SubscriptionProperties(null, null, null, null, null, null, null, AutoDeleteOnIdle: TimeSpan.FromMinutes(10)),
                        [])
                ]);
            Assert.Equal(TopicMutationResult.Success,
                metadata.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(topicConfig) with { IsConfigurationOwned = false }));

            // Instrument queue_metadata UPDATEs via a counter table & trigger on a separate observer connection.
            using var observer = new SqliteConnection(
                new SqliteConnectionStringBuilder { DataSource = dbPath, Pooling = false }.ToString());
            observer.Open();
            using (var setup = observer.CreateCommand())
            {
                setup.CommandText = """
                    CREATE TABLE activity_update_log (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL);
                    CREATE TRIGGER log_queue_activity AFTER UPDATE OF last_activity_at ON queue_metadata
                    BEGIN
                        INSERT INTO activity_update_log (name) VALUES (NEW.normalized_name);
                    END;
                    """;
                setup.ExecuteNonQuery();
            }

            long CountLoggedUpdates()
            {
                using var cmd = observer.CreateCommand();
                cmd.CommandText = "SELECT COUNT(*) FROM activity_update_log;";
                return (long)cmd.ExecuteScalar()!;
            }

            // First sweep with no activity changes since creation: 0 SQLite writes!
            queues.RunAutoDeleteSweep();
            Assert.Equal(0, CountLoggedUpdates());

            // Advance activity in memory for all 25 queues + topic subscription.
            var dirtyAt = clock.Advance(TimeSpan.FromMinutes(2));
            for (int i = 0; i < queueCount; i++)
            {
                Assert.True(queues.Registry.TryGet($"idle-{i:D2}", out var binding));
                binding.RootQueue.AdvanceActivity(dirtyAt.UtcTicks);
            }

            var runtimeTopic = queues.Routing.GetTopic("idle-topic");
            runtimeTopic.Subscriptions["idle-sub"].AdvanceActivity(dirtyAt.UtcTicks);

            // Sweep flushes all 25 dirty queues + topic + subscription in one batched transaction.
            queues.RunAutoDeleteSweep();
            Assert.Equal(queueCount, CountLoggedUpdates());
            for (int i = 0; i < queueCount; i++)
            {
                Assert.Equal(dirtyAt, metadata.GetQueueLastActivity($"idle-{i:D2}"));
            }

            Assert.Equal(dirtyAt, metadata.GetTopicLastActivity("idle-topic"));
            Assert.Equal(dirtyAt, metadata.GetSubscriptionLastActivity("idle-topic", "idle-sub"));

            // Second sweep with no further activity: 0 additional SQLite writes!
            queues.RunAutoDeleteSweep();
            Assert.Equal(queueCount, CountLoggedUpdates());
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }
}
