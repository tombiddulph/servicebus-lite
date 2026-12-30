using Microsoft.Azure.Amqp;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;
using Xunit;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Tests;

public sealed class RoutingForwardingTests
{
    [Fact]
    public void Subscription_forwarding_applies_actions_and_supports_queue_and_topic_chains()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[
                {"Name":"sink"},
                {"Name":"middle","Properties":{"ForwardTo":"final"}},
                {"Name":"final"}
              ],
              "Topics":[
                {"Name":"events","Subscriptions":[
                  {"Name":"plain"},
                  {"Name":"to-queue","Properties":{"ForwardTo":"sink"},"Rules":[
                    {"Name":"all","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"1=1"},"Action":{"SqlExpression":"SET route = 'forwarded'"}}}
                  ]},
                  {"Name":"to-middle","Properties":{"ForwardTo":"middle"}},
                  {"Name":"to-topic","Properties":{"ForwardTo":"mirror"}}
                ]},
                {"Name":"mirror","Subscriptions":[{"Name":"final"}]}
              ]}]}}
            """);
        byte[] wire = RoutingMessages.Encode(messageId: "forward-1", body: "payload"u8.ToArray());

        fixture.Routing.Publish("events", wire);

        var topic = fixture.Routing.GetTopic("events");
        ReceivedMessage plain = Assert.Single(RoutingMessages.Receive(topic.Subscriptions["plain"], 1));
        Assert.False(plain.UserProperties.ContainsKey("route"));

        ReceivedMessage sink = Assert.Single(RoutingMessages.Receive(fixture.Queue("sink"), 1));
        Assert.Equal("forwarded", sink.UserProperties["route"]);
        Assert.Equal("forward-1", sink.MessageId);
        Assert.Equal("payload"u8.ToArray(), AmqpMessageCodec.DecodeEnvelope(sink.Payload).Body.DataBytes.ToArray());

        ReceivedMessage final = Assert.Single(RoutingMessages.Receive(fixture.Queue("final"), 1));
        Assert.Equal("forward-1", final.MessageId);
        ReceivedMessage mirrored = Assert.Single(RoutingMessages.Receive(
            fixture.Routing.GetTopic("mirror").Subscriptions["final"], 1));
        Assert.Equal("forward-1", mirrored.MessageId);
        Assert.Equal(0, topic.Subscriptions["to-queue"].Count);
        Assert.Equal(0, topic.Subscriptions["to-middle"].Count);
        Assert.Equal(0, topic.Subscriptions["to-topic"].Count);
    }

    [Fact]
    public void Enabling_subscription_forwarding_drains_the_existing_backlog()
    {
        using var store = new QueueMetadataStore();
        var registry = new NativeEntityRegistry();
        var clock = new ManualTimeProvider(RoutingFixture.Origin);
        using var routing = new NativeRouting(store, registry, sharedStorage: null, timeProvider: clock);
        Assert.True(store.TryAdd(new QueueMetadata(
            "sink",
            """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>Active</Status></QueueDescription>""")));
        using var sink = new MessageQueue("sink", new QueueOptions(), clock);
        registry.Register(sink.Name, sink);
        routing.ConfigureQueueForwarding(sink);
        var subscription = new SubscriptionConfiguration(
            "workers",
            new SubscriptionProperties(
                DeadLetteringOnMessageExpiration: false,
                DefaultMessageTimeToLive: null,
                LockDuration: null,
                MaxDeliveryCount: null,
                RequiresSession: false,
                ForwardDeadLetteredMessagesTo: null,
                ForwardTo: null),
            [
                new RuleConfiguration(
                    "all",
                    new SqlRuleFilter("1=1"),
                    "SET moved = true")
            ],
            CreateDefaultRuleWhenEmpty: true);
        var configuration = new TopicConfiguration(
            "events",
            new TopicProperties(null, null, null),
            [subscription]);
        Assert.Equal(
            TopicMutationResult.Success,
            store.TryAddTopic(new TopicMetadata(
                "events",
                """<TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"><Status>Active</Status></TopicDescription>""",
                configuration,
                IsConfigurationOwned: false)));

        routing.Publish("events", RoutingMessages.Encode(messageId: "backlog", body: "before"u8.ToArray()));
        var workers = routing.GetTopic("events").Subscriptions["workers"];
        Assert.Equal(1, workers.Count);

        Assert.Equal(
            TopicMutationResult.Success,
            store.TryUpdateSubscription("events", subscription with
            {
                Properties = subscription.Properties with { ForwardTo = "sink" }
            }));

        ReceivedMessage forwarded = Assert.Single(RoutingMessages.Receive(sink, 1));
        Assert.Equal("backlog", forwarded.MessageId);
        Assert.Equal(true, forwarded.UserProperties["moved"]);
        Assert.Equal(0, workers.Count);
    }

    [Fact]
    public void Forwarding_checks_destination_duplicate_history()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[{"Name":"sink","Properties":{
                "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}],
              "Topics":[{"Name":"events",
                "Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                "Subscriptions":[
                  {"Name":"plain"},
                  {"Name":"forwarded","Properties":{"ForwardTo":"sink"}}
                ]}]}]}}
            """);
        var sink = fixture.Queue("sink");
        Assert.NotEqual(0, sink.Enqueue(new BrokerMessage
        {
            Payload = RoutingMessages.Encode(messageId: "shared"),
            MessageId = "shared"
        }));
        RoutingMessages.Receive(sink, 1);

        fixture.Routing.Publish("events", RoutingMessages.Encode(messageId: "shared", body: "duplicate"u8.ToArray()));
        ReceivedMessage plain = Assert.Single(RoutingMessages.Receive(
            fixture.Routing.GetTopic("events").Subscriptions["plain"], 1));
        Assert.Equal("shared", plain.MessageId);
        Assert.Equal(0, sink.Count);

        fixture.Routing.Publish("events", RoutingMessages.Encode(messageId: "fresh", body: "fresh"u8.ToArray()));
        ReceivedMessage fresh = Assert.Single(RoutingMessages.Receive(sink, 1));
        Assert.Equal("fresh", fresh.MessageId);
    }

    [Fact]
    public void Backlog_drain_into_duplicate_detecting_topic_commits_accepted_branch_and_retains_topic_history()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[
                {"Name":"source"},
                {"Name":"sink","Properties":{
                  "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
              ],
              "Topics":[{"Name":"events",
                "Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                "Subscriptions":[
                  {"Name":"plain"},
                  {"Name":"forwarded","Properties":{"ForwardTo":"sink"}}
                ]}]}]}}
            """);
        var source = fixture.Queue("source");
        var sink = fixture.Queue("sink");
        Assert.NotEqual(0, sink.Enqueue(new BrokerMessage
        {
            Payload = RoutingMessages.Encode(messageId: "shared"),
            MessageId = "shared"
        }));
        Assert.NotEqual(0, source.Enqueue(new BrokerMessage
        {
            Payload = RoutingMessages.Encode(messageId: "shared", body: "backlog"u8.ToArray()),
            MessageId = "shared"
        }));

        fixture.Routing.UpdateQueueOptions(source, new QueueOptions { ForwardTo = "events" });

        var plain = fixture.Routing.GetTopic("events").Subscriptions["plain"];
        Assert.Equal(0, source.Count);
        Assert.Equal(1, sink.Count);
        Assert.Equal(1, plain.Count);

        fixture.Routing.Publish("events", RoutingMessages.Encode(messageId: "shared", body: "resend"u8.ToArray()));
        Assert.Equal(1, plain.Count);
        Assert.Equal(1, sink.Count);
    }

    [Fact]
    public void Dead_letter_forwarding_preserves_reason_and_falls_back_when_destination_rejects_duplicate()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[
                {"Name":"dead-target"},
                {"Name":"dead-dup","Properties":{
                  "RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"}}
              ],
              "Topics":[
                {"Name":"events","Subscriptions":[
                  {"Name":"worker","Properties":{"ForwardDeadLetteredMessagesTo":"dead-target"}},
                  {"Name":"duplicate-worker","Properties":{"ForwardDeadLetteredMessagesTo":"dead-dup"},"Rules":[
                    {"Name":"only","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"sys.MessageId = 'already'"}}}
                  ]}
                ]},
                {"Name":"dlq-topic","Subscriptions":[{"Name":"final"}]}
              ]}]}}
            """);
        fixture.Routing.Publish("events", RoutingMessages.Encode(messageId: "poison-1", body: "bad"u8.ToArray()));

        var worker = fixture.Routing.GetTopic("events").Subscriptions["worker"];
        ReceivedMessage locked = worker.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, worker.DeadLetter(locked.LockToken!, "poison", "invalid"));
        ReceivedMessage dead = Assert.Single(RoutingMessages.Receive(fixture.Queue("dead-target"), 1));
        Assert.Equal("poison-1", dead.MessageId);
        Assert.Equal("poison", dead.DeadLetterReason);
        Assert.Equal("invalid", dead.DeadLetterDescription);
        Assert.Equal("events/Subscriptions/worker",
            AmqpMessageCodec.DecodeEnvelope(dead.Payload).MessageAnnotations![AmqpMessageCodec.DeadLetterSourceAnnotation]);
        Assert.Equal(0, worker.DeadLetterQueue.Count);

        var deadDup = fixture.Queue("dead-dup");
        Assert.NotEqual(0, deadDup.Enqueue(new BrokerMessage
        {
            Payload = RoutingMessages.Encode(messageId: "already"),
            MessageId = "already"
        }));
        RoutingMessages.Receive(deadDup, 1);
        fixture.Routing.Publish("events", RoutingMessages.Encode(messageId: "already", body: "duplicate"u8.ToArray()));
        var duplicateWorker = fixture.Routing.GetTopic("events").Subscriptions["duplicate-worker"];
        ReceivedMessage blocked = duplicateWorker.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, duplicateWorker.DeadLetter(blocked.LockToken!, "retry", "duplicate"));
        Assert.Equal(0, deadDup.Count);
        ReceivedMessage kept = Assert.Single(RoutingMessages.Receive(duplicateWorker.DeadLetterQueue, 1));
        Assert.Equal("retry", kept.DeadLetterReason);
        AmqpEnvelope keptEnvelope = AmqpMessageCodec.DecodeEnvelope(kept.Payload);
        Assert.True(keptEnvelope.MessageAnnotations is null ||
            !keptEnvelope.MessageAnnotations.ContainsKey(AmqpMessageCodec.DeadLetterSourceAnnotation));
    }

    [Fact]
    public void Set_message_annotation_preserves_other_annotations_and_replaces_existing_key()
    {
        byte[] withoutAnnotations = RoutingMessages.Encode(messageId: "plain", body: "hello"u8.ToArray());
        byte[] added = AmqpMessageCodec.SetMessageAnnotation(
            withoutAnnotations, AmqpMessageCodec.DeadLetterSourceAnnotation, "queue-a");
        AmqpEnvelope addedEnvelope = AmqpMessageCodec.DecodeEnvelope(added);
        Assert.Equal("queue-a", addedEnvelope.MessageAnnotations![AmqpMessageCodec.DeadLetterSourceAnnotation]);
        Assert.Equal("plain", addedEnvelope.Properties!.MessageId);
        Assert.Equal("hello"u8.ToArray(), addedEnvelope.Body.DataBytes.ToArray());

        byte[] withCustom = AmqpMessageCodec.SetMessageAnnotation(added, "x-opt-custom", "keep");
        byte[] replaced = AmqpMessageCodec.SetMessageAnnotation(
            withCustom, AmqpMessageCodec.DeadLetterSourceAnnotation, "queue-b");
        AmqpEnvelope replacedEnvelope = AmqpMessageCodec.DecodeEnvelope(replaced);
        Assert.Equal("keep", replacedEnvelope.MessageAnnotations!["x-opt-custom"]);
        Assert.Equal("queue-b", replacedEnvelope.MessageAnnotations[AmqpMessageCodec.DeadLetterSourceAnnotation]);
        Assert.Single(replacedEnvelope.MessageAnnotations.Entries,
            entry => entry.Key?.ToString() == AmqpMessageCodec.DeadLetterSourceAnnotation);
    }

    [Fact]
    public void Dead_letter_source_survives_forward_to_chains_and_updates_when_dead_lettered_again()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[
                {"Name":"source","Properties":{"ForwardDeadLetteredMessagesTo":"relay"}},
                {"Name":"relay","Properties":{"ForwardTo":"relay-topic"}},
                {"Name":"final","Properties":{"ForwardDeadLetteredMessagesTo":"second-target"}},
                {"Name":"second-target"}
              ],
              "Topics":[
                {"Name":"relay-topic","Subscriptions":[
                  {"Name":"sub","Properties":{"ForwardTo":"final"}}
                ]}
              ]}]}}
            """);
        var source = fixture.Queue("source");
        Assert.NotEqual(0, source.Enqueue(new BrokerMessage
        {
            Payload = RoutingMessages.Encode(messageId: "chain-1", body: "chain"u8.ToArray()),
            MessageId = "chain-1"
        }));

        ReceivedMessage initial = source.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, source.DeadLetter(initial.LockToken!, "first", "hop-1"));

        var finalQueue = fixture.Queue("final");
        ReceivedMessage chained = finalQueue.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal("source",
            AmqpMessageCodec.DecodeEnvelope(chained.Payload).MessageAnnotations![AmqpMessageCodec.DeadLetterSourceAnnotation]);
        Assert.Equal(SettlementResult.Success, finalQueue.DeadLetter(chained.LockToken!, "second", "hop-2"));

        ReceivedMessage second = Assert.Single(RoutingMessages.Receive(fixture.Queue("second-target"), 1));
        Assert.Equal("final",
            AmqpMessageCodec.DecodeEnvelope(second.Payload).MessageAnnotations![AmqpMessageCodec.DeadLetterSourceAnnotation]);
    }

    [Fact]
    public void Session_forwarding_preserves_session_ids_and_rejects_missing_ids()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[
                {"Name":"session-target","Properties":{"RequiresSession":true}}
              ],
              "Topics":[{"Name":"events","Subscriptions":[
                {"Name":"workers","Properties":{"RequiresSession":true,"ForwardTo":"session-target"}}
              ]}]}]}}
            """);
        AmqpException missing = Assert.Throws<AmqpException>(() =>
            fixture.Routing.Publish("events", RoutingMessages.Encode(messageId: "missing")));
        Assert.Equal(AmqpErrorCode.InvalidField, missing.Error.Condition);

        fixture.Routing.Publish("events", RoutingMessages.Encode(
            messageId: "session-message",
            sessionId: "session-1",
            body: "session-body"u8.ToArray()));
        var target = fixture.Queue("session-target");
        Assert.NotNull(target.TryAcquireSession("session-1", "owner"));
        Assert.True(target.TryReceiveSession("session-1", "owner", ReceiveMode.ReceiveAndDelete, out ReceivedMessage? received));
        Assert.NotNull(received);
        Assert.Equal("session-1", received.SessionId);
        Assert.Equal("session-message", received.MessageId);
        Assert.Equal("session-body"u8.ToArray(), AmqpMessageCodec.DecodeEnvelope(received.Payload).Body.DataBytes.ToArray());
    }

    [Theory]
    [InlineData("inbox")]
    [InlineData("events")]
    [InlineData("missing")]
    [InlineData("disabled")]
    public void Invalid_sibling_rejects_the_entire_forwarded_publication(string target)
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[{"Name":"inbox","Properties":{"ForwardTo":"events"}},
                {"Name":"sink"},{"Name":"disabled","Properties":{"Status":"Disabled"}}],
              "Topics":[{"Name":"entry","Subscriptions":[{"Name":"relay","Properties":{"ForwardTo":"inbox"}}]},
                {"Name":"events","Subscriptions":[
                {"Name":"first","Properties":{"ForwardTo":"sink"}},{"Name":"second"}
              ]}]}]}}
            """);
        var topic = fixture.Routing.GetTopic("events");
        // Inject a bad route after topology validation to exercise runtime cycle detection.
        topic.Subscriptions["second"].UpdateOptions(new QueueOptions { ForwardTo = target });
        void Send() => fixture.Routing.Publish("entry", RoutingMessages.Encode(messageId: "rejected"));

        if (target == "disabled")
        {
            var error = Assert.Throws<AmqpException>(Send);
            Assert.Equal(NativeRouting.EntityDisabledCondition, error.Error.Condition.ToString());
        }
        else
        {
            var error = Assert.Throws<InvalidOperationException>(Send);
            Assert.Contains(target == "missing" ? "not found" : "cycle", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        Assert.Equal(0, fixture.Queue("sink").Count);
        Assert.Equal(0, fixture.Queue("inbox").Count);
        Assert.All(topic.Subscriptions.Values, queue => Assert.Equal(0, queue.Count));
    }

    [Fact]
    public void Forwarding_helpers_detect_cycles_missing_targets_and_disabled_targets()
    {
        using var store = new QueueMetadataStore();
        var registry = new NativeEntityRegistry();
        using var routing = new NativeRouting(store, registry, sharedStorage: null, timeProvider: new ManualTimeProvider(RoutingFixture.Origin));
        var clock = new ManualTimeProvider(RoutingFixture.Origin);
        using var a = new MessageQueue("a", new QueueOptions { ForwardTo = "b" }, clock);
        using var b = new MessageQueue("b", new QueueOptions { ForwardTo = "a" }, clock);
        using var disabled = new MessageQueue("disabled", new QueueOptions { Status = MessagingStatus.Disabled }, clock);
        using var missing = new MessageQueue("missing", new QueueOptions { ForwardTo = "nowhere" }, clock);
        registry.Register(a.Name, a);
        registry.Register(b.Name, b);
        registry.Register(disabled.Name, disabled);
        registry.Register(missing.Name, missing);
        foreach (MessageQueue queue in new[] { a, b, disabled, missing })
        {
            routing.ConfigureQueueForwarding(queue);
        }

        var message = new BrokerMessage { Payload = RoutingMessages.Encode(messageId: "cycle") };
        InvalidOperationException cycle = Assert.Throws<InvalidOperationException>(() =>
            routing.ForwardQueueMessage(a, message, null, Path("queue:a")));
        Assert.Contains("cycle", cycle.Message, StringComparison.OrdinalIgnoreCase);

        using var toDisabled = new MessageQueue("to-disabled", new QueueOptions { ForwardTo = "disabled" }, clock);
        registry.Register(toDisabled.Name, toDisabled);
        routing.ConfigureQueueForwarding(toDisabled);
        AmqpException disabledError = Assert.Throws<AmqpException>(() =>
            routing.ForwardQueueMessage(toDisabled, message, null, Path("queue:to-disabled")));
        Assert.Equal(NativeRouting.EntityDisabledCondition, disabledError.Error.Condition.ToString());

        InvalidOperationException notFound = Assert.Throws<InvalidOperationException>(() =>
            routing.ForwardQueueMessage(missing, message, null, Path("queue:missing")));
        Assert.Contains("not found", notFound.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Transaction_helpers_prepare_forwarding_and_commit_duplicate_checks()
    {
        using var fixture = new RoutingFixture("""
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[{"Name":"sink"}],
              "Topics":[{"Name":"events",
                "Properties":{"RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT5M"},
                "Subscriptions":[
                  {"Name":"plain"},
                  {"Name":"forwarded","Properties":{"ForwardTo":"sink"}}
                ]}]}]}}
            """);
        byte[] wire = RoutingMessages.Encode(messageId: "tx-id", body: "tx-body"u8.ToArray());
        var prepared = fixture.Routing.PrepareTransactionalSend("events", wire);
        Assert.Equal(0, fixture.Queue("sink").Count);
        Assert.Equal(0, fixture.Routing.GetTopic("events").Subscriptions["plain"].Count);
        Assert.Null(fixture.Routing.ValidateTransactionalSend("events"));

        var roots = new HashSet<MessageQueue>(ReferenceEqualityComparer.Instance)
        {
            fixture.Routing.GetTopic("events").Subscriptions["forwarded"]
        };
        fixture.Routing.ExpandTransactionForwardingTargets(roots);
        Assert.Contains(fixture.Queue("sink"), roots);

        NativeRouting.EnqueuePreparedSend(prepared);
        Assert.Single(RoutingMessages.Receive(fixture.Routing.GetTopic("events").Subscriptions["plain"], 1));
        Assert.Single(RoutingMessages.Receive(fixture.Queue("sink"), 1));
        fixture.Routing.Publish("events", wire);
        Assert.Equal(0, fixture.Queue("sink").Count);

        var rolledBack = fixture.Routing.PrepareTransactionalSend(
            "events",
            RoutingMessages.Encode(messageId: "rollback-id", body: "rollback"u8.ToArray()));
        Assert.NotEmpty(rolledBack);
        Assert.Equal(0, fixture.Queue("sink").Count);
        fixture.Routing.Publish("events", RoutingMessages.Encode(messageId: "rollback-id", body: "after-rollback"u8.ToArray()));
        Assert.Single(RoutingMessages.Receive(fixture.Queue("sink"), 1));
    }

    [Fact]
    public void Queue_forwarding_to_topic_emits_single_rule_matched_branch_per_subscription()
    {
        const string configJson = """
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Queues":[{"Name":"entry","Properties":{"ForwardTo":"events"}}],
              "Topics":[{"Name":"events","Subscriptions":[
                {"Name":"sub-a","Rules":[{"Name":"rule-a","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"1=1"}}}]},
                {"Name":"sub-b","Rules":[{"Name":"rule-b","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"1=1"}}}]}
              ]}]}]}}
            """;

        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(configJson), Assert.Fail);
        var clock = new ManualTimeProvider(RoutingFixture.Origin);
        using var queues = new NativeQueues(store, clock, enableFlowTracing: true);

        Assert.True(queues.Registry.TryGet("entry", out NativeEntityBinding? binding));
        byte[] wire = RoutingMessages.Encode(messageId: "fwd-topic-1", body: "hello"u8.ToArray());
        var message = new BrokerMessage
        {
            Payload = wire,
            MessageId = "fwd-topic-1",
        };

        NativeRouting.EnqueuePreparedSend([(binding.RootQueue, message, null)]);

        MessageFlowTracker tracker = Assert.IsType<MessageFlowTracker>(queues.FlowTracker);
        var trace = Assert.Single(tracker.GetTraces());
        Assert.Equal("fwd-topic-1", trace.MessageId);

        var published = trace.Steps.Where(s => s.Kind == MessageFlowStepKind.Published).ToArray();
        var forwarded = trace.Steps.Where(s => s.Kind == MessageFlowStepKind.Forwarded).ToArray();
        var ruleMatched = trace.Steps.Where(s => s.Kind == MessageFlowStepKind.RuleMatched).ToArray();
        var enqueued = trace.Steps.Where(s => s.Kind == MessageFlowStepKind.Enqueued).ToArray();

        Assert.Single(published);
        Assert.Single(forwarded);
        Assert.Equal(2, ruleMatched.Length);
        Assert.Equal(2, enqueued.Length);
        Assert.Equal(6, trace.Steps.Count);

        Assert.Equal(
            ruleMatched.Select(s => (s.TargetEntity, s.RuleName, s.BranchId)),
            enqueued.Select(s => (s.TargetEntity, s.RuleName, s.BranchId)));
        Assert.Equal(
            ["events/Subscriptions/sub-a", "events/Subscriptions/sub-b"],
            enqueued.Select(s => s.TargetEntity));
        Assert.Equal(["rule-a", "rule-b"], enqueued.Select(s => s.RuleName));
    }

    [Fact]
    public void Forwarded_queue_to_topic_preserves_diagnostic_lineage_across_untracked_intermediates()
    {
        var clock = new ManualTimeProvider(RoutingFixture.Origin);

        // 1. Q1[H1] -> Q2[History = null] -> Topic[H2] -> Sub[H2]
        var h1 = new DiagnosticHistory(timeProvider: clock);
        var h2 = new DiagnosticHistory(timeProvider: clock);
        const string topicConfigJson = """
            {"UserConfig":{"Namespaces":[{"Name":"local",
              "Topics":[{"Name":"events","Subscriptions":[
                {"Name":"sub-a","Rules":[{"Name":"rule-a","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"1=1"}}}]}
              ]}]}]}}
            """;
        using (var store = new QueueMetadataStore())
        {
            store.SeedQueues(ConfigJsonParser.Parse(topicConfigJson), Assert.Fail);
            var registry = new NativeEntityRegistry { History = h2 };
            using var routing = new NativeRouting(store, registry, sharedStorage: null, timeProvider: clock);

            using var q1 = new MessageQueue("q1", new QueueOptions { ForwardTo = "q2" }, clock) { History = h1 };
            using var q2 = new MessageQueue("q2", new QueueOptions { ForwardTo = "events" }, clock) { History = null };
            registry.Register(q1.Name, q1);
            registry.Register(q2.Name, q2);
            routing.ConfigureQueueForwarding(q1);
            routing.ConfigureQueueForwarding(q2);

            var wire = RoutingMessages.Encode(messageId: "lineage-1", body: "payload"u8.ToArray());
            NativeRouting.EnqueuePreparedSend([(q1, new BrokerMessage { Payload = wire, MessageId = "lineage-1" }, null)]);

            var q1Event = Assert.Single(h1.Snapshot().Events);
            Assert.Equal(DiagnosticEventKind.Published, q1Event.Kind);
            Assert.Equal("q1", q1Event.EntityPath);

            var h2Events = h2.Snapshot().Events;
            Assert.Equal(2, h2Events.Count);
            Assert.Equal(DiagnosticEventKind.Forwarded, h2Events[0].Kind);
            Assert.Equal("events", h2Events[0].EntityPath);
            Assert.Equal("q2", h2Events[0].SourceEntityPath);
            Assert.Equal(q1Event.Message.RootInstanceId, h2Events[0].Message.RootInstanceId);
            Assert.Equal(q1Event.Message.InstanceId, h2Events[0].Message.ParentInstanceId);

            Assert.Equal(DiagnosticEventKind.Copied, h2Events[1].Kind);
            Assert.Equal("events/Subscriptions/sub-a", h2Events[1].EntityPath);
            Assert.Equal("rule-a", h2Events[1].RuleName);
            Assert.Equal(q1Event.Message.RootInstanceId, h2Events[1].Message.RootInstanceId);
            Assert.Equal(h2Events[0].Message.InstanceId, h2Events[1].Message.ParentInstanceId);
        }

        // 2. Q1[H1] -> Topic[History = null] -> Sub[H2]
        var sourceHistory = new DiagnosticHistory(timeProvider: clock);
        var subHistory = new DiagnosticHistory(timeProvider: clock);
        using var srcQueue = new MessageQueue("q1", new QueueOptions { ForwardTo = "events" }, clock)
        {
            History = sourceHistory,
        };
        using var untrackedTopicScheduled = new MessageQueue("events/$scheduled", new QueueOptions(), clock)
        {
            History = null,
            TopicName = "events",
        };
        using var trackedSub = new MessageQueue("events/Subscriptions/sub-a", new QueueOptions(), clock)
        {
            History = subHistory,
        };

        var subConfig = new SubscriptionConfiguration(
            "sub-a",
            new SubscriptionProperties(null, null, null, null, null, null, null),
            [new RuleConfiguration("rule-a", new SqlRuleFilter("1=1"), null)],
            CreateDefaultRuleWhenEmpty: false);
        var topicConfig = new TopicConfiguration("events", new TopicProperties(null, null, null), [subConfig]);
        var router = SubscriptionRouter.FromConfiguration(subConfig);
        var publisher = new NativeTopicPublisher(
            "events",
            untrackedTopicScheduled,
            new Dictionary<string, MessageQueue>(StringComparer.OrdinalIgnoreCase) { ["sub-a"] = trackedSub },
            [(subConfig, router)],
            topicConfig);

        srcQueue.Forwarder = (from, message, scheduledFor, _) =>
        {
            var stepIdentity = MessageQueue.CreateDiagnosticMessage(message);
            var hop = new DiagnosticForwardHop(
                from.Name,
                "events",
                CopyRule: message.CopyRule,
                IsDeadLetter: false,
                StepIdentity: stepIdentity,
                History: from.History);
            var forwarded = message.WithForwardingSource(from).WithForwardHop(hop, message.DiagnosticParent);
            var prepared = new List<(MessageQueue Queue, BrokerMessage Message, DateTimeOffset? ScheduledFor)>();
            publisher.PrepareForwarded(forwarded, scheduledFor, prepared);
            return prepared;
        };

        var wire2 = RoutingMessages.Encode(messageId: "lineage-2", body: "payload"u8.ToArray());
        NativeRouting.EnqueuePreparedSend([(srcQueue, new BrokerMessage { Payload = wire2, MessageId = "lineage-2" }, null)]);

        var srcEvent = Assert.Single(sourceHistory.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Published, srcEvent.Kind);
        Assert.Equal("q1", srcEvent.EntityPath);

        var subEvent = Assert.Single(subHistory.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Copied, subEvent.Kind);
        Assert.Equal("events/Subscriptions/sub-a", subEvent.EntityPath);
        Assert.Equal("rule-a", subEvent.RuleName);
        Assert.Equal(srcEvent.Message.RootInstanceId, subEvent.Message.RootInstanceId);
        Assert.Equal(srcEvent.Message.InstanceId, subEvent.Message.ParentInstanceId);
    }

    private static HashSet<string> Path(params string[] entries)
    {
        var result = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (string entry in entries)
        {
            result.Add(entry);
        }

        return result;
    }
}
