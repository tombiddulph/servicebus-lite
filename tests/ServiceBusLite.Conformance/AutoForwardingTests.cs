using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class AutoForwardingTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Default_and_past_send_times_route_immediately_through_forwarding_queues_and_topics()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);
        await admin.CreateTopicAsync("events", ct);
        await admin.CreateSubscriptionAsync("events", "sink", ct);
        await admin.CreateQueueAsync(new CreateQueueOptions("source") { ForwardTo = "events" }, ct);
        await using var receiver = client.CreateReceiver("events", "sink");

        foreach (var entity in new[] { "source", "events" })
        {
            await using var sender = client.CreateSender(entity);
            foreach (
                var due in new[] { DateTimeOffset.MinValue, DateTimeOffset.UtcNow.AddHours(-2) }
            )
            {
                var message = new ServiceBusMessage(entity)
                {
                    ScheduledEnqueueTime = due,
                    TimeToLive = TimeSpan.FromHours(1),
                };
                await sender.SendMessageAsync(message, ct);
                var received = await receiver.ReceiveMessageAsync(CallTimeout, ct);
                Assert.NotNull(received);
                Assert.Equal(entity, received.Body.ToString());
                Assert.Equal(ServiceBusMessageState.Active, received.State);
                await receiver.CompleteMessageAsync(received, ct);
            }
        }
    }

    [Fact]
    public async Task Queue_forwarding_preserves_batch_order_and_reports_the_local_target()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);

        await admin.CreateQueueAsync(new CreateQueueOptions("target"), ct);
        var created = await admin.CreateQueueAsync(
            new CreateQueueOptions("source")
            {
                ForwardTo = "target",
                ForwardDeadLetteredMessagesTo = "target",
            },
            ct
        );
        Assert.Equal("target", created.Value.ForwardTo);
        Assert.Equal("target", created.Value.ForwardDeadLetteredMessagesTo);
        Assert.Equal("target", (await admin.GetQueueAsync("source", ct)).Value.ForwardTo);
        var entities = await host.CreateManagementReader()
            .ListEntitiesAsync(
                new EntityQuery(EntityKind.Queue, Search: "source", ExactName: true),
                ct
            );
        var source = Assert.Single(entities.Items);
        Assert.Equal("target", source.ForwardTo);
        Assert.Equal("target", source.ForwardDeadLetteredMessagesTo);

        await using var sender = client.CreateSender("source");
        await using var receiver = client.CreateReceiver("target");
        await using var sourceReceiver = client.CreateReceiver("source");
        var bodies = Enumerable.Range(0, 30).Select(index => $"message-{index:D2}").ToArray();
        await sender.SendMessagesAsync(bodies.Select(body => new ServiceBusMessage(body)), ct);

        var received = await ReceiveInOrderAsync(receiver, bodies.Length, ct);
        Assert.Equal(bodies, received.Select(message => message.Body.ToString()));
        foreach (var message in received)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        Assert.Null(await sourceReceiver.PeekMessageAsync(cancellationToken: ct));
    }

    [Fact]
    public async Task Enabling_forwarding_moves_existing_queue_backlog_in_order()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);

        await admin.CreateQueueAsync(new CreateQueueOptions("late-target"), ct);
        await admin.CreateQueueAsync(new CreateQueueOptions("late-source"), ct);
        await using var sender = client.CreateSender("late-source");
        await using var receiver = client.CreateReceiver("late-target");
        await using var sourceReceiver = client.CreateReceiver("late-source");
        var before = Enumerable.Range(0, 10).Select(index => $"before-{index:D2}").ToArray();
        await sender.SendMessagesAsync(before.Select(body => new ServiceBusMessage(body)), ct);

        var source = (await admin.GetQueueAsync("late-source", ct)).Value;
        source.ForwardTo = "late-target";
        await admin.UpdateQueueAsync(source, ct);

        var forwarded = await ReceiveInOrderAsync(receiver, before.Length, ct);
        Assert.Equal(before, forwarded.Select(message => message.Body.ToString()));
        foreach (var message in forwarded)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        Assert.Null(await sourceReceiver.PeekMessageAsync(cancellationToken: ct));

        var after = Enumerable.Range(0, 5).Select(index => $"after-{index:D2}").ToArray();
        foreach (var body in after)
        {
            await sender.SendMessageAsync(new ServiceBusMessage(body), ct);
        }

        var later = await ReceiveInOrderAsync(receiver, after.Length, ct);
        Assert.Equal(after, later.Select(message => message.Body.ToString()));
        foreach (var message in later)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }
    }

    [Fact]
    public async Task Queue_forwarding_chain_and_topic_target_preserve_order()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);

        await admin.CreateQueueAsync(new CreateQueueOptions("final-queue"), ct);
        await admin.CreateQueueAsync(
            new CreateQueueOptions("middle") { ForwardTo = "final-queue" },
            ct
        );
        await admin.CreateQueueAsync(new CreateQueueOptions("start") { ForwardTo = "middle" }, ct);

        await using var sender = client.CreateSender("start");
        await using var receiver = client.CreateReceiver("final-queue");
        var bodies = Enumerable.Range(0, 20).Select(index => $"chain-{index:D2}").ToArray();
        foreach (var body in bodies)
        {
            await sender.SendMessageAsync(new ServiceBusMessage(body), ct);
        }

        var received = await ReceiveInOrderAsync(receiver, bodies.Length, ct);
        Assert.Equal(bodies, received.Select(message => message.Body.ToString()));
        foreach (var message in received)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        await admin.CreateTopicAsync("topic-target", ct);
        await admin.CreateSubscriptionAsync("topic-target", "sink", ct);
        await admin.CreateQueueAsync(
            new CreateQueueOptions("to-topic") { ForwardTo = "topic-target" },
            ct
        );
        await using var topicSender = client.CreateSender("to-topic");
        await using var topicReceiver = client.CreateReceiver("topic-target", "sink");
        var topicBodies = Enumerable.Range(0, 12).Select(index => $"topic-{index:D2}").ToArray();
        await topicSender.SendMessagesAsync(
            topicBodies.Select(body => new ServiceBusMessage(body)),
            ct
        );

        var topicReceived = await ReceiveInOrderAsync(topicReceiver, topicBodies.Length, ct);
        Assert.Equal(topicBodies, topicReceived.Select(message => message.Body.ToString()));
        foreach (var message in topicReceived)
        {
            await topicReceiver.CompleteMessageAsync(message, ct);
        }
    }

    [Fact]
    public async Task Subscription_forwarding_applies_actions_and_supports_topic_chains_in_order()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);

        await admin.CreateQueueAsync(new CreateQueueOptions("sink"), ct);
        await admin.CreateTopicAsync("events", ct);
        await admin.CreateSubscriptionAsync(
            new CreateSubscriptionOptions("events", "workers") { ForwardTo = "sink" },
            ct
        );
        Assert.Equal(
            "sink",
            (await admin.GetSubscriptionAsync("events", "workers", ct)).Value.ForwardTo
        );
        await admin.DeleteRuleAsync("events", "workers", RuleProperties.DefaultRuleName, ct);
        await admin.CreateRuleAsync(
            "events",
            "workers",
            new CreateRuleOptions("all", new SqlRuleFilter("1=1"))
            {
                Action = new SqlRuleAction("SET route = 'forwarded'"),
            },
            ct
        );

        await using var eventSender = client.CreateSender("events");
        await using var sink = client.CreateReceiver("sink");
        await using var workers = client.CreateReceiver("events", "workers");
        var bodies = Enumerable.Range(0, 18).Select(index => $"event-{index:D2}").ToArray();
        await eventSender.SendMessagesAsync(bodies.Select(body => new ServiceBusMessage(body)), ct);

        var received = await ReceiveInOrderAsync(sink, bodies.Length, ct);
        Assert.Equal(bodies, received.Select(message => message.Body.ToString()));
        Assert.All(received, message =>
            Assert.Equal("forwarded", message.ApplicationProperties["route"])
        );
        foreach (var message in received)
        {
            await sink.CompleteMessageAsync(message, ct);
        }

        Assert.Null(await workers.PeekMessageAsync(cancellationToken: ct));

        await admin.CreateTopicAsync("target-topic", ct);
        await admin.CreateSubscriptionAsync("target-topic", "final", ct);
        await admin.CreateTopicAsync("relay-topic", ct);
        await admin.CreateSubscriptionAsync(
            new CreateSubscriptionOptions("relay-topic", "relay") { ForwardTo = "target-topic" },
            ct
        );
        await using var relaySender = client.CreateSender("relay-topic");
        await using var final = client.CreateReceiver("target-topic", "final");
        var relayBodies = Enumerable.Range(0, 10).Select(index => $"relay-{index:D2}").ToArray();
        await relaySender.SendMessagesAsync(
            relayBodies.Select(body => new ServiceBusMessage(body)),
            ct
        );

        var relayed = await ReceiveInOrderAsync(final, relayBodies.Length, ct);
        Assert.Equal(relayBodies, relayed.Select(message => message.Body.ToString()));
        foreach (var message in relayed)
        {
            await final.CompleteMessageAsync(message, ct);
        }

        await admin.CreateQueueAsync("late-sink", ct);
        await admin.CreateTopicAsync("late-events", ct);
        await admin.CreateSubscriptionAsync("late-events", "late", ct);
        await using var lateSender = client.CreateSender("late-events");
        await using var lateSink = client.CreateReceiver("late-sink");
        var lateBefore = Enumerable.Range(0, 5).Select(index => $"late-before-{index}").ToArray();
        await lateSender.SendMessagesAsync(
            lateBefore.Select(body => new ServiceBusMessage(body)),
            ct
        );
        var lateSubscription = (await admin.GetSubscriptionAsync("late-events", "late", ct)).Value;
        lateSubscription.ForwardTo = "late-sink";
        await admin.UpdateSubscriptionAsync(lateSubscription, ct);
        var lateForwarded = await ReceiveInOrderAsync(lateSink, lateBefore.Length, ct);
        Assert.Equal(lateBefore, lateForwarded.Select(message => message.Body.ToString()));
        foreach (var message in lateForwarded)
        {
            await lateSink.CompleteMessageAsync(message, ct);
        }

        var lateAfter = Enumerable.Range(0, 4).Select(index => $"late-after-{index}").ToArray();
        await lateSender.SendMessagesAsync(
            lateAfter.Select(body => new ServiceBusMessage(body)),
            ct
        );
        var lateLater = await ReceiveInOrderAsync(lateSink, lateAfter.Length, ct);
        Assert.Equal(lateAfter, lateLater.Select(message => message.Body.ToString()));
        foreach (var message in lateLater)
        {
            await lateSink.CompleteMessageAsync(message, ct);
        }
    }

    [Fact]
    public async Task Dead_letter_forwarding_preserves_order_for_explicit_and_automatic_dead_letters()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);

        await admin.CreateQueueAsync(new CreateQueueOptions("dead-target"), ct);
        await admin.CreateQueueAsync(
            new CreateQueueOptions("dead-source") { ForwardDeadLetteredMessagesTo = "dead-target" },
            ct
        );
        await using var sender = client.CreateSender("dead-source");
        await using var source = client.CreateReceiver("dead-source");
        await using var target = client.CreateReceiver("dead-target");
        var bodies = Enumerable.Range(0, 12).Select(index => $"dead-{index:D2}").ToArray();
        await sender.SendMessagesAsync(bodies.Select(body => new ServiceBusMessage(body)), ct);

        for (var index = 0; index < bodies.Length; index++)
        {
            var message = await source.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(message);
            Assert.Equal(bodies[index], message.Body.ToString());
            await source.DeadLetterMessageAsync(message, $"poison-{index}", "invalid", ct);
        }

        var forwarded = await ReceiveInOrderAsync(target, bodies.Length, ct);
        Assert.Equal(bodies, forwarded.Select(message => message.Body.ToString()));
        for (var index = 0; index < forwarded.Count; index++)
        {
            Assert.Equal($"poison-{index}", forwarded[index].DeadLetterReason);
            Assert.Equal("invalid", forwarded[index].DeadLetterErrorDescription);
            Assert.Equal("dead-source", forwarded[index].DeadLetterSource);
            await target.CompleteMessageAsync(forwarded[index], ct);
        }
        await using var sourceDlq = client.CreateReceiver(
            "dead-source",
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter }
        );
        Assert.Null(await sourceDlq.PeekMessageAsync(cancellationToken: ct));

        await admin.CreateQueueAsync(
            new CreateQueueOptions("auto-source")
            {
                MaxDeliveryCount = 1,
                ForwardDeadLetteredMessagesTo = "dead-target",
            },
            ct
        );
        await using var autoSender = client.CreateSender("auto-source");
        await using var autoSource = client.CreateReceiver("auto-source");
        var autoBodies = Enumerable.Range(0, 5).Select(index => $"auto-{index:D2}").ToArray();
        await autoSender.SendMessagesAsync(
            autoBodies.Select(body => new ServiceBusMessage(body)),
            ct
        );
        for (var index = 0; index < autoBodies.Length; index++)
        {
            var message = await autoSource.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(message);
            Assert.Equal(autoBodies[index], message.Body.ToString());
            await autoSource.AbandonMessageAsync(message, cancellationToken: ct);
        }

        var automatic = await ReceiveInOrderAsync(target, autoBodies.Length, ct);
        Assert.Equal(autoBodies, automatic.Select(message => message.Body.ToString()));
        Assert.All(automatic, message =>
        {
            Assert.Equal("MaxDeliveryCountExceeded", message.DeadLetterReason);
            Assert.Equal("auto-source", message.DeadLetterSource);
        });
        foreach (var message in automatic)
        {
            await target.CompleteMessageAsync(message, ct);
        }
    }

    [Fact]
    public async Task Dead_letter_forwarding_keeps_the_message_in_the_source_dlq_when_the_target_is_disabled()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);

        await admin.CreateQueueAsync(new CreateQueueOptions("disabled-target"), ct);
        await admin.CreateQueueAsync(
            new CreateQueueOptions("fallback-source")
            {
                ForwardDeadLetteredMessagesTo = "disabled-target",
            },
            ct
        );
        var disabled = (await admin.GetQueueAsync("disabled-target", ct)).Value;
        disabled.Status = EntityStatus.Disabled;
        await admin.UpdateQueueAsync(disabled, ct);

        await using var sender = client.CreateSender("fallback-source");
        await using var source = client.CreateReceiver("fallback-source");
        await using var target = client.CreateReceiver("disabled-target");
        await using var sourceDlq = client.CreateReceiver(
            "fallback-source",
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter }
        );
        await sender.SendMessageAsync(new ServiceBusMessage("kept"), ct);
        var message = await source.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(message);
        await source.DeadLetterMessageAsync(message, "fallback", "target unavailable", ct);

        var dead = await sourceDlq.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(dead);
        Assert.Equal("kept", dead.Body.ToString());
        Assert.Equal("fallback", dead.DeadLetterReason);
        Assert.Null(dead.DeadLetterSource);
        await sourceDlq.CompleteMessageAsync(dead, ct);
        Assert.Null(await target.PeekMessageAsync(cancellationToken: ct));
    }

    [Fact]
    public async Task Forwarding_rejects_missing_targets_cycles_external_uri_and_referenced_deletion()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);

        await Reject(() =>
            admin.CreateQueueAsync(
                new CreateQueueOptions("missing-source") { ForwardTo = "missing-target" },
                ct
            )
        );
        Assert.False(await admin.QueueExistsAsync("missing-source", ct));
        await Reject(() =>
            admin.CreateQueueAsync(
                new CreateQueueOptions("external-source")
                {
                    ForwardTo = "sb://example.servicebus.windows.net/orders",
                },
                ct
            )
        );
        await Reject(() =>
            admin.CreateQueueAsync(
                new CreateQueueOptions("deadletter-suffix")
                {
                    ForwardTo = "orders/$deadletterqueue",
                },
                ct
            )
        );
        await Reject(() =>
            admin.CreateQueueAsync(
                new CreateQueueOptions("self-source") { ForwardTo = "self-source" },
                ct
            )
        );

        await admin.CreateQueueAsync(new CreateQueueOptions("first"), ct);
        await admin.CreateQueueAsync(new CreateQueueOptions("second"), ct);
        await admin.CreateTopicAsync("events", ct);
        await admin.CreateSubscriptionAsync("events", "all", ct);

        var first = (await admin.GetQueueAsync("first", ct)).Value;
        first.ForwardDeadLetteredMessagesTo = "missing-deadletter";
        await Reject(() => admin.UpdateQueueAsync(first, ct));
        Assert.Null((await admin.GetQueueAsync("first", ct)).Value.ForwardDeadLetteredMessagesTo);

        first = (await admin.GetQueueAsync("first", ct)).Value;
        first.ForwardTo = "second";
        await admin.UpdateQueueAsync(first, ct);
        var second = (await admin.GetQueueAsync("second", ct)).Value;
        second.ForwardTo = "first";
        await Reject(() => admin.UpdateQueueAsync(second, ct));
        Assert.Null((await admin.GetQueueAsync("second", ct)).Value.ForwardTo);

        await Reject(async () =>
        {
            var subscription = (await admin.GetSubscriptionAsync("events", "all", ct)).Value;
            subscription.ForwardTo = "events";
            await admin.UpdateSubscriptionAsync(subscription, ct);
        });
        Assert.Null((await admin.GetSubscriptionAsync("events", "all", ct)).Value.ForwardTo);

        await admin.CreateQueueAsync(new CreateQueueOptions("third") { ForwardTo = "events" }, ct);
        await Reject(async () =>
        {
            var subscription = (await admin.GetSubscriptionAsync("events", "all", ct)).Value;
            subscription.ForwardTo = "third";
            await admin.UpdateSubscriptionAsync(subscription, ct);
        });
        Assert.Null((await admin.GetSubscriptionAsync("events", "all", ct)).Value.ForwardTo);

        await Reject(() => admin.DeleteQueueAsync("second", ct));
        Assert.True(await admin.QueueExistsAsync("second", ct));
        await Reject(() => admin.DeleteTopicAsync("events", ct));
        Assert.True(await admin.TopicExistsAsync("events", ct));

        await using (var scheduleSender = client.CreateSender("first"))
        {
            await Reject(() =>
                scheduleSender.ScheduleMessageAsync(
                    new ServiceBusMessage("later"),
                    DateTimeOffset.UtcNow.AddMinutes(5),
                    ct
                )
            );
        }
        await using (var emptyTarget = client.CreateReceiver("second"))
        {
            Assert.Null(await emptyTarget.PeekMessageAsync(cancellationToken: ct));
        }

        await using var sender = client.CreateSender("first");
        await using var receiver = client.CreateReceiver("second");
        await sender.SendMessageAsync(new ServiceBusMessage("still-forwarded"), ct);
        var delivered = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(delivered);
        Assert.Equal("still-forwarded", delivered.Body.ToString());
        await receiver.CompleteMessageAsync(delivered, ct);
    }

    [Fact]
    public async Task Forwarding_settings_survive_sqlite_restart_and_keep_order()
    {
        var work = Directory.CreateTempSubdirectory("sbl-forward-");
        var path = Path.Combine(work.FullName, "broker.db");
        try
        {
            int port;
            using (var store = new QueueMetadataStore(path))
            {
                port = GetFreeLoopbackPort();
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var server = await QueueAdministrationServer.StartAsync(
                    store,
                    isReady: () => host.IsReady
                );
                var admin = CreateAdminClient(server.Port);
                await admin.CreateQueueAsync("target");
                await admin.CreateQueueAsync("dead-target");
                await admin.CreateQueueAsync(
                    new CreateQueueOptions("source") { ForwardTo = "target" }
                );
                await admin.CreateQueueAsync(
                    new CreateQueueOptions("dead-source")
                    {
                        ForwardDeadLetteredMessagesTo = "dead-target",
                    }
                );

                await using var preClient = CreateClient(port);
                await using var preSender = preClient.CreateSender("dead-source");
                await using var preSource = preClient.CreateReceiver("dead-source");
                await preSender.SendMessageAsync(new ServiceBusMessage("dead-before-restart"));
                var preMessage = await preSource.ReceiveMessageAsync(CallTimeout);
                Assert.NotNull(preMessage);
                await preSource.DeadLetterMessageAsync(preMessage, "before-restart");
            }

            using (var store = new QueueMetadataStore(path))
            {
                using var host = new AmqpHost(port, store);
                host.Start();
                await using var server = await QueueAdministrationServer.StartAsync(
                    store,
                    isReady: () => host.IsReady
                );
                var admin = CreateAdminClient(server.Port);
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var ct = timeout.Token;
                Assert.Equal("target", (await admin.GetQueueAsync("source", ct)).Value.ForwardTo);
                Assert.Equal(
                    "dead-target",
                    (await admin.GetQueueAsync("dead-source", ct))
                        .Value
                        .ForwardDeadLetteredMessagesTo
                );

                await using var client = CreateClient(port);
                await using var sender = client.CreateSender("source");
                await using var receiver = client.CreateReceiver("target");
                var bodies = Enumerable.Range(0, 8).Select(index => $"restart-{index}").ToArray();
                await sender.SendMessagesAsync(
                    bodies.Select(body => new ServiceBusMessage(body)),
                    ct
                );
                var received = await ReceiveInOrderAsync(receiver, bodies.Length, ct);
                Assert.Equal(bodies, received.Select(message => message.Body.ToString()));
                foreach (var message in received)
                {
                    await receiver.CompleteMessageAsync(message, ct);
                }

                await using var deadSender = client.CreateSender("dead-source");
                await using var deadSource = client.CreateReceiver("dead-source");
                await using var deadTarget = client.CreateReceiver("dead-target");
                var persisted = await deadTarget.ReceiveMessageAsync(CallTimeout, ct);
                Assert.NotNull(persisted);
                Assert.Equal("dead-before-restart", persisted.Body.ToString());
                Assert.Equal("before-restart", persisted.DeadLetterReason);
                Assert.Equal("dead-source", persisted.DeadLetterSource);
                await deadTarget.CompleteMessageAsync(persisted, ct);

                await deadSender.SendMessageAsync(new ServiceBusMessage("dead-restart"), ct);
                var sourceMessage = await deadSource.ReceiveMessageAsync(CallTimeout, ct);
                Assert.NotNull(sourceMessage);
                await deadSource.DeadLetterMessageAsync(
                    sourceMessage,
                    "restarted",
                    cancellationToken: ct
                );
                var forwarded = await deadTarget.ReceiveMessageAsync(CallTimeout, ct);
                Assert.NotNull(forwarded);
                Assert.Equal("dead-restart", forwarded.Body.ToString());
                Assert.Equal("restarted", forwarded.DeadLetterReason);
                Assert.Equal("dead-source", forwarded.DeadLetterSource);
                await deadTarget.CompleteMessageAsync(forwarded, ct);
            }
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    [Fact]
    public void Configuration_preview_round_trips_forwarding_settings()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Queues": [
                    { "Name": "source", "Properties": { "ForwardTo": "target", "ForwardDeadLetteredMessagesTo": "target" } },
                    { "Name": "target" }
                  ],
                  "Topics": [{
                    "Name": "events",
                    "Subscriptions": [{
                      "Name": "workers",
                      "Properties": { "ForwardTo": "target", "ForwardDeadLetteredMessagesTo": "target" }
                    }]
                  }]
                }]
              }
            }
            """
        );
        using var store = new QueueMetadataStore();
        store.SeedQueues(config, _ => throw new Xunit.Sdk.XunitException("Unexpected warning."));
        var preview = new ConfigurationPreview(store);
        var export = preview.Export();
        Assert.Empty(export.Warnings);
        Assert.Empty(preview.Compare(export.Json));
    }

    [Fact]
    public async Task Config_seeded_queue_and_subscription_forwarding_routes_in_order()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Queues": [
                    { "Name": "seed-source", "Properties": { "ForwardTo": "seed-target" } },
                    { "Name": "seed-target" },
                    { "Name": "event-sink" }
                  ],
                  "Topics": [{
                    "Name": "seed-events",
                    "Subscriptions": [{
                      "Name": "relay",
                      "Properties": { "ForwardTo": "event-sink" }
                    }]
                  }]
                }]
              }
            }
            """
        );
        using var store = new QueueMetadataStore();
        store.SeedQueues(config, _ =>
            throw new Xunit.Sdk.XunitException("Configured forwarding must seed cleanly.")
        );
        var port = GetFreeLoopbackPort();
        using var host = new AmqpHost(port, store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);

        await using var queueSender = client.CreateSender("seed-source");
        await using var queueReceiver = client.CreateReceiver("seed-target");
        var queueBodies = Enumerable.Range(0, 6).Select(index => $"seed-{index}").ToArray();
        await queueSender.SendMessagesAsync(
            queueBodies.Select(body => new ServiceBusMessage(body)),
            ct
        );
        var queued = await ReceiveInOrderAsync(queueReceiver, queueBodies.Length, ct);
        Assert.Equal(queueBodies, queued.Select(message => message.Body.ToString()));
        foreach (var message in queued)
        {
            await queueReceiver.CompleteMessageAsync(message, ct);
        }

        await using var eventSender = client.CreateSender("seed-events");
        await using var eventSink = client.CreateReceiver("event-sink");
        var eventBodies = Enumerable.Range(0, 6).Select(index => $"seed-event-{index}").ToArray();
        await eventSender.SendMessagesAsync(
            eventBodies.Select(body => new ServiceBusMessage(body)),
            ct
        );
        var events = await ReceiveInOrderAsync(eventSink, eventBodies.Length, ct);
        Assert.Equal(eventBodies, events.Select(message => message.Body.ToString()));
        foreach (var message in events)
        {
            await eventSink.CompleteMessageAsync(message, ct);
        }
    }

    [Fact]
    public async Task Subscription_dead_letter_forwarding_supports_queue_and_topic_targets_in_order()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);

        await admin.CreateQueueAsync("subscription-dlq-target", ct);
        await admin.CreateTopicAsync("subscription-events", ct);
        await admin.CreateSubscriptionAsync(
            new CreateSubscriptionOptions("subscription-events", "workers")
            {
                ForwardDeadLetteredMessagesTo = "subscription-dlq-target",
            },
            ct
        );
        await using var sender = client.CreateSender("subscription-events");
        await using var workers = client.CreateReceiver("subscription-events", "workers");
        await using var queueTarget = client.CreateReceiver("subscription-dlq-target");
        var bodies = Enumerable.Range(0, 8).Select(index => $"sub-dead-{index}").ToArray();
        await sender.SendMessagesAsync(bodies.Select(body => new ServiceBusMessage(body)), ct);
        for (var index = 0; index < bodies.Length; index++)
        {
            var message = await workers.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(message);
            Assert.Equal(bodies[index], message.Body.ToString());
            await workers.DeadLetterMessageAsync(
                message,
                $"sub-poison-{index}",
                cancellationToken: ct
            );
        }
        var queueForwarded = await ReceiveInOrderAsync(queueTarget, bodies.Length, ct);
        Assert.Equal(bodies, queueForwarded.Select(message => message.Body.ToString()));
        for (var index = 0; index < queueForwarded.Count; index++)
        {
            Assert.Equal($"sub-poison-{index}", queueForwarded[index].DeadLetterReason);
            Assert.Equal(
                "subscription-events/Subscriptions/workers",
                queueForwarded[index].DeadLetterSource
            );
            await queueTarget.CompleteMessageAsync(queueForwarded[index], ct);
        }

        await admin.CreateTopicAsync("dlq-topic", ct);
        await admin.CreateSubscriptionAsync("dlq-topic", "sink", ct);
        await admin.CreateTopicAsync("topic-dlq-source", ct);
        await admin.CreateSubscriptionAsync(
            new CreateSubscriptionOptions("topic-dlq-source", "workers")
            {
                MaxDeliveryCount = 1,
                ForwardDeadLetteredMessagesTo = "dlq-topic",
            },
            ct
        );
        await using var topicSender = client.CreateSender("topic-dlq-source");
        await using var topicWorkers = client.CreateReceiver("topic-dlq-source", "workers");
        await using var topicTarget = client.CreateReceiver("dlq-topic", "sink");
        var topicBodies = Enumerable.Range(0, 5).Select(index => $"topic-dead-{index}").ToArray();
        await topicSender.SendMessagesAsync(
            topicBodies.Select(body => new ServiceBusMessage(body)),
            ct
        );
        for (var index = 0; index < topicBodies.Length; index++)
        {
            var message = await topicWorkers.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(message);
            Assert.Equal(topicBodies[index], message.Body.ToString());
            await topicWorkers.AbandonMessageAsync(message, cancellationToken: ct);
        }
        var topicForwarded = await ReceiveInOrderAsync(topicTarget, topicBodies.Length, ct);
        Assert.Equal(topicBodies, topicForwarded.Select(message => message.Body.ToString()));
        Assert.All(topicForwarded, message =>
        {
            Assert.Equal("MaxDeliveryCountExceeded", message.DeadLetterReason);
            Assert.Equal("topic-dlq-source/Subscriptions/workers", message.DeadLetterSource);
        });
        foreach (var message in topicForwarded)
        {
            await topicTarget.CompleteMessageAsync(message, ct);
        }
    }

    [Fact]
    public async Task Forwarding_rolls_back_without_losing_the_source_on_storage_failure()
    {
        var work = Directory.CreateTempSubdirectory("sbl-forward-fail-");
        var path = Path.Combine(work.FullName, "broker.db");
        try
        {
            using var store = new QueueMetadataStore(path);
            var port = GetFreeLoopbackPort();
            using var host = new AmqpHost(port, store);
            host.Start();
            await using var server = await QueueAdministrationServer.StartAsync(
                store,
                isReady: () => host.IsReady
            );
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var ct = timeout.Token;
            var admin = CreateAdminClient(server.Port);
            await using var client = CreateClient(port);
            await admin.CreateQueueAsync(new CreateQueueOptions("failure-target"), ct);
            await admin.CreateQueueAsync(
                new CreateQueueOptions("failure-source") { ForwardTo = "failure-target" },
                ct
            );
            await admin.CreateQueueAsync(
                new CreateQueueOptions("failure-dead-source")
                {
                    ForwardDeadLetteredMessagesTo = "failure-target",
                },
                ct
            );

            using var database = new Microsoft.Data.Sqlite.SqliteConnection(
                new Microsoft.Data.Sqlite.SqliteConnectionStringBuilder
                {
                    DataSource = path,
                    Pooling = false,
                }.ToString()
            );
            database.Open();
            using (var trigger = database.CreateCommand())
            {
                trigger.CommandText = """
                    CREATE TRIGGER fail_target_insert BEFORE INSERT ON queue_messages
                    WHEN NEW.queue_name = 'FAILURE-TARGET'
                    BEGIN SELECT RAISE(ABORT, 'target write failed'); END;
                    """;
                trigger.ExecuteNonQuery();
            }

            await using var sender = client.CreateSender("failure-source");
            await using var target = client.CreateReceiver("failure-target");
            await using var source = client.CreateReceiver("failure-source");
            await Reject(() => sender.SendMessageAsync(new ServiceBusMessage("rollback"), ct));
            Assert.Null(await target.PeekMessageAsync(cancellationToken: ct));
            Assert.Null(await source.PeekMessageAsync(cancellationToken: ct));

            await using var deadSender = client.CreateSender("failure-dead-source");
            await using var deadSource = client.CreateReceiver("failure-dead-source");
            await deadSender.SendMessageAsync(new ServiceBusMessage("keep-dead"), ct);
            var deadMessage = await deadSource.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(deadMessage);
            await Reject(() =>
                deadSource.DeadLetterMessageAsync(deadMessage, "retry-dead", cancellationToken: ct)
            );

            using (var drop = database.CreateCommand())
            {
                drop.CommandText = "DROP TRIGGER fail_target_insert;";
                drop.ExecuteNonQuery();
            }

            await sender.SendMessageAsync(new ServiceBusMessage("retry"), ct);
            var delivered = await target.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(delivered);
            Assert.Equal("retry", delivered.Body.ToString());
            await target.CompleteMessageAsync(delivered, ct);

            await deadSource.DeadLetterMessageAsync(
                deadMessage,
                "retry-dead",
                cancellationToken: ct
            );
            var forwarded = await target.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(forwarded);
            Assert.Equal("keep-dead", forwarded.Body.ToString());
            Assert.Equal("retry-dead", forwarded.DeadLetterReason);
            Assert.Equal("failure-dead-source", forwarded.DeadLetterSource);
            await target.CompleteMessageAsync(forwarded, ct);
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Dead_letter_source_survives_chained_forwarding_and_updates_when_dead_lettered_again()
    {
        var config = Broker.Configuration.ConfigJsonParser.Parse(
            """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "local",
                  "Queues": [
                    { "Name": "dlq-origin", "Properties": { "ForwardDeadLetteredMessagesTo": "relay-queue" } },
                    { "Name": "relay-queue", "Properties": { "ForwardTo": "relay-topic" } },
                    { "Name": "final-queue", "Properties": { "ForwardDeadLetteredMessagesTo": "second-sink" } },
                    { "Name": "second-sink" }
                  ],
                  "Topics": [{
                    "Name": "relay-topic",
                    "Subscriptions": [{
                      "Name": "relay-sub",
                      "Properties": { "ForwardTo": "final-queue" },
                      "Rules": [{
                        "Name": "tag",
                        "Properties": {
                          "FilterType": "Sql",
                          "SqlFilter": { "SqlExpression": "1=1" },
                          "Action": { "SqlExpression": "SET relayed = true" }
                        }
                      }]
                    }]
                  }]
                }]
              }
            }
            """
        );
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        store.SeedQueues(config, _ => throw new Xunit.Sdk.XunitException("Unexpected warning."));
        using var host = new AmqpHost(port, store);
        host.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        await using var client = CreateClient(port);

        await using var sender = client.CreateSender("dlq-origin");
        await using var origin = client.CreateReceiver("dlq-origin");
        await using var finalReceiver = client.CreateReceiver("final-queue");
        await using var secondSink = client.CreateReceiver("second-sink");

        await sender.SendMessageAsync(new ServiceBusMessage("chained-dlq"), ct);
        var incoming = await origin.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(incoming);
        await origin.DeadLetterMessageAsync(incoming, "first-hop", "origin", ct);

        var relayed = await finalReceiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(relayed);
        Assert.Equal("chained-dlq", relayed.Body.ToString());
        Assert.Equal("first-hop", relayed.DeadLetterReason);
        Assert.Equal("dlq-origin", relayed.DeadLetterSource);
        Assert.Equal(true, relayed.ApplicationProperties["relayed"]);

        await finalReceiver.DeadLetterMessageAsync(relayed, "second-hop", "final", ct);
        var redelivered = await secondSink.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(redelivered);
        Assert.Equal("second-hop", redelivered.DeadLetterReason);
        Assert.Equal("final-queue", redelivered.DeadLetterSource);
        await secondSink.CompleteMessageAsync(redelivered, ct);
    }

    [Fact]
    public async Task Dead_letter_source_is_set_on_ttl_expiry_forwarding()
    {
        var port = GetFreeLoopbackPort();
        using var store = new QueueMetadataStore();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, isReady: () =>
            host.IsReady
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var admin = CreateAdminClient(server.Port);
        await using var client = CreateClient(port);

        await admin.CreateQueueAsync("ttl-dlq-target", ct);
        await admin.CreateQueueAsync(
            new CreateQueueOptions("ttl-dlq-source")
            {
                DeadLetteringOnMessageExpiration = true,
                ForwardDeadLetteredMessagesTo = "ttl-dlq-target",
            },
            ct
        );

        await using var sender = client.CreateSender("ttl-dlq-source");
        await using var sourceDlq = client.CreateReceiver(
            "ttl-dlq-source",
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter }
        );
        await using var target = client.CreateReceiver("ttl-dlq-target");
        await sender.SendMessageAsync(
            new ServiceBusMessage("expiring") { TimeToLive = TimeSpan.FromMilliseconds(150) },
            ct
        );

        await Task.Delay(TimeSpan.FromMilliseconds(250), ct);
        Assert.Null(await sourceDlq.PeekMessageAsync(cancellationToken: ct));

        var expired = await target.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(expired);
        Assert.Equal("expiring", expired.Body.ToString());
        Assert.Equal("MessageTimeToLiveExpired", expired.DeadLetterReason);
        Assert.Equal("ttl-dlq-source", expired.DeadLetterSource);
        await target.CompleteMessageAsync(expired, ct);
    }

    private static async Task<List<ServiceBusReceivedMessage>> ReceiveInOrderAsync(
        ServiceBusReceiver receiver,
        int count,
        CancellationToken cancellationToken
    )
    {
        var received = new List<ServiceBusReceivedMessage>(count);
        while (received.Count < count)
        {
            var batch = await receiver.ReceiveMessagesAsync(
                count - received.Count,
                TimeSpan.FromSeconds(5),
                cancellationToken
            );
            Assert.NotEmpty(batch);
            received.AddRange(batch);
        }
        return received;
    }

    private static async Task Reject(Func<Task> operation)
    {
        var exception = await Record.ExceptionAsync(operation);
        Assert.NotNull(exception);
        Assert.True(
            exception is ServiceBusException or ArgumentException or InvalidOperationException,
            $"Expected a Service Bus or administration rejection, got {exception.GetType().Name}: {exception.Message}"
        );
    }

    private static ServiceBusAdministrationClient CreateAdminClient(int port) =>
        new(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) },
            }
        );

    private static ServiceBusClient CreateClient(int port) =>
        new(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
            }
        );

    private static int GetFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
