using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class TestingAssertionsAndFlowTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task InspectionAndWait_SupportQueuesSubscriptionsManualTimeAndDiagnostics()
    {
        var start = DateTimeOffset.UtcNow;
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = start);
        await host.Administration.CreateQueueAsync(new CreateQueueOptions("orders")
        {
            DeadLetteringOnMessageExpiration = true
        });
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        var message = new ServiceBusMessage("hello")
        {
            MessageId = "msg-1",
            CorrelationId = "corr-1",
            Subject = "subject-1",
            ContentType = "text/plain",
            ReplyTo = "reply-queue",
            ReplyToSessionId = "reply-session",
            PartitionKey = "pk-1",
            ApplicationProperties =
            {
                ["Kind"] = "order",
                ["Source"] = "unit-test"
            }
        };
        await sender.SendMessageAsync(message);

        var inspected = Assert.Single(await host.GetMessagesAsync("orders"));
        Assert.Equal("msg-1", inspected.MessageId);
        Assert.Equal("corr-1", inspected.CorrelationId);
        Assert.Equal("subject-1", inspected.Subject);
        Assert.Equal("text/plain", inspected.ContentType);
        Assert.Equal("reply-queue", inspected.ReplyTo);
        Assert.Equal("reply-session", inspected.ReplyToSessionId);
        Assert.Equal("pk-1", inspected.PartitionKey);
        Assert.Equal(TestMessageState.Active, inspected.State);
        Assert.Equal(0, inspected.DeliveryCount);
        Assert.Equal(start, inspected.EnqueuedTime);
        Assert.Equal("hello", inspected.Body.ToString());
        Assert.Equal("order", inspected.ApplicationProperties["Kind"]);
        Assert.Equal("unit-test", inspected.ApplicationProperties["Source"]);

        // Inspection is non-consuming and never locks the message.
        Assert.Single(await host.GetMessagesAsync("orders"));
        var received = await receiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(received);
        Assert.Equal("hello", received.Body.ToString());
        var locked = Assert.Single(await host.GetMessagesAsync("orders"));
        Assert.Equal(TestMessageState.Locked, locked.State);
        Assert.Equal(1, locked.DeliveryCount);
        await receiver.AbandonMessageAsync(received);
        var active = Assert.Single(await host.GetMessagesAsync("orders"));
        Assert.Equal(TestMessageState.Active, active.State);
        Assert.Equal(1, active.DeliveryCount);
        var completed = await receiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(completed);
        await receiver.CompleteMessageAsync(completed);

        // A concurrent background send wakes an event-driven wait.
        var backgroundWait = host.WaitForMessageAsync("orders", m => m.MessageId == "bg-1");
        await Task.Delay(100);
        await sender.SendMessageAsync(new ServiceBusMessage("background") { MessageId = "bg-1" });
        var background = await backgroundWait;
        Assert.Equal("background", background.Body.ToString());

        // Timeouts include actionable broker state descriptions.
        var timeout = await Assert.ThrowsAsync<TimeoutException>(() =>
            host.WaitForMessageAsync("orders", m => m.MessageId == "missing", TimeSpan.FromMilliseconds(150)));
        Assert.Contains("bg-1", timeout.Message);
        Assert.Contains("Active=1", timeout.Message);

        // Manual time activates scheduled messages and wakes WaitForMessageAsync without real-time sleep.
        var scheduledFor = host.UtcNow.AddHours(2);
        await sender.ScheduleMessageAsync(new ServiceBusMessage("scheduled") { MessageId = "sched-1" }, scheduledFor);
        var scheduled = await host.WaitForMessageAsync("orders", m => m.MessageId == "sched-1", TimeSpan.Zero);
        Assert.Equal(TestMessageState.Scheduled, scheduled.State);
        Assert.Equal(
            DateTimeOffset.FromUnixTimeMilliseconds(scheduledFor.ToUnixTimeMilliseconds()),
            scheduled.ScheduledEnqueueTime);
        var activationWait = host.WaitForMessageAsync(
            "orders",
            m => m.MessageId == "sched-1" && m.State == TestMessageState.Active,
            Wait);
        host.AdvanceTime(TimeSpan.FromHours(2));
        var activated = await activationWait;
        Assert.Equal(TestMessageState.Active, activated.State);

        // Manual time drives TTL expiry into the dead-letter subqueue.
        await sender.SendMessageAsync(new ServiceBusMessage("expiring")
        {
            MessageId = "ttl-1",
            TimeToLive = TimeSpan.FromSeconds(30)
        });
        var deadLetterWait = host.WaitForMessageAsync(
            "orders",
            m => m.MessageId == "ttl-1",
            Wait,
            TestSubQueue.DeadLetter);
        host.AdvanceTime(TimeSpan.FromMinutes(1));
        var dead = await deadLetterWait;
        Assert.Equal(TestMessageState.DeadLettered, dead.State);
        Assert.Equal("MessageTimeToLiveExpired", dead.DeadLetterReason);
        Assert.Equal("Message TTL elapsed.", dead.DeadLetterErrorDescription);

        // Topic subscriptions can be addressed by path, tuple-like overload, or TestEntity.
        await host.Administration.CreateTopicAsync("events");
        await host.Administration.CreateSubscriptionAsync("events", "west");
        await using var topicSender = client.CreateSender("events");
        await topicSender.SendMessageAsync(new ServiceBusMessage("event-body") { MessageId = "event-1" });
        var byPath = Assert.Single(await host.GetMessagesAsync("events/Subscriptions/west"));
        var byPair = Assert.Single(await host.GetMessagesAsync("events", "west"));
        var byEntity = Assert.Single(await host.GetMessagesAsync(TestEntity.CreateSubscription("events", "west")));
        Assert.Equal("event-body", byPath.Body.ToString());
        Assert.Equal("event-1", byPair.MessageId);
        Assert.Equal("event-1", byEntity.MessageId);
        var waited = await host.WaitForMessageAsync(
            "events",
            "west",
            m => m.MessageId == "event-1",
            TimeSpan.Zero);
        Assert.Equal("event-body", waited.Body.ToString());
    }

    [Fact]
    public async Task AssertDeadLettered_HandlesExplicitTtlReasonMismatchAndActiveDiagnostics()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = DateTimeOffset.UtcNow);
        await host.Administration.CreateQueueAsync(new CreateQueueOptions("orders")
        {
            DeadLetteringOnMessageExpiration = true
        });
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        await sender.SendMessageAsync(new ServiceBusMessage("explicit") { MessageId = "explicit-1" });
        var received = await receiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(received);
        await receiver.DeadLetterMessageAsync(received, "manual-reason", "bad content");
        var dead = await host.AssertDeadLetteredAsync("orders", "explicit-1", "manual-reason");
        Assert.Equal("explicit", dead.Body.ToString());
        Assert.Equal(TestMessageState.DeadLettered, dead.State);
        Assert.Equal("manual-reason", dead.DeadLetterReason);
        Assert.Equal("bad content", dead.DeadLetterErrorDescription);
        Assert.Equal(0, dead.DeliveryCount);
        Assert.Null(dead.DeadLetterSource);
        Assert.Empty(await host.GetMessagesAsync("orders"));
        Assert.Single(await host.GetMessagesAsync("orders", TestSubQueue.DeadLetter));

        // A wrong dead-letter reason is reported with actual and expected values.
        await sender.SendMessageAsync(new ServiceBusMessage("mismatch") { MessageId = "mismatch-1" });
        var mismatchReceived = await receiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(mismatchReceived);
        await receiver.DeadLetterMessageAsync(mismatchReceived, "actual-reason", "detail");
        var mismatch = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.AssertDeadLetteredAsync("orders", "mismatch-1", "expected-reason"));
        Assert.Contains("actual-reason", mismatch.Message);
        Assert.Contains("expected-reason", mismatch.Message);

        // A message still in the main queue is called out explicitly.
        await sender.SendMessageAsync(new ServiceBusMessage("active") { MessageId = "active-1" });
        var stillActive = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.AssertDeadLetteredAsync("orders", "active-1", "whatever", TimeSpan.Zero));
        Assert.Contains("still in the main queue", stillActive.Message);
        Assert.Contains("active-1", stillActive.Message);
        Assert.Contains("Active", stillActive.Message);

        var missing = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.AssertDeadLetteredAsync("orders", "missing-1", null, TimeSpan.FromMilliseconds(100)));
        Assert.Contains("not found in the dead-letter queue", missing.Message);

        // Manual time TTL expiry wakes the waiter and lands in the DLQ with the expected reason.
        await sender.SendMessageAsync(new ServiceBusMessage("expiring")
        {
            MessageId = "ttl-1",
            TimeToLive = TimeSpan.FromSeconds(30)
        });
        var ttlAssertion = host.AssertDeadLetteredAsync(
            "orders",
            "ttl-1",
            "MessageTimeToLiveExpired",
            Wait);
        host.AdvanceTime(TimeSpan.FromMinutes(1));
        var ttlDead = await ttlAssertion;
        Assert.Equal("expiring", ttlDead.Body.ToString());
        Assert.Equal("Message TTL elapsed.", ttlDead.DeadLetterErrorDescription);

        // Subscription dead letters work through paths and (topic, subscription) overloads.
        await host.Administration.CreateTopicAsync("events");
        await host.Administration.CreateSubscriptionAsync("events", "west");
        await using var topicSender = client.CreateSender("events");
        await using var subscriptionReceiver = client.CreateReceiver("events", "west");
        await topicSender.SendMessageAsync(new ServiceBusMessage("sub") { MessageId = "sub-1" });
        var subscriptionMessage = await subscriptionReceiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(subscriptionMessage);
        await subscriptionReceiver.DeadLetterMessageAsync(subscriptionMessage, "sub-reason", "sub detail");
        var subscriptionDead = await host.AssertDeadLetteredAsync("events", "west", "sub-1", "sub-reason");
        Assert.Equal("sub-reason", subscriptionDead.DeadLetterReason);
        Assert.Equal("sub detail", subscriptionDead.DeadLetterErrorDescription);
    }

    [Fact]
    public async Task FlowTrace_RecordsTopicRuleSubscriptionForwardingAndDeadLetterForwarding()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = DateTimeOffset.UtcNow);
        await host.Administration.CreateQueueAsync("work");
        await host.Administration.CreateQueueAsync("audit");
        await host.Administration.CreateTopicAsync("events");
        await host.Administration.CreateSubscriptionAsync(new CreateSubscriptionOptions("events", "west")
        {
            ForwardTo = "work"
        });
        await host.Administration.DeleteRuleAsync("events", "west", "$Default");
        await host.Administration.CreateRuleAsync("events", "west", new CreateRuleOptions(
            "orders",
            new SqlRuleFilter("user.Kind = 'order'"))
        {
            Action = new SqlRuleAction("SET routed = true")
        });
        var work = (await host.Administration.GetQueueAsync("work")).Value;
        work.ForwardDeadLetteredMessagesTo = "audit";
        await host.Administration.UpdateQueueAsync(work);

        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("events");
        await using var workReceiver = client.CreateReceiver("work");
        await sender.SendMessageAsync(new ServiceBusMessage("payload")
        {
            MessageId = "flow-1",
            CorrelationId = "flow-corr",
            Subject = "order",
            ApplicationProperties = { ["Kind"] = "order" }
        });

        var routed = await host.WaitForMessageAsync("work", m => m.MessageId == "flow-1", Wait);
        Assert.Equal("payload", routed.Body.ToString());
        Assert.Equal(true, routed.ApplicationProperties["routed"]);
        var received = await workReceiver.ReceiveMessageAsync(Wait);
        Assert.NotNull(received);
        Assert.Equal("flow-1", received.MessageId);
        await workReceiver.DeadLetterMessageAsync(received, "poison", "bad payload");

        var audited = await host.WaitForMessageAsync("audit", m => m.MessageId == "flow-1", Wait);
        Assert.Equal("payload", audited.Body.ToString());
        Assert.Equal("poison", audited.DeadLetterReason);
        Assert.Equal("bad payload", audited.DeadLetterErrorDescription);
        Assert.Equal("work", audited.DeadLetterSource);

        var flow = await host.TraceMessageFlowAsync(
            "flow-1",
            trace => trace.Contains(MessageFlowStepKind.DeadLetterForwarded));
        Assert.Equal("flow-1", flow.MessageId);
        Assert.Equal("flow-corr", flow.CorrelationId);
        Assert.Contains("flow-1", flow.MessageIds);
        Assert.Equal(
            [
                MessageFlowStepKind.Published,
                MessageFlowStepKind.RuleMatched,
                MessageFlowStepKind.Forwarded,
                MessageFlowStepKind.Enqueued,
                MessageFlowStepKind.Received,
                MessageFlowStepKind.DeadLettered,
                MessageFlowStepKind.DeadLetterForwarded,
                MessageFlowStepKind.Enqueued,
            ],
            flow.Steps.Select(step => step.Kind));

        var published = flow.Steps[0];
        Assert.Equal("events", published.TargetEntity);

        var rule = Assert.Single(flow.Steps, step =>
            step.Kind == MessageFlowStepKind.RuleMatched && step.Subscription == "west");
        Assert.Equal("events", rule.Topic);
        Assert.Equal("events", rule.SourceEntity);
        Assert.Equal("events/Subscriptions/west", rule.TargetEntity);
        Assert.Equal("orders", rule.RuleName);
        Assert.Equal("SET routed = true", rule.Action);

        var forward = Assert.Single(flow.Steps, step =>
            step.Kind == MessageFlowStepKind.Forwarded && step.TargetEntity == "work");
        Assert.Equal("events/Subscriptions/west", forward.SourceEntity);

        var deadLettered = Assert.Single(flow.Steps, step =>
            step.Kind == MessageFlowStepKind.DeadLettered && step.TargetEntity == "work");
        Assert.Equal("poison", deadLettered.Reason);
        Assert.Equal("bad payload", deadLettered.Detail);

        var deadLetterForward = Assert.Single(flow.Steps, step =>
            step.Kind == MessageFlowStepKind.DeadLetterForwarded && step.TargetEntity == "audit");
        Assert.Equal("work", deadLetterForward.SourceEntity);
        Assert.Equal("poison", deadLetterForward.Reason);
        Assert.Equal("bad payload", deadLetterForward.Detail);
        Assert.Contains(flow.Steps, step =>
            step.Kind == MessageFlowStepKind.Received && step.TargetEntity == "work");
        Assert.Contains(flow.Steps, step =>
            step.Kind == MessageFlowStepKind.Enqueued && step.TargetEntity == "audit");
        Assert.True(host.TryGetMessageFlow("flow-1", out MessageFlowTrace lookedUp));
        Assert.Equal(flow.FlowId, lookedUp.FlowId);
        Assert.Contains(host.GetMessageFlows(), trace => trace.FlowId == flow.FlowId);
    }

    [Fact]
    public async Task FlowTrace_SurvivesRuleMessageIdRewriteAndCanBeDisabled()
    {
        await using var host = await ServiceBusLiteHost.StartAsync(o => o.InitialTime = DateTimeOffset.UtcNow);
        await host.Administration.CreateTopicAsync("rewrite-events");
        await host.Administration.CreateSubscriptionAsync("rewrite-events", "rewriter");
        await host.Administration.DeleteRuleAsync("rewrite-events", "rewriter", "$Default");
        await host.Administration.CreateRuleAsync("rewrite-events", "rewriter", new CreateRuleOptions(
            "rename",
            new SqlRuleFilter("1=1"))
        {
            Action = new SqlRuleAction("SET sys.MessageId = 'rewritten-1'")
        });
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("rewrite-events");
        await sender.SendMessageAsync(new ServiceBusMessage("payload") { MessageId = "original-1" });
        var waited = await host.WaitForMessageAsync(
            "rewrite-events/Subscriptions/rewriter",
            m => m.MessageId == "rewritten-1",
            Wait);
        Assert.Equal("payload", waited.Body.ToString());

        var original = host.GetMessageFlow("original-1");
        var rewritten = host.GetMessageFlow("rewritten-1");
        Assert.Equal(original.FlowId, rewritten.FlowId);
        Assert.Contains("original-1", original.MessageIds);
        Assert.Contains("rewritten-1", original.MessageIds);
        Assert.Contains(original.Steps, step => step.Kind == MessageFlowStepKind.Enqueued && step.MessageId == "rewritten-1");
        Assert.Equal(
            original.Steps.Select(step => step.Kind),
            rewritten.Steps.Select(step => step.Kind));

        await using var disabled = await ServiceBusLiteHost.StartAsync(o => o.EnableFlowTracing = false);
        Assert.False(disabled.FlowTracingEnabled);
        Assert.Throws<InvalidOperationException>(() => disabled.GetMessageFlow("anything"));
    }
}
