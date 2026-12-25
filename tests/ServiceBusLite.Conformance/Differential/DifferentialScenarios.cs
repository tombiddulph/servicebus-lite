using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Xunit;
using AdminSqlRuleAction = Azure.Messaging.ServiceBus.Administration.SqlRuleAction;
using AdminSqlRuleFilter = Azure.Messaging.ServiceBus.Administration.SqlRuleFilter;

namespace ServiceBusLite.Conformance.Differential;

/// <summary>
/// Observable lifecycle scenarios shared by local memory/SQLite tests and opt-in reference
/// targets. Timing values use explicit tolerances and generated identifiers (sequence numbers,
/// lock tokens, timestamps) are checked for invariants rather than exact equality.
/// </summary>
public static class DifferentialScenarios
{
    private static readonly TimeSpan ReceiveTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan LockDuration = TimeSpan.FromSeconds(5);

    public static async Task LockExpiryAndRenewalAsync(
        DifferentialTarget target,
        CancellationToken cancellationToken)
    {
        var queue = await target.CreateQueueAsync("lock",
            options => options.LockDuration = LockDuration, cancellationToken);
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        var body = $"{target.RunId}:lock";
        var messageId = $"{target.RunId}-lock";

        await sender.SendMessageAsync(new ServiceBusMessage(body) { MessageId = messageId }, cancellationToken);
        var first = await OutcomeAssert.ReceiveAsync(receiver, ReceiveTimeout, cancellationToken);
        Assert.Equal(messageId, first.MessageId);
        Assert.Equal(body, first.Body.ToString());
        Assert.Equal(1, first.DeliveryCount);
        OutcomeAssert.Within(first.LockedUntil - DateTimeOffset.UtcNow, LockDuration,
            TimeSpan.FromSeconds(2), "initial lock duration");

        var originalLockedUntil = first.LockedUntil;
        await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
        var beforeRenew = DateTimeOffset.UtcNow;
        await receiver.RenewMessageLockAsync(first, cancellationToken);
        Assert.True(first.LockedUntil > originalLockedUntil);
        OutcomeAssert.Within(first.LockedUntil - beforeRenew, LockDuration,
            TimeSpan.FromSeconds(2), "renewed lock duration");

        var untilExpiry = first.LockedUntil - DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(750);
        if (untilExpiry > TimeSpan.Zero)
        {
            await Task.Delay(untilExpiry, cancellationToken);
        }

        await OutcomeAssert.FailureAsync(
            () => receiver.CompleteMessageAsync(first, cancellationToken),
            ServiceBusFailureReason.MessageLockLost);

        var redelivery = await OutcomeAssert.ReceiveAsync(receiver, ReceiveTimeout, cancellationToken);
        Assert.Equal(messageId, redelivery.MessageId);
        Assert.Equal(body, redelivery.Body.ToString());
        Assert.Equal(first.SequenceNumber, redelivery.SequenceNumber);
        Assert.Equal(2, redelivery.DeliveryCount);
        Assert.NotEqual(first.LockToken, redelivery.LockToken);
        await receiver.CompleteMessageAsync(redelivery, cancellationToken);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: cancellationToken));
    }

    public static async Task DeferredRetrievalAsync(
        DifferentialTarget target,
        CancellationToken cancellationToken)
    {
        var queue = await target.CreateQueueAsync("deferred", configure: null, cancellationToken);
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        var firstId = $"{target.RunId}-first";
        var secondId = $"{target.RunId}-second";

        await sender.SendMessagesAsync(
        [
            new ServiceBusMessage($"{target.RunId}:first") { MessageId = firstId },
            new ServiceBusMessage($"{target.RunId}:second") { MessageId = secondId }
        ], cancellationToken);
        var received = new List<ServiceBusReceivedMessage>(2);
        for (var index = 0; index < 2; index++)
        {
            var message = await OutcomeAssert.ReceiveAsync(receiver, ReceiveTimeout, cancellationToken);
            await receiver.DeferMessageAsync(message, cancellationToken: cancellationToken);
            received.Add(message);
        }
        var byId = received.ToDictionary(message => message.MessageId);
        Assert.Contains(firstId, byId.Keys);
        Assert.Contains(secondId, byId.Keys);

        var peekedDeferred = await receiver.PeekMessageAsync(cancellationToken: cancellationToken);
        Assert.NotNull(peekedDeferred);
        Assert.Equal(ServiceBusMessageState.Deferred, peekedDeferred.State);

        long[] requested =
        [
            byId[secondId].SequenceNumber,
            byId[firstId].SequenceNumber
        ];
        var deferred = await receiver.ReceiveDeferredMessagesAsync(requested, cancellationToken);
        Assert.Equal(2, deferred.Count);
        Assert.Equal(requested.Order(), deferred.Select(message => message.SequenceNumber).Order());
        Assert.Equal($"{target.RunId}:first",
            deferred.Single(message => message.MessageId == firstId).Body.ToString());
        Assert.Equal($"{target.RunId}:second",
            deferred.Single(message => message.MessageId == secondId).Body.ToString());
        foreach (var message in deferred)
        {
            await receiver.CompleteMessageAsync(message, cancellationToken);
        }

        await OutcomeAssert.FailureAsync(
            () => receiver.ReceiveDeferredMessageAsync(long.MaxValue, cancellationToken),
            ServiceBusFailureReason.MessageNotFound);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: cancellationToken));
    }

    public static async Task DeadLetterSettlementAsync(
        DifferentialTarget target,
        CancellationToken cancellationToken)
    {
        var queue = await target.CreateQueueAsync("dlq", configure: null, cancellationToken);
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        await using var deadLetters = client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter
        });
        var body = $"{target.RunId}:poison";
        var messageId = $"{target.RunId}-dlq";

        await sender.SendMessageAsync(new ServiceBusMessage(body) { MessageId = messageId }, cancellationToken);
        var message = await OutcomeAssert.ReceiveAsync(receiver, ReceiveTimeout, cancellationToken);
        await receiver.DeadLetterMessageAsync(
            message, "SyntheticInvalidPayload", "Differential conformance scenario", cancellationToken);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: cancellationToken));

        var dead = await OutcomeAssert.ReceiveAsync(deadLetters, ReceiveTimeout, cancellationToken);
        Assert.Equal(body, dead.Body.ToString());
        Assert.Equal("SyntheticInvalidPayload", dead.DeadLetterReason);
        Assert.Equal("Differential conformance scenario", dead.DeadLetterErrorDescription);
        await deadLetters.AbandonMessageAsync(dead, cancellationToken: cancellationToken);

        var redelivered = await OutcomeAssert.ReceiveAsync(deadLetters, ReceiveTimeout, cancellationToken);
        Assert.Equal(dead.SequenceNumber, redelivered.SequenceNumber);
        Assert.Equal(body, redelivered.Body.ToString());
        Assert.Equal(2, redelivered.DeliveryCount);
        Assert.Equal("SyntheticInvalidPayload", redelivered.DeadLetterReason);
        Assert.Equal("Differential conformance scenario", redelivered.DeadLetterErrorDescription);
        await deadLetters.CompleteMessageAsync(redelivered, cancellationToken);
        Assert.Null(await deadLetters.PeekMessageAsync(cancellationToken: cancellationToken));
    }

    public static async Task TimeToLiveAsync(
        DifferentialTarget target,
        CancellationToken cancellationToken)
    {
        var queue = await target.CreateQueueAsync("ttl", options =>
        {
            options.DefaultMessageTimeToLive = TimeSpan.FromSeconds(30);
            options.DeadLetteringOnMessageExpiration = true;
        }, cancellationToken);
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        await using var deadLetters = client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter
        });

        await sender.SendMessageAsync(new ServiceBusMessage($"{target.RunId}:expire")
        {
            MessageId = $"{target.RunId}-expire",
            TimeToLive = TimeSpan.FromSeconds(3)
        }, cancellationToken);
        await sender.SendMessageAsync(new ServiceBusMessage($"{target.RunId}:keep")
        {
            MessageId = $"{target.RunId}-keep"
        }, cancellationToken);

        var dead = await OutcomeAssert.ReceiveAsync(deadLetters, TimeSpan.FromSeconds(8), cancellationToken);
        Assert.Equal($"{target.RunId}:expire", dead.Body.ToString());
        Assert.True(AcceptsTtlDeadLetterReason(target.Kind, dead.DeadLetterReason),
            $"Unexpected TTL dead-letter reason '{dead.DeadLetterReason}'.");

        var keep = await OutcomeAssert.ReceiveAsync(receiver, ReceiveTimeout, cancellationToken);
        Assert.Equal($"{target.RunId}:keep", keep.Body.ToString());
        Assert.Equal(1, keep.DeliveryCount);
        OutcomeAssert.Within(keep.ExpiresAt - keep.EnqueuedTime, TimeSpan.FromSeconds(30),
            TimeSpan.FromSeconds(5), "default entity TTL");
        await receiver.CompleteMessageAsync(keep, cancellationToken);
        await deadLetters.CompleteMessageAsync(dead, cancellationToken);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: cancellationToken));
        Assert.Null(await deadLetters.PeekMessageAsync(cancellationToken: cancellationToken));
    }

    public static async Task ScheduleCancellationAsync(
        DifferentialTarget target,
        CancellationToken cancellationToken)
    {
        var queue = await target.CreateQueueAsync("schedule", configure: null, cancellationToken);
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        var withSend = $"{target.RunId}:scheduled-by-send";
        var due = DateTimeOffset.UtcNow.AddSeconds(3);

        var cancelled = await sender.ScheduleMessageAsync(
            new ServiceBusMessage($"{target.RunId}:cancelled") { MessageId = $"{target.RunId}-cancelled" },
            due, cancellationToken);
        var kept = await sender.ScheduleMessageAsync(
            new ServiceBusMessage($"{target.RunId}:kept") { MessageId = $"{target.RunId}-kept" },
            due, cancellationToken);
        Assert.NotEqual(cancelled, kept);
        await sender.CancelScheduledMessageAsync(cancelled, cancellationToken);
        await sender.SendMessageAsync(new ServiceBusMessage(withSend)
        {
            MessageId = $"{target.RunId}-scheduled-by-send",
            ScheduledEnqueueTime = due.AddMilliseconds(500)
        }, cancellationToken);

        var peekedScheduled = await receiver.PeekMessageAsync(cancellationToken: cancellationToken);
        Assert.NotNull(peekedScheduled);
        Assert.Equal(kept, peekedScheduled.SequenceNumber);
        Assert.Equal(ServiceBusMessageState.Scheduled, peekedScheduled.State);

        var received = new List<ServiceBusReceivedMessage>();
        while (received.Count < 2)
        {
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), cancellationToken);
            Assert.NotNull(message);
            Assert.NotEqual($"{target.RunId}:cancelled", message.Body.ToString());
            await receiver.CompleteMessageAsync(message, cancellationToken);
            received.Add(message);
        }
        var bodies = received.Select(message => message.Body.ToString()).Order().ToArray();
        Assert.Equal(new[] { $"{target.RunId}:kept", withSend }.Order(), bodies);
        Assert.DoesNotContain(received, message => message.Body.ToString() == $"{target.RunId}:cancelled");
        var keptMessage = received.Single(message => message.Body.ToString() == $"{target.RunId}:kept");
        Assert.Equal(kept, keptMessage.SequenceNumber);
        Assert.True(DateTimeOffset.UtcNow >= due - TimeSpan.FromSeconds(1));
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: cancellationToken));
    }

    public static async Task TopicRoutingAsync(
        DifferentialTarget target,
        CancellationToken cancellationToken)
    {
        var admin = target.CreateAdmin();
        var topic = await target.CreateTopicAsync("routing", cancellationToken);
        await target.CreateSubscriptionAsync(topic, "all", configure: null, cancellationToken);
        await target.CreateSubscriptionAsync(topic, "west", configure: null, cancellationToken);
        await admin.DeleteRuleAsync(topic, "west", RuleProperties.DefaultRuleName, cancellationToken);
        await admin.CreateRuleAsync(topic, "west", new CreateRuleOptions(
            "western",
            new AdminSqlRuleFilter("user.region = 'west'"))
        {
            Action = new AdminSqlRuleAction("SET user.routed = 'yes'")
        }, cancellationToken);

        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(topic);
        await using var all = client.CreateReceiver(topic, "all");
        await using var west = client.CreateReceiver(topic, "west");
        var eastBody = $"{target.RunId}:east";
        var westBody = $"{target.RunId}:west";

        await sender.SendMessagesAsync(
        [
            new ServiceBusMessage(eastBody)
            {
                MessageId = $"{target.RunId}-east",
                ApplicationProperties = { ["region"] = "east" }
            },
            new ServiceBusMessage(westBody)
            {
                MessageId = $"{target.RunId}-west",
                ApplicationProperties = { ["region"] = "west" }
            }
        ], cancellationToken);

        var originalBodies = new List<string>(2);
        for (var index = 0; index < 2; index++)
        {
            var message = await OutcomeAssert.ReceiveAsync(all, ReceiveTimeout, cancellationToken);
            Assert.False(message.ApplicationProperties.ContainsKey("routed"));
            originalBodies.Add(message.Body.ToString());
            await all.CompleteMessageAsync(message, cancellationToken);
        }
        Assert.Equal(new[] { eastBody, westBody }.Order(), originalBodies.Order());

        var routed = await OutcomeAssert.ReceiveAsync(west, ReceiveTimeout, cancellationToken);
        Assert.Equal(westBody, routed.Body.ToString());
        Assert.Equal("west", routed.ApplicationProperties["region"]);
        Assert.Equal("yes", routed.ApplicationProperties["routed"]);
        await west.CompleteMessageAsync(routed, cancellationToken);
        Assert.Null(await west.PeekMessageAsync(cancellationToken: cancellationToken));
        Assert.Null(await all.PeekMessageAsync(cancellationToken: cancellationToken));
    }

    public static async Task SubscriptionUpdatesAsync(
        DifferentialTarget target,
        CancellationToken cancellationToken)
    {
        var admin = target.CreateAdmin();
        var topic = await target.CreateTopicAsync("sub-update", cancellationToken);
        await target.CreateSubscriptionAsync(topic, "workers",
            options =>
            {
                options.MaxDeliveryCount = 4;
                options.LockDuration = TimeSpan.FromSeconds(30);
            }, cancellationToken);
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(topic);
        await using var receiver = client.CreateReceiver(topic, "workers");
        var waitingBody = $"{target.RunId}:waiting";
        await sender.SendMessageAsync(new ServiceBusMessage(waitingBody)
        {
            MessageId = $"{target.RunId}-waiting"
        }, cancellationToken);
        var before = await receiver.PeekMessageAsync(cancellationToken: cancellationToken);
        Assert.NotNull(before);

        var settings = (await admin.GetSubscriptionAsync(topic, "workers", cancellationToken)).Value;
        settings.MaxDeliveryCount = 6;
        settings.LockDuration = TimeSpan.FromSeconds(45);
        await admin.UpdateSubscriptionAsync(settings, cancellationToken);
        var saved = (await admin.GetSubscriptionAsync(topic, "workers", cancellationToken)).Value;
        Assert.Equal(6, saved.MaxDeliveryCount);
        Assert.Equal(TimeSpan.FromSeconds(45), saved.LockDuration);
        var after = await receiver.PeekMessageAsync(before.SequenceNumber, cancellationToken);
        Assert.NotNull(after);
        Assert.Equal(before.SequenceNumber, after.SequenceNumber);

        var waiting = await OutcomeAssert.ReceiveAsync(receiver, ReceiveTimeout, cancellationToken);
        Assert.Equal(waitingBody, waiting.Body.ToString());
        Assert.Equal(1, waiting.DeliveryCount);
        OutcomeAssert.Within(waiting.LockedUntil - DateTimeOffset.UtcNow, TimeSpan.FromSeconds(45),
            TimeSpan.FromSeconds(5), "updated subscription lock duration");
        await receiver.CompleteMessageAsync(waiting, cancellationToken);

        await admin.DeleteRuleAsync(topic, "workers", RuleProperties.DefaultRuleName, cancellationToken);
        await admin.CreateRuleAsync(topic, "workers", new CreateRuleOptions(
            "priority",
            new AdminSqlRuleFilter("user.Priority >= 2"))
        {
            Action = new AdminSqlRuleAction("SET user.Route = 'high'")
        }, cancellationToken);
        await sender.SendMessageAsync(new ServiceBusMessage($"{target.RunId}:low")
        {
            MessageId = $"{target.RunId}-low",
            ApplicationProperties = { ["Priority"] = 1 }
        }, cancellationToken);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: cancellationToken));
        await sender.SendMessageAsync(new ServiceBusMessage($"{target.RunId}:high")
        {
            MessageId = $"{target.RunId}-high",
            ApplicationProperties = { ["Priority"] = 2 }
        }, cancellationToken);
        var high = await OutcomeAssert.ReceiveAsync(receiver, ReceiveTimeout, cancellationToken);
        Assert.Equal($"{target.RunId}:high", high.Body.ToString());
        Assert.Equal("high", high.ApplicationProperties["Route"]);
        await receiver.CompleteMessageAsync(high, cancellationToken);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: cancellationToken));
    }

    public static async Task ErrorTypesAsync(
        DifferentialTarget target,
        CancellationToken cancellationToken)
    {
        var queue = await target.CreateQueueAsync("errors", configure: null, cancellationToken);
        await using var client = target.CreateClient();
        var missingName = target.EntityName("missing");
        await using (var missingSender = client.CreateSender(missingName))
        {
            var missing = await OutcomeAssert.FailureAsync(
                () => missingSender.SendMessageAsync(new ServiceBusMessage($"{target.RunId}:missing"), cancellationToken),
                ServiceBusFailureReason.MessagingEntityNotFound);
            Assert.False(missing.IsTransient);
        }

        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        await OutcomeAssert.FailureAsync(
            () => receiver.ReceiveDeferredMessageAsync(long.MaxValue, cancellationToken),
            ServiceBusFailureReason.MessageNotFound);

        await sender.SendMessageAsync(new ServiceBusMessage($"{target.RunId}:lock-once")
        {
            MessageId = $"{target.RunId}-lock-once"
        }, cancellationToken);
        var message = await OutcomeAssert.ReceiveAsync(receiver, ReceiveTimeout, cancellationToken);
        await receiver.CompleteMessageAsync(message, cancellationToken);
        var reused = await OutcomeAssert.FailureAsync(
            () => receiver.CompleteMessageAsync(message, cancellationToken),
            ServiceBusFailureReason.MessageLockLost);
        Assert.False(reused.IsTransient);
        Assert.Null(await receiver.PeekMessageAsync(cancellationToken: cancellationToken));
    }

    private static bool AcceptsTtlDeadLetterReason(DifferentialTargetKind kind, string? reason) =>
        kind == DifferentialTargetKind.Azure
            ? reason == "TTLExpiredException"
            : reason == "MessageTimeToLiveExpired" ||
              kind == DifferentialTargetKind.MicrosoftEmulator && reason == "TTLExpiredException";
}
