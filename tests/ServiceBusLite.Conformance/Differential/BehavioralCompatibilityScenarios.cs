using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

namespace ServiceBusLite.Conformance.Differential;

// Only fixed scenario labels and SDK-visible outcomes enter observations. Entity names,
// message IDs, lock tokens, sequence numbers and absolute timestamps are deliberately
// excluded; their semantic relationships are checked in the scenarios instead.
internal static class BehavioralCompatibilityScenarios
{
    private static readonly TimeSpan ReceiveWait = TimeSpan.FromSeconds(8);

    public static async Task<string[]> RunAsync(
        string scenario,
        DifferentialTarget target,
        CancellationToken ct
    )
    {
        var results = scenario switch
        {
            "SqlTypes" => await SqlTypesAsync(target, ct),
            "Forwarding" => await ForwardingAsync(target, ct),
            "Settlement" => await SettlementAsync(target, ct),
            "SessionOwnership" => await SessionOwnershipAsync(target, ct),
            "Duplicates" => await DuplicatesAsync(target, ct),
            "ScheduledExpiry" => await ScheduledExpiryAsync(target, ct),
            _ => throw new ArgumentOutOfRangeException(nameof(scenario)),
        };
        return Normalize(results);
    }

    internal static string[] Normalize(IEnumerable<string> observations) =>
        [.. observations.Order(StringComparer.Ordinal)];

    private static async Task<List<string>> SqlTypesAsync(
        DifferentialTarget target,
        CancellationToken ct
    )
    {
        var topic = await target.CreateTopicAsync("sql-types", ct);
        await target.CreateSubscriptionAsync(topic, "filtered", null, ct);
        var admin = target.CreateAdmin();
        await admin.DeleteRuleAsync(topic, "filtered", RuleProperties.DefaultRuleName, ct);
        await admin.CreateRuleAsync(
            topic,
            "filtered",
            new CreateRuleOptions("priority", new SqlRuleFilter("user.Priority = 2")),
            ct
        );
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(topic);
        await using var receiver = client.CreateReceiver(topic, "filtered");
        await sender.SendMessageAsync(new ServiceBusMessage("missing"), ct);
        await sender.SendMessageAsync(
            new ServiceBusMessage("integer-other") { ApplicationProperties = { ["Priority"] = 1 } },
            ct
        );
        await sender.SendMessageAsync(
            new ServiceBusMessage("integer-match") { ApplicationProperties = { ["Priority"] = 2 } },
            ct
        );
        await sender.SendMessageAsync(
            new ServiceBusMessage("long-match") { ApplicationProperties = { ["Priority"] = 2L } },
            ct
        );
        await sender.SendMessageAsync(
            new ServiceBusMessage("string-two") { ApplicationProperties = { ["Priority"] = "2" } },
            ct
        );
        await sender.SendMessageAsync(
            new ServiceBusMessage("boolean") { ApplicationProperties = { ["Priority"] = true } },
            ct
        );
        var results = new List<string>();
        await DrainAsync(receiver, "filtered", results, ct);
        return results;
    }

    private static async Task<List<string>> ForwardingAsync(
        DifferentialTarget target,
        CancellationToken ct
    )
    {
        var sink = await target.CreateQueueAsync("forward-sink", null, ct);
        var source = await target.CreateQueueAsync(
            "forward-source",
            options => options.ForwardDeadLetteredMessagesTo = sink,
            ct
        );
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(source);
        await using var receiver = client.CreateReceiver(source);
        await using var forwarded = client.CreateReceiver(sink);
        await using var dlq = client.CreateReceiver(
            source,
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter }
        );
        await sender.SendMessageAsync(new ServiceBusMessage("poison"), ct);
        var message = await receiver.ReceiveMessageAsync(ReceiveWait, ct);
        var result = new List<string> { $"source-received:{message is not null}" };
        if (message is not null)
        {
            await receiver.DeadLetterMessageAsync(message, "rejected", "invalid", ct);
            result.Add("source-settlement:dead-lettered");
        }
        await DrainAsync(forwarded, "sink", result, ct);
        await DrainAsync(dlq, "source-dlq", result, ct);
        return result;
    }

    private static async Task<List<string>> SettlementAsync(
        DifferentialTarget target,
        CancellationToken ct
    )
    {
        var queue = await target.CreateQueueAsync("settlement", null, ct);
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("settle"), ct);
        var first = await receiver.ReceiveMessageAsync(ReceiveWait, ct);
        var result = new List<string> { $"first:{first is not null}" };
        if (first is null)
        {
            return result;
        }
        await receiver.AbandonMessageAsync(first, cancellationToken: ct);
        var second = await receiver.ReceiveMessageAsync(ReceiveWait, ct);
        result.Add($"redelivered:{second is not null}");
        if (second is null)
        {
            return result;
        }
        result.Add($"same-sequence:{first.SequenceNumber == second.SequenceNumber}");
        result.Add($"new-lock:{first.LockToken != second.LockToken}");
        result.Add($"delivery-count:{second.DeliveryCount}");
        await receiver.CompleteMessageAsync(second, ct);
        result.Add("settlement:completed");
        try
        {
            await receiver.CompleteMessageAsync(second, ct);
            result.Add("repeat-settlement:no-error");
        }
        catch (ServiceBusException ex)
        {
            result.Add($"repeat-settlement:{ex.Reason}");
        }
        await DrainAsync(receiver, "remaining", result, ct);
        return result;
    }

    private static async Task<List<string>> SessionOwnershipAsync(
        DifferentialTarget target,
        CancellationToken ct
    )
    {
        var queue = await target.CreateQueueAsync(
            "session-owner",
            options =>
            {
                options.RequiresSession = true;
                options.LockDuration = TimeSpan.FromSeconds(30);
            },
            ct
        );
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await sender.SendMessageAsync(
            new ServiceBusMessage("session-message") { SessionId = "parcel" },
            ct
        );
        await using var owner = await client.AcceptSessionAsync(
            queue,
            "parcel",
            cancellationToken: ct
        );
        var result = new List<string>();
        try
        {
            await using var competing = await client.AcceptSessionAsync(
                queue,
                "parcel",
                cancellationToken: ct
            );
            result.Add("competing-owner:no-error");
        }
        catch (ServiceBusException ex)
        {
            result.Add($"competing-owner:{ex.Reason}");
        }
        var message = await owner.ReceiveMessageAsync(ReceiveWait, ct);
        result.Add($"owner-received:{(message is null ? "none" : SafeBody(message))}");
        if (message is not null)
        {
            await owner.CompleteMessageAsync(message, ct);
            result.Add("owner-settlement:completed");
        }
        return result;
    }

    private static async Task<List<string>> DuplicatesAsync(
        DifferentialTarget target,
        CancellationToken ct
    )
    {
        var queue = await target.CreateQueueAsync(
            "duplicates",
            options =>
            {
                options.RequiresDuplicateDetection = true;
                options.DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(5);
            },
            ct
        );
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "same" }, ct);
        await sender.SendMessageAsync(
            new ServiceBusMessage("duplicate") { MessageId = "same" },
            ct
        );
        await sender.SendMessageAsync(
            new ServiceBusMessage("distinct") { MessageId = "different" },
            ct
        );
        var result = new List<string>();
        await DrainAsync(receiver, "queue", result, ct);
        return result;
    }

    private static async Task<List<string>> ScheduledExpiryAsync(
        DifferentialTarget target,
        CancellationToken ct
    )
    {
        var queue = await target.CreateQueueAsync(
            "scheduled-expiry",
            options => options.DeadLetteringOnMessageExpiration = true,
            ct
        );
        await using var client = target.CreateClient();
        await using var sender = client.CreateSender(queue);
        await using var receiver = client.CreateReceiver(queue);
        await using var dlq = client.CreateReceiver(
            queue,
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter }
        );
        // Establish the receiver before choosing the due time so connection setup does
        // not consume the pre-due observation window.
        await receiver.PeekMessageAsync(cancellationToken: ct);
        var due = DateTimeOffset.UtcNow.AddSeconds(8);
        await sender.ScheduleMessageAsync(
            new ServiceBusMessage("expires") { TimeToLive = TimeSpan.FromSeconds(3) },
            due,
            ct
        );
        if (DateTimeOffset.UtcNow >= due.AddSeconds(-5))
        {
            throw new TimeoutException("Scheduling completed too late for a pre-due observation.");
        }
        var beforeDue = due.AddSeconds(-2) - DateTimeOffset.UtcNow;
        if (beforeDue > TimeSpan.Zero)
        {
            await Task.Delay(beforeDue, ct);
        }
        var early = await receiver.ReceiveMessageAsync(TimeSpan.FromMilliseconds(400), ct);
        var earlyDead = await dlq.PeekMessageAsync(cancellationToken: ct);
        if (DateTimeOffset.UtcNow >= due)
        {
            throw new TimeoutException("Pre-due observation exceeded the scheduling window.");
        }
        var result = new List<string>
        {
            $"before-due:{(early is null ? "none" : SafeBody(early))}",
            $"dlq-before-due:{(earlyDead is null ? "none" : SafeBody(earlyDead))}",
        };
        if (early is not null)
        {
            await receiver.CompleteMessageAsync(early, ct);
        }
        var delay = due.AddSeconds(5) - DateTimeOffset.UtcNow;
        if (delay > TimeSpan.Zero)
        {
            await Task.Delay(delay, ct);
        }
        await DrainAsync(receiver, "active", result, ct);
        await DrainAsync(dlq, "dlq", result, ct);
        return result;
    }

    private static async Task DrainAsync(
        ServiceBusReceiver receiver,
        string destination,
        List<string> result,
        CancellationToken ct
    )
    {
        var count = 0;
        while (count < 10)
        {
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct);
            if (message is null)
            {
                break;
            }
            count++;
            result.Add($"{destination}-message:{SafeBody(message)}");
            await receiver.CompleteMessageAsync(message, ct);
        }
        result.Add($"{destination}-count:{count}");
    }

    private static string SafeBody(ServiceBusReceivedMessage message) =>
        message.Body.ToString() switch
        {
            "integer-match" => "integer-match",
            "long-match" => "long-match",
            "integer-other" => "integer-other",
            "string-two" => "string-two",
            "boolean" => "boolean",
            "missing" => "missing",
            "poison" => "poison",
            "session-message" => "session-message",
            "first" => "first",
            "duplicate" => "duplicate",
            "distinct" => "distinct",
            "expires" => "expires",
            _ => "unexpected",
        };
}
