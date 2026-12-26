using System.Net;
using System.Net.Sockets;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Clock;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Transport;
using Xunit;
using BrokerSettlementResult = ServiceBusLite.Broker.SettlementResult;
using static ServiceBusLite.Broker.ReceiveMode;

namespace ServiceBusLite.Native.Tests;

public sealed class DeadLetterDeliveryHistoryTests
{
    private sealed class ManualTimeProvider(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan delta) => _now = _now.Add(delta);
    }

    [Fact]
    public void Links_sampled_dead_letter_to_abandoned_and_lock_expired_attempts_and_leaves_message_untouched()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 12, 26, 10, 0, 0, TimeSpan.Zero));
        var history = new DiagnosticHistory(timeProvider: clock);
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue("label-prints", new QueueOptions
        {
            MaxDeliveryCount = 2,
            LockDuration = TimeSpan.FromSeconds(30)
        }, clock) { History = history };
        registry.Register("label-prints", queue);
        using var diagnostics = new NativeDiagnostics(registry, history: history, timeProvider: clock);

        queue.Enqueue(new Message
        {
            MessageId = "label-job-1",
            CorrelationId = "order-500",
            Subject = "LabelPrintJob",
            Payload = "sensitive-label-body"u8.ToArray(),
            UserProperties = { ["secretHeader"] = "secret-value" }
        });

        // Attempt 1: delivered and abandoned.
        clock.Advance(TimeSpan.FromSeconds(2));
        DateTimeOffset delivered1At = clock.GetUtcNow();
        ReceivedMessage? first = queue.Receive(PeekLock);
        Assert.NotNull(first);
        clock.Advance(TimeSpan.FromSeconds(3));
        DateTimeOffset abandoned1At = clock.GetUtcNow();
        Assert.Equal(BrokerSettlementResult.Success, queue.Abandon(first.LockToken!));

        // Attempt 2: delivered, renewed once, then lock expires -> MaxDeliveryCountExceeded -> DLQ.
        clock.Advance(TimeSpan.FromSeconds(4));
        DateTimeOffset delivered2At = clock.GetUtcNow();
        ReceivedMessage? second = queue.Receive(PeekLock);
        Assert.NotNull(second);
        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.NotNull(queue.RenewLock(second.LockToken!));
        clock.Advance(TimeSpan.FromSeconds(31));
        DateTimeOffset expired2At = clock.GetUtcNow();
        Assert.Equal(1, queue.DeadLetterQueue.Count);

        MessageSnapshot beforeInspect = Assert.Single(queue.DeadLetterQueue.Inspect(maxMessages: 1).Messages);

        DeadLetterDeliveryHistory result = diagnostics.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", beforeInspect.SequenceNumber));

        Assert.Equal(DeadLetterHistoryStatus.Complete, result.Status);
        Assert.True(result.CaptureEnabled);
        Assert.Equal(0, result.MissingThrough);
        Assert.Empty(result.Gaps);
        Assert.True(result.Sample.ExistsInDeadLetterQueue);
        Assert.Equal(DeadLetterDeliveryOrigin.Original, result.Sample.Origin);
        Assert.Equal("label-prints", result.Sample.EntityPath);
        Assert.Equal("label-prints/$deadletterqueue", result.Sample.DeadLetterEntityPath);
        Assert.Equal(beforeInspect.SequenceNumber, result.Sample.SequenceNumber);
        Assert.Equal(1, result.Sample.OriginalSequenceNumber);
        Assert.Equal("MaxDeliveryCountExceeded", result.Sample.DeadLetterReason);
        Assert.Equal("label-job-1", result.Sample.MessageId);
        Assert.Equal("order-500", result.Sample.CorrelationId);
        Assert.Equal("LabelPrintJob", result.Sample.Subject);
        Assert.Equal(2, result.Sample.ObservedDeliveryAttempts);

        Assert.Equal(2, result.Attempts.Count);
        Assert.Equal(1, result.Attempts[0].AttemptNumber);
        Assert.Equal(delivered1At, result.Attempts[0].DeliveredAtUtc);
        Assert.Equal(abandoned1At, result.Attempts[0].SettledAtUtc);
        Assert.Equal("Abandoned", result.Attempts[0].Outcome);
        Assert.False(result.Attempts[0].LockRenewed);
        Assert.Equal(0, result.Attempts[0].LockRenewalCount);
        Assert.False(result.Attempts[0].LedToDeadLetter);

        Assert.Equal(2, result.Attempts[1].AttemptNumber);
        Assert.Equal(delivered2At, result.Attempts[1].DeliveredAtUtc);
        Assert.Equal(expired2At, result.Attempts[1].SettledAtUtc);
        Assert.Equal("LockExpired", result.Attempts[1].Outcome);
        Assert.True(result.Attempts[1].LockRenewed);
        Assert.Equal(1, result.Attempts[1].LockRenewalCount);
        Assert.True(result.Attempts[1].LedToDeadLetter);

        Assert.Equal(
            ["Published", "Delivered", "Abandoned", "Delivered", "LockRenewed", "LockExpired", "DeadLettered"],
            result.Timeline.Select(e => e.Outcome));

        // Verify the dead-letter message was left untouched.
        MessageSnapshot afterInspect = Assert.Single(queue.DeadLetterQueue.Inspect(maxMessages: 1).Messages);
        Assert.Equal(beforeInspect.SequenceNumber, afterInspect.SequenceNumber);
        Assert.Equal(beforeInspect.DeliveryCount, afterInspect.DeliveryCount);
        Assert.Equal(1, queue.DeadLetterQueue.Count);
    }

    [Fact]
    public async Task Distinguishes_original_delivery_from_later_atomic_redrive_and_separate_same_message_id_send()
    {
        const string configJson = """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "native-dlq-redrive",
                  "Queues": [{
                    "Name": "label-prints",
                    "Properties": {
                      "MaxDeliveryCount": 2,
                      "LockDuration": "PT15S"
                    }
                  }]
                }]
              }
            }
            """;

        var clock = new ManualBrokerClock(new DateTimeOffset(2026, 12, 26, 11, 0, 0, TimeSpan.Zero));
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(configJson), _ => { });
        using var host = new AmqpHost(FreePort(), store, timeProvider: clock);
        host.Start();

        var reader = host.CreateManagementReader();
        var activity = (IActivityReader)reader;
        var sender = (IMessageSender)reader;
        var redrive = (IRedrive)reader;
        var queueEntity = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        Assert.True(host.Registry.TryGet("label-prints", out var binding));
        MessageQueue queue = binding.RootQueue;

        // Original delivery: attempt 1 Abandoned, attempt 2 LockExpired -> DLQ #1.
        await sender.SendAsync(new SendRequest(queueEntity, "original-body"u8.ToArray(),
            MessageId: "label-job-42", Subject: "LabelPrintJob"), default);
        ReceivedMessage? a1 = queue.Receive(PeekLock);
        Assert.NotNull(a1);
        clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(BrokerSettlementResult.Success, queue.Abandon(a1.LockToken!));

        ReceivedMessage? a2 = queue.Receive(PeekLock);
        Assert.NotNull(a2);
        clock.Advance(TimeSpan.FromSeconds(16));
        host.AdvanceTime();
        Assert.Equal(1, queue.DeadLetterQueue.Count);

        // Separate send with the same MessageId (copy-redrive while original remains in DLQ #1).
        await sender.SendAsync(new SendRequest(queueEntity, "copy-body"u8.ToArray(),
            MessageId: "label-job-42", Subject: "LabelPrintJob"), default);
        ReceivedMessage? copyDelivery = queue.Receive(PeekLock);
        Assert.NotNull(copyDelivery);
        Assert.Equal(BrokerSettlementResult.Success, queue.Complete(copyDelivery.LockToken!));

        DeadLetterDeliveryHistory beforeRedrive = activity.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints/$deadletterqueue", 1));
        Assert.Equal(DeadLetterDeliveryOrigin.Original, beforeRedrive.Sample.Origin);
        Assert.Equal(["Abandoned", "LockExpired"], beforeRedrive.Attempts.Select(a => a.Outcome));
        DeadLetterRelatedDelivery separate = Assert.Single(beforeRedrive.RelatedDeliveries);
        Assert.Equal(DeadLetterRelatedKind.SeparateSendSameMessageId, separate.Relationship);
        Assert.Equal(["Completed"], separate.Attempts.Select(a => a.Outcome));
        Assert.Contains(beforeRedrive.Notes, n => n.Kind == DeadLetterHistoryNoteKind.SeparateSendDistinguished);

        // Atomic redrive of DLQ #1 back to label-prints, then both attempts abandoned -> DLQ #2.
        clock.Advance(TimeSpan.FromSeconds(5));
        await redrive.RedriveAsync(
            new RedriveRequest(
                new MessageKey(queueEntity, Subqueue.DeadLetter, 1),
                new SendRequest(queueEntity, "redriven-body"u8.ToArray(),
                    MessageId: "label-job-42", Subject: "LabelPrintJob"),
                queueEntity.Name),
            default);

        ReceivedMessage? r1 = queue.Receive(PeekLock);
        Assert.NotNull(r1);
        Assert.Equal(BrokerSettlementResult.Success, queue.Abandon(r1.LockToken!));
        ReceivedMessage? r2 = queue.Receive(PeekLock);
        Assert.NotNull(r2);
        Assert.Equal(BrokerSettlementResult.Success, queue.Abandon(r2.LockToken!));
        Assert.Equal(1, queue.DeadLetterQueue.Count);

        // Inspect DLQ #2 (the redriven message): must be marked Redrive with ONLY its 2 Abandoned attempts,
        // while the original delivery (Abandoned + LockExpired) is cleanly separated under RelatedDeliveries!
        DeadLetterDeliveryHistory redrivenDlq = activity.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", 2));
        Assert.Equal(DeadLetterHistoryStatus.Complete, redrivenDlq.Status);
        Assert.Equal(DeadLetterDeliveryOrigin.Redrive, redrivenDlq.Sample.Origin);
        Assert.True(redrivenDlq.Sample.ExistsInDeadLetterQueue);
        Assert.Equal(["Abandoned", "Abandoned"], redrivenDlq.Attempts.Select(a => a.Outcome));
        Assert.Equal(2, redrivenDlq.Attempts.Count);
        Assert.Contains(redrivenDlq.Notes, n => n.Kind == DeadLetterHistoryNoteKind.RedriveDistinguished);

        DeadLetterRelatedDelivery originalRelated = Assert.Single(
            redrivenDlq.RelatedDeliveries,
            item => item.Relationship == DeadLetterRelatedKind.OriginalDelivery);
        Assert.NotEqual(redrivenDlq.Sample.InstanceId, originalRelated.InstanceId);
        Assert.Equal(1, originalRelated.DeadLetterSequenceNumber);
        Assert.NotNull(originalRelated.RedrivenAtUtc);
        Assert.Equal(["Abandoned", "LockExpired"], originalRelated.Attempts.Select(a => a.Outcome));

        // Inspect DLQ #1 (already redriven): still reports Original with its 2 original attempts
        // and lists DLQ #2 as LaterRedrive!
        DeadLetterDeliveryHistory originalDlq = activity.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", 1));
        Assert.Equal(DeadLetterDeliveryOrigin.Original, originalDlq.Sample.Origin);
        Assert.False(originalDlq.Sample.ExistsInDeadLetterQueue);
        Assert.Equal(["Abandoned", "LockExpired"], originalDlq.Attempts.Select(a => a.Outcome));
        DeadLetterRelatedDelivery laterRedrive = Assert.Single(
            originalDlq.RelatedDeliveries,
            item => item.Relationship == DeadLetterRelatedKind.LaterRedrive);
        Assert.Equal(redrivenDlq.Sample.InstanceId, laterRedrive.InstanceId);
        Assert.Equal(2, laterRedrive.DeadLetterSequenceNumber);
        Assert.Equal(["Abandoned", "Abandoned"], laterRedrive.Attempts.Select(a => a.Outcome));
    }

    [Fact]
    public void Flags_missing_history_when_capture_disabled_or_records_evicted_and_never_infers_cause()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 12, 26, 12, 0, 0, TimeSpan.Zero));
        var history = new DiagnosticHistory(capacity: 3, retention: TimeSpan.FromMinutes(5), timeProvider: clock);
        var registry = new NativeEntityRegistry();
        using var queue = new MessageQueue("label-prints", new QueueOptions
        {
            MaxDeliveryCount = 2,
            LockDuration = TimeSpan.FromSeconds(10)
        }, clock) { History = history };
        registry.Register("label-prints", queue);
        using var diagnostics = new NativeDiagnostics(registry, history: history, timeProvider: clock);

        // 1. Capture disabled while dead-lettering occurs -> Unavailable, CaptureDisabled, no inferred cause.
        diagnostics.SetCapture(false);
        queue.Enqueue(new Message { MessageId = "disabled-job" });
        Assert.Equal(BrokerSettlementResult.Success, queue.Abandon(queue.Receive(PeekLock)!.LockToken!));
        Assert.Equal(BrokerSettlementResult.Success, queue.Abandon(queue.Receive(PeekLock)!.LockToken!));
        Assert.Equal(1, queue.DeadLetterQueue.Count);

        DeadLetterDeliveryHistory disabled = diagnostics.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", 1));
        Assert.Equal(DeadLetterHistoryStatus.Unavailable, disabled.Status);
        Assert.False(disabled.CaptureEnabled);
        Assert.True(disabled.Sample.ExistsInDeadLetterQueue);
        Assert.Equal("MaxDeliveryCountExceeded", disabled.Sample.DeadLetterReason);
        Assert.Equal(DeadLetterDeliveryOrigin.Unknown, disabled.Sample.Origin);
        Assert.Empty(disabled.Attempts);
        Assert.Empty(disabled.Timeline);
        Assert.Contains(disabled.Gaps, g => g.Kind == DeadLetterHistoryGapKind.CaptureDisabled);
        Assert.Contains(disabled.Gaps, g => g.Kind == DeadLetterHistoryGapKind.HistoryUnavailable);
        Assert.Contains(disabled.Notes, n => n.Kind == DeadLetterHistoryNoteKind.CauseNotInferredFromCount);

        // 2. Re-enable capture, dead-letter message #2, then let ring buffer evict attempt 1 -> Partial!
        diagnostics.SetCapture(true);
        queue.Enqueue(new Message { MessageId = "evicted-partial" });
        Assert.Equal(BrokerSettlementResult.Success, queue.Abandon(queue.Receive(PeekLock)!.LockToken!));
        ReceivedMessage? secondAttempt = queue.Receive(PeekLock);
        Assert.NotNull(secondAttempt);
        clock.Advance(TimeSpan.FromSeconds(11)); // LockExpired + DeadLettered (capacity=4 evicts Published, Delivered#1, Abandoned#1)
        Assert.Equal(2, queue.DeadLetterQueue.Count);

        DeadLetterDeliveryHistory partial = diagnostics.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", 2));
        Assert.Equal(DeadLetterHistoryStatus.Partial, partial.Status);
        Assert.True(partial.MissingThrough > 0);
        Assert.Contains(partial.Gaps, g => g.Kind == DeadLetterHistoryGapKind.HistoryEvicted);
        Assert.Contains(partial.Gaps, g => g.Kind == DeadLetterHistoryGapKind.OriginMissing);
        Assert.Contains(partial.Notes, n => n.Kind == DeadLetterHistoryNoteKind.CauseNotInferredFromCount);
        // Must NEVER fabricate attempt 1 when attempt 1 was evicted!
        DeadLetterDeliveryAttempt retainedOnly = Assert.Single(partial.Attempts);
        Assert.Equal(2, retainedOnly.AttemptNumber);
        Assert.Equal("LockExpired", retainedOnly.Outcome);

        // 3. Advance past retention window so all records expire -> Unavailable, HistoryEvicted, empty attempts!
        clock.Advance(TimeSpan.FromMinutes(10));
        DeadLetterDeliveryHistory expired = diagnostics.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", 2));
        Assert.Equal(DeadLetterHistoryStatus.Unavailable, expired.Status);
        Assert.True(expired.Sample.ExistsInDeadLetterQueue);
        Assert.Empty(expired.Attempts);
        Assert.Contains(expired.Gaps, g => g.Kind == DeadLetterHistoryGapKind.HistoryEvicted);
        Assert.Contains(expired.Gaps, g => g.Kind == DeadLetterHistoryGapKind.HistoryUnavailable);
        Assert.Contains(expired.Notes, n => n.Kind == DeadLetterHistoryNoteKind.CauseNotInferredFromCount);
    }

    [Fact]
    public void Validates_inputs_and_detects_stale_broker_instance()
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);

        Assert.Equal(ManagementError.InvalidRequest,
            Assert.Throws<ManagementException>(() =>
                diagnostics.GetDeadLetterDeliveryHistory(new DeadLetterDeliveryQuery("", 1))).Error);
        Assert.Equal(ManagementError.InvalidRequest,
            Assert.Throws<ManagementException>(() =>
                diagnostics.GetDeadLetterDeliveryHistory(new DeadLetterDeliveryQuery("/$deadletterqueue", 1))).Error);
        Assert.Equal(ManagementError.InvalidRequest,
            Assert.Throws<ManagementException>(() =>
                diagnostics.GetDeadLetterDeliveryHistory(new DeadLetterDeliveryQuery("orders", 0))).Error);
        Assert.Equal(ManagementError.StaleTarget,
            Assert.Throws<ManagementException>(() =>
                diagnostics.GetDeadLetterDeliveryHistory(new DeadLetterDeliveryQuery("orders", 1, Guid.NewGuid()))).Error);
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
