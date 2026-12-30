using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Diagnostics;
using Xunit;

namespace ServiceBusLite.Tests;

public sealed class ForwardingVerificationTests
{
    [Fact]
    public void Committed_trace_is_visible_before_observers_are_notified()
    {
        var tracker = new MessageFlowTracker();
        var sink = new RecordingSink();
        using var registration = tracker.RegisterSink(sink);
        var step = new MessageFlowRecord(
            Guid.NewGuid(),
            MessageFlowStepKind.Enqueued,
            "before",
            null,
            "source",
            "target",
            null,
            null,
            null,
            null,
            1,
            null,
            null
        );
        var batch = DiagnosticBatch.Capture(() => tracker.Record(step));
        Assert.Empty(tracker.GetTraces());
        batch.Publish();
        Assert.True(tracker.TryGetTrace("before", out var trace));
        Assert.Equal(MessageFlowStepKind.Enqueued, Assert.Single(trace.Steps).Kind);
        Assert.Empty(sink.Steps);
        batch.NotifyObservers();
        Assert.Equal(MessageFlowStepKind.Enqueued, Assert.Single(sink.Steps).Kind);
    }

    private sealed class RecordingSink : MessageFlowTracker.IMessageFlowSink
    {
        internal List<MessageFlowTracker.FlowStep> Steps { get; } = [];

        public void OnStep(MessageFlowTracker.FlowStep step) => Steps.Add(step);

        public void OnInvalidated(string reason) => Assert.Fail(reason);
    }

    [Fact]
    public void Rejected_second_expansion_releases_both_source_and_preview_target()
    {
        using var source = new MessageQueue("source", new QueueOptions { ForwardTo = "target" });
        using var target = new MessageQueue("target");
        int calls = 0;
        source.Forwarder = (_, message, scheduledFor, _) =>
        {
            if (++calls == 2)
            {
                throw new InvalidOperationException("target no longer accepts the message");
            }
            return [(target, message, scheduledFor)];
        };

        Assert.Throws<InvalidOperationException>(() =>
            MessageQueue.EnqueueBatch([(source, MessageHelpers.New("verified"), null)])
        );
        Assert.Equal(2, calls);

        // Re-entering on the same thread would hide a leaked recursive lock.
        using var acquired = new ManualResetEventSlim();
        var reader = new Thread(() =>
        {
            using var scope = MessageQueue.AcquireLocks([source, target]);
            acquired.Set();
        })
        {
            IsBackground = true,
        };
        reader.Start();
        Assert.True(acquired.Wait(TimeSpan.FromSeconds(5)));
        Assert.Empty(source.Peek(1));
        Assert.Empty(target.Peek(1));
    }

    private readonly record struct FlowStepProjection(
        MessageFlowStepKind Kind,
        string? SourceEntity,
        string? TargetEntity,
        string? Topic,
        string? Subscription,
        string? RuleName,
        string? Action,
        long? SequenceNumber,
        string? Reason,
        string? Detail,
        string? MessageId,
        string? CorrelationId,
        string? Subject,
        int FlowOrdinal,
        int BranchOrdinal,
        int? ParentBranchOrdinal);

    private static FlowStepProjection[] ProjectSteps(MessageFlowTracker tracker)
    {
        var flows = new Dictionary<Guid, int>();
        var branches = new Dictionary<Guid, int>();
        var steps = new List<FlowStepProjection>();
        foreach (var trace in tracker.GetTraces())
        {
            foreach (var step in trace.Steps)
            {
                var flowOrdinal = GetOrdinal(flows, step.FlowId);
                var branchOrdinal = GetOrdinal(branches, step.BranchId ?? step.FlowId);
                int? parentBranchOrdinal = step.ParentBranchId is { } parent
                    ? GetOrdinal(branches, parent)
                    : null;
                steps.Add(new FlowStepProjection(
                    step.Kind,
                    step.SourceEntity,
                    step.TargetEntity,
                    step.Topic,
                    step.Subscription,
                    step.RuleName,
                    step.Action,
                    step.SequenceNumber,
                    step.Reason,
                    step.Detail,
                    step.MessageId,
                    step.CorrelationId,
                    step.Subject,
                    flowOrdinal,
                    branchOrdinal,
                    parentBranchOrdinal));
            }
        }

        return [.. steps];

        static int GetOrdinal(Dictionary<Guid, int> map, Guid id)
        {
            if (!map.TryGetValue(id, out var ordinal))
            {
                ordinal = map.Count;
                map.Add(id, ordinal);
            }

            return ordinal;
        }
    }

    private static readonly DateTimeOffset BaseTime = new(2026, 3, 2, 12, 0, 0, TimeSpan.Zero);

    private static FlowStepProjection[] AssertFlowParityAcrossHistoryModes(
        bool durable,
        Action<DiagnosticHistory?, MessageFlowTracker, SqliteQueueStore?, FakeTimeProvider> scenario)
    {
        var results = new FlowStepProjection[3][];
        for (var mode = 0; mode < 3; mode++)
        {
            string? directory = null;
            SqliteQueueStore? store = null;
            try
            {
                var clock = new FakeTimeProvider(BaseTime);
                DiagnosticHistory? history = mode switch
                {
                    0 => null,
                    1 => new DiagnosticHistory(timeProvider: clock) { Enabled = false },
                    _ => new DiagnosticHistory(timeProvider: clock) { Enabled = true },
                };
                var tracker = new MessageFlowTracker(clock);
                if (durable)
                {
                    directory = Path.Combine(Path.GetTempPath(), $"servicebus-lite-flow-{Guid.NewGuid():N}");
                    Directory.CreateDirectory(directory);
                    store = new SqliteQueueStore(Path.Combine(directory, "queues.db"));
                }

                scenario(history, tracker, store, clock);
                results[mode] = ProjectSteps(tracker);
            }
            finally
            {
                store?.Dispose();
                if (directory is not null && Directory.Exists(directory))
                {
                    Directory.Delete(directory, recursive: true);
                }
            }
        }

        Assert.Equal(results[2], results[0]);
        Assert.Equal(results[2], results[1]);
        return results[0];
    }

    private static MessageQueue CreateQueue(
        string name,
        QueueOptions? options,
        SqliteQueueStore? store,
        TimeProvider clock,
        DiagnosticHistory? history,
        MessageFlowTracker? tracker,
        string? topicName = null) =>
        new(name, options, store, sync: null, loadFromStore: true, timeProvider: clock)
        {
            History = history,
            FlowTracker = tracker,
            TopicName = topicName,
        };

    // Mirrors NativeRouting.ForwardQueueMessage and ResolveForwarding: WithForwardingSource
    // always runs, while WithForwardHop only runs when DiagnosticHistory is attached.
    private static void AttachForwarder(MessageQueue source, MessageQueue target)
    {
        source.Forwarder = (from, message, scheduledFor, path) =>
        {
            if (from.FlowTracker is { } tracker)
            {
                if (message.FlowId is not { } flowId)
                {
                    flowId = MessageFlowTracker.NewFlowId();
                    message.FlowId = flowId;
                }

                Guid branchId = message.BranchId ??= flowId;
                tracker.Record(new MessageFlowRecord(
                    flowId,
                    MessageFlowStepKind.Forwarded,
                    message.MessageId,
                    message.CorrelationId,
                    from.Name,
                    target.Name,
                    target.TopicName,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    BranchId: branchId,
                    Subject: message.Subject));
            }

            var forwarded = message.WithForwardingSource(from);
            DiagnosticMessage? stepIdentity = null;
            if (from.History is not null)
            {
                DiagnosticMessage? prior = null;
                for (var index = message.ForwardHops.Count - 1; index >= 0; index--)
                {
                    if (message.ForwardHops[index].StepIdentity is { } existing)
                    {
                        prior = existing;
                        break;
                    }
                }

                stepIdentity = prior is not null
                    ? MessageQueue.CreateDiagnosticChild(prior, message)
                    : message.DiagnosticParent is { } parent
                        ? MessageQueue.CreateDiagnosticChild(parent, message)
                        : message.DiagnosticIdentity ?? MessageQueue.CreateDiagnosticMessage(message);
            }

            var hop = new DiagnosticForwardHop(
                from.Name,
                target.Name,
                CopyRule: message.CopyRule,
                IsDeadLetter: false,
                StepIdentity: stepIdentity,
                History: from.History);
            forwarded = forwarded.WithForwardHop(hop, message.DiagnosticParent);

            path.Add("queue:" + target.Name);
            var checkedMessage = target.AppendDuplicateCheck(forwarded);
            if (!string.IsNullOrEmpty(target.Options.ForwardTo) && target.Forwarder is { } nextForwarder)
            {
                return nextForwarder(target, checkedMessage, scheduledFor, path);
            }

            return [(target, checkedMessage, scheduledFor)];
        };
    }

    // Mirrors NativeRouting.TryForwardDeadLetter and ResolveForwarding: ForwardHops is always
    // contiguous while DiagnosticMessage creation only happens when DiagnosticHistory is attached.
    private static void AttachDeadLetterForwarder(MessageQueue source, MessageQueue target)
    {
        source.DeadLetterForwarder = (from, message, reason, description, path) =>
        {
            DiagnosticMessage? sourceIdentity = from.History is not null
                ? message.DiagnosticIdentity ?? MessageQueue.CreateDiagnosticMessage(message)
                : null;
            IReadOnlyList<DiagnosticForwardHop> hops =
                [new DiagnosticForwardHop(from.Name, target.Name, IsDeadLetter: true, StepIdentity: sourceIdentity, History: from.History)];
            var copy = new Message
            {
                PayloadMemory = message.PayloadMemory,
                MessageId = message.MessageId,
                CorrelationId = message.CorrelationId,
                Subject = message.Subject,
                DiagnosticParent = sourceIdentity,
                ForwardHops = hops,
                DeadLetterReason = reason,
                DeadLetterDescription = description,
                FlowId = message.FlowId,
                FlowStarted = message.FlowStarted,
                BranchId = message.BranchId,
            };
            path.Add("queue:" + target.Name);
            var checkedCopy = target.AppendDuplicateCheck(copy);
            if (!string.IsNullOrEmpty(target.Options.ForwardTo) && target.Forwarder is { } nextForwarder)
            {
                return nextForwarder(target, checkedCopy, null, path);
            }

            return [(target, checkedCopy, null)];
        };
    }

    private static Message NewFlowMessage(string id, string? correlationId = "corr-1", string? subject = "order",
        TimeSpan? ttl = null, string? copyRule = null, DiagnosticMessage? diagnosticParent = null,
        Guid? flowId = null, Guid? branchId = null) => new()
        {
            Payload = "payload"u8.ToArray(),
            MessageId = id,
            CorrelationId = correlationId,
            Subject = subject,
            TimeToLive = ttl,
            CopyRule = copyRule,
            TopicCopy = copyRule is not null,
            DiagnosticParent = diagnosticParent,
            FlowId = flowId,
            FlowStarted = flowId.HasValue,
            BranchId = branchId,
        };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EnqueueBatch_active_and_scheduled_direct_forwarded_and_rule_copy_have_flow_parity(bool durable)
    {
        var steps = AssertFlowParityAcrossHistoryModes(durable, (history, tracker, store, clock) =>
        {
            using var direct = CreateQueue("direct", null, store, clock, history, tracker);
            using var source = CreateQueue("source", new QueueOptions { ForwardTo = "target" }, store, clock, history, tracker);
            using var target = CreateQueue("target", null, store, clock, history, tracker);
            using var topicSchedule = CreateQueue("orders/$scheduled", null, store, clock, history, tracker, topicName: "orders");
            using var directSub = CreateQueue("orders/Subscriptions/direct-sub", null, store, clock, history, tracker);
            using var forwardedSub = CreateQueue("orders/Subscriptions/forwarded-sub",
                new QueueOptions { ForwardTo = "target" }, store, clock, history, tracker);
            AttachForwarder(source, target);
            AttachForwarder(forwardedSub, target);

            var scheduleAt = clock.GetUtcNow().AddMinutes(5);

            // 1. Active direct send
            MessageQueue.EnqueueBatch([(direct, NewFlowMessage("direct-active"), null)]);

            // 2. Active forwarded send
            MessageQueue.EnqueueBatch([(source, NewFlowMessage("forwarded-active"), null)]);

            // 3. Scheduled direct send
            MessageQueue.EnqueueBatch([(direct, NewFlowMessage("direct-scheduled"), scheduleAt)]);

            // 4. Scheduled forwarded send
            MessageQueue.EnqueueBatch([(source, NewFlowMessage("forwarded-scheduled"), scheduleAt)]);

            // 5. Subscription CopyRule: direct subscription copy + subscription-forwarded-to-queue copy
            var activeFlowId = MessageFlowTracker.NewFlowId();
            var activeTopicIdentity = history is not null
                ? MessageQueue.CreateDiagnosticMessage(NewFlowMessage("topic-active"))
                : null;
            var activeMarker = new Message
            {
                Payload = [],
                MessageId = "topic-active",
                CorrelationId = "corr-1",
                Subject = "order",
                PublishTopic = "orders",
                DiagnosticIdentity = activeTopicIdentity,
                FlowId = activeFlowId,
                FlowStarted = true,
                BranchId = activeFlowId,
            };
            MessageQueue.EnqueueBatch([
                (topicSchedule, activeMarker, null),
                (directSub, NewFlowMessage("topic-active", copyRule: "priority-rule",
                    diagnosticParent: activeTopicIdentity, flowId: activeFlowId, branchId: MessageFlowTracker.NewFlowId()), null),
                (forwardedSub, NewFlowMessage("topic-active", copyRule: "forward-rule",
                    diagnosticParent: activeTopicIdentity, flowId: activeFlowId, branchId: MessageFlowTracker.NewFlowId()), null),
            ]);

            // 6. Scheduled subscription CopyRule copy (must record Scheduled, not Enqueued)
            var scheduledFlowId = MessageFlowTracker.NewFlowId();
            var scheduledTopicIdentity = history is not null
                ? MessageQueue.CreateDiagnosticMessage(NewFlowMessage("topic-scheduled-copy"))
                : null;
            var scheduledMarker = new Message
            {
                Payload = [],
                MessageId = "topic-scheduled-copy",
                CorrelationId = "corr-1",
                Subject = "order",
                PublishTopic = "orders",
                DiagnosticIdentity = scheduledTopicIdentity,
                FlowId = scheduledFlowId,
                FlowStarted = true,
                BranchId = scheduledFlowId,
            };
            MessageQueue.EnqueueBatch([
                (topicSchedule, scheduledMarker, null),
                (directSub, NewFlowMessage("topic-scheduled-copy", copyRule: "delayed-rule",
                    diagnosticParent: scheduledTopicIdentity, flowId: scheduledFlowId, branchId: MessageFlowTracker.NewFlowId()), scheduleAt),
            ]);
        });

        Assert.Contains(steps, s =>
            s.MessageId == "direct-active" && s.Kind == MessageFlowStepKind.Enqueued &&
            s.TargetEntity == "direct" && s.RuleName is null && s.SequenceNumber == 1);
        Assert.Contains(steps, s =>
            s.MessageId == "forwarded-active" && s.Kind == MessageFlowStepKind.Forwarded &&
            s.SourceEntity == "source" && s.TargetEntity == "target");
        Assert.Contains(steps, s =>
            s.MessageId == "forwarded-active" && s.Kind == MessageFlowStepKind.Enqueued &&
            s.TargetEntity == "target" && s.RuleName is null && s.SequenceNumber == 1);
        Assert.Contains(steps, s =>
            s.MessageId == "direct-scheduled" && s.Kind == MessageFlowStepKind.Scheduled &&
            s.TargetEntity == "direct" && s.SequenceNumber == 2);
        Assert.DoesNotContain(steps, s =>
            s.MessageId == "direct-scheduled" && s.Kind == MessageFlowStepKind.Enqueued);
        Assert.Contains(steps, s =>
            s.MessageId == "forwarded-scheduled" && s.Kind == MessageFlowStepKind.Scheduled &&
            s.TargetEntity == "target" && s.SequenceNumber == 2);
        Assert.DoesNotContain(steps, s =>
            s.MessageId == "forwarded-scheduled" && s.Kind == MessageFlowStepKind.Enqueued);
        Assert.Contains(steps, s =>
            s.MessageId == "topic-active" && s.Kind == MessageFlowStepKind.Enqueued &&
            s.TargetEntity == "orders/Subscriptions/direct-sub" && s.RuleName == "priority-rule");
        Assert.Contains(steps, s =>
            s.MessageId == "topic-active" && s.Kind == MessageFlowStepKind.Forwarded &&
            s.SourceEntity == "orders/Subscriptions/forwarded-sub" && s.TargetEntity == "target");
        Assert.Contains(steps, s =>
            s.MessageId == "topic-active" && s.Kind == MessageFlowStepKind.Enqueued &&
            s.TargetEntity == "target" && s.RuleName is null);
        Assert.Contains(steps, s =>
            s.MessageId == "topic-scheduled-copy" && s.Kind == MessageFlowStepKind.Scheduled &&
            s.TargetEntity == "orders/Subscriptions/direct-sub" && s.RuleName == "delayed-rule");
        Assert.DoesNotContain(steps, s =>
            s.MessageId == "topic-scheduled-copy" && s.Kind == MessageFlowStepKind.Enqueued);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void PublishDue_scheduled_topic_activation_has_flow_parity(bool durable)
    {
        var steps = AssertFlowParityAcrossHistoryModes(durable, (history, tracker, store, clock) =>
        {
            using var topicSchedule = CreateQueue("orders/$scheduled", null, store, clock, history, tracker, topicName: "orders");
            using var directSub = CreateQueue("orders/Subscriptions/direct-sub", null, store, clock, history, tracker);
            using var forwardedSub = CreateQueue("orders/Subscriptions/forwarded-sub",
                new QueueOptions { ForwardTo = "sink" }, store, clock, history, tracker);
            using var sink = CreateQueue("sink", null, store, clock, history, tracker);
            AttachForwarder(forwardedSub, sink);

            var due = clock.GetUtcNow().AddMinutes(10);
            topicSchedule.Schedule(NewFlowMessage("due-topic-1", correlationId: "corr-due", subject: "scheduled-order"), due);

            clock.Advance(TimeSpan.FromMinutes(10));
            topicSchedule.PublishDue(message =>
            {
                var parent = message.DiagnosticIdentity;
                var directCopy = NewFlowMessage(message.MessageId!, message.CorrelationId, message.Subject,
                    copyRule: "high-priority", diagnosticParent: parent,
                    flowId: message.FlowId, branchId: MessageFlowTracker.NewFlowId());
                var forwardedCopy = NewFlowMessage(message.MessageId!, message.CorrelationId, message.Subject,
                    copyRule: "forwarded-priority", diagnosticParent: parent,
                    flowId: message.FlowId, branchId: MessageFlowTracker.NewFlowId());
                return
                [
                    (directSub, directCopy, null),
                    (forwardedSub, forwardedCopy, null),
                ];
            });
        });

        Assert.Equal(
        [
            MessageFlowStepKind.Published,
            MessageFlowStepKind.Scheduled,
            MessageFlowStepKind.Forwarded,
            MessageFlowStepKind.Activated,
            MessageFlowStepKind.Enqueued,
            MessageFlowStepKind.Enqueued,
        ], steps.Select(s => s.Kind));

        Assert.Equal("orders", steps[1].TargetEntity);
        Assert.Equal("orders", steps[1].Topic);
        Assert.Equal("orders", steps[3].TargetEntity);
        Assert.Equal("orders", steps[3].Topic);
        Assert.Equal("orders/Subscriptions/direct-sub", steps[4].TargetEntity);
        Assert.Equal("high-priority", steps[4].RuleName);
        Assert.Equal("sink", steps[5].TargetEntity);
        Assert.Null(steps[5].RuleName);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Redrive_dead_letter_to_live_queue_has_flow_parity(bool durable)
    {
        var steps = AssertFlowParityAcrossHistoryModes(durable, (history, tracker, store, clock) =>
        {
            using var source = CreateQueue("source", null, store, clock, history, tracker);
            using var target = CreateQueue("target", null, store, clock, history, tracker);

            source.Enqueue(NewFlowMessage("redrive-1", correlationId: "corr-rd", subject: "retry"));
            var received = source.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, source.DeadLetter(received.LockToken!, "Poison", "Malformed payload"));

            var dlqItem = Assert.Single(source.DeadLetterQueue.Peek(1));
            var (status, sequences) = source.DeadLetterQueue.Redrive(
                dlqItem.SequenceNumber,
                [(target, NewFlowMessage("redrive-1", correlationId: "corr-rd", subject: "retry"), null)]);

            Assert.Equal(RedriveStatus.Committed, status);
            Assert.Equal([1L], sequences);
        });

        Assert.Contains(steps, s =>
            s.Kind == MessageFlowStepKind.DeadLettered &&
            s.SourceEntity == "source" &&
            s.TargetEntity == "source/$deadletterqueue" &&
            s.Reason == "Poison" &&
            s.Detail == "Malformed payload");
        Assert.Contains(steps, s =>
            s.Kind == MessageFlowStepKind.Enqueued &&
            s.TargetEntity == "target" &&
            s.SequenceNumber == 1 &&
            s.MessageId == "redrive-1");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DrainForwarding_active_and_scheduled_backlog_have_flow_parity(bool durable)
    {
        var steps = AssertFlowParityAcrossHistoryModes(durable, (history, tracker, store, clock) =>
        {
            using var source = CreateQueue("source", null, store, clock, history, tracker);
            using var target = CreateQueue("target", null, store, clock, history, tracker);

            source.Enqueue(NewFlowMessage("drain-active", correlationId: "corr-a", subject: "active"));
            source.Schedule(
                NewFlowMessage("drain-scheduled", correlationId: "corr-s", subject: "scheduled"),
                clock.GetUtcNow().AddMinutes(15));

            source.UpdateOptions(new QueueOptions { ForwardTo = "target" });
            AttachForwarder(source, target);

            Assert.Equal(2, source.DrainForwarding());
            Assert.Equal(0, source.Count);

            var active = target.Receive(ReceiveMode.ReceiveAndDelete);
            Assert.NotNull(active);
            Assert.Equal("drain-active", active.MessageId);
            Assert.Null(target.Receive(ReceiveMode.ReceiveAndDelete));

            clock.Advance(TimeSpan.FromMinutes(15));
            var scheduled = target.Receive(ReceiveMode.ReceiveAndDelete);
            Assert.NotNull(scheduled);
            Assert.Equal("drain-scheduled", scheduled.MessageId);
        });

        var activeSteps = steps.Where(s => s.MessageId == "drain-active").ToArray();
        Assert.Equal(
        [
            MessageFlowStepKind.Published,
            MessageFlowStepKind.Enqueued,
            MessageFlowStepKind.Forwarded,
            MessageFlowStepKind.Removed,
            MessageFlowStepKind.Enqueued,
            MessageFlowStepKind.ReceivedAndDeleted,
        ], activeSteps.Select(s => s.Kind));
        Assert.Equal("source", activeSteps[3].TargetEntity);
        Assert.Equal("target", activeSteps[4].TargetEntity);

        var scheduledSteps = steps.Where(s => s.MessageId == "drain-scheduled").ToArray();
        Assert.Equal(
        [
            MessageFlowStepKind.Published,
            MessageFlowStepKind.Scheduled,
            MessageFlowStepKind.Forwarded,
            MessageFlowStepKind.Removed,
            MessageFlowStepKind.Scheduled,
            MessageFlowStepKind.Activated,
            MessageFlowStepKind.ReceivedAndDeleted,
        ], scheduledSteps.Select(s => s.Kind));
        Assert.Equal("source", scheduledSteps[3].TargetEntity);
        Assert.Equal("target", scheduledSteps[4].TargetEntity);
        Assert.Equal("target", scheduledSteps[5].TargetEntity);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TransferToForwardedDeadLetter_explicit_and_expired_have_flow_parity(bool durable)
    {
        var steps = AssertFlowParityAcrossHistoryModes(durable, (history, tracker, store, clock) =>
        {
            var sourceOptions = new QueueOptions
            {
                ForwardDeadLetteredMessagesTo = "dlq-sink",
                DeadLetterOnExpiration = true,
                LockDuration = TimeSpan.FromSeconds(10),
            };
            using var source = CreateQueue("source", sourceOptions, store, clock, history, tracker);
            using var sink = CreateQueue("dlq-sink", null, store, clock, history, tracker);
            AttachDeadLetterForwarder(source, sink);

            // Explicit dead-letter forwarding
            source.Enqueue(NewFlowMessage("dlq-explicit", correlationId: "corr-dlq-1", subject: "explicit"));
            var first = source.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, source.DeadLetter(first.LockToken!, "InvalidOrder", "Missing item"));

            // Lock-expired + TTL-expired dead-letter forwarding
            source.Enqueue(NewFlowMessage("dlq-expired", correlationId: "corr-dlq-2", subject: "expired",
                ttl: TimeSpan.FromSeconds(5)));
            var second = source.Receive(ReceiveMode.PeekLock)!;
            Assert.NotNull(second);
            clock.Advance(TimeSpan.FromSeconds(15));
            Assert.Null(source.Receive(ReceiveMode.PeekLock));
        });

        var explicitSteps = steps.Where(s => s.MessageId == "dlq-explicit").ToArray();
        Assert.Equal(
        [
            MessageFlowStepKind.Published,
            MessageFlowStepKind.Enqueued,
            MessageFlowStepKind.Received,
            MessageFlowStepKind.DeadLettered,
            MessageFlowStepKind.DeadLetterForwarded,
            MessageFlowStepKind.Enqueued,
        ], explicitSteps.Select(s => s.Kind));
        Assert.Equal("source", explicitSteps[3].TargetEntity);
        Assert.Equal("InvalidOrder", explicitSteps[3].Reason);
        Assert.Equal("Missing item", explicitSteps[3].Detail);
        Assert.Equal("source", explicitSteps[4].SourceEntity);
        Assert.Equal("dlq-sink", explicitSteps[4].TargetEntity);
        Assert.Equal("InvalidOrder", explicitSteps[4].Reason);
        Assert.Equal("Missing item", explicitSteps[4].Detail);
        Assert.Equal("dlq-sink", explicitSteps[5].TargetEntity);
        Assert.Equal("InvalidOrder", explicitSteps[5].Reason);
        Assert.Equal("Missing item", explicitSteps[5].Detail);

        var expiredSteps = steps.Where(s => s.MessageId == "dlq-expired").ToArray();
        Assert.Equal(
        [
            MessageFlowStepKind.Published,
            MessageFlowStepKind.Enqueued,
            MessageFlowStepKind.Received,
            MessageFlowStepKind.DeadLettered,
            MessageFlowStepKind.LockExpired,
            MessageFlowStepKind.Expired,
            MessageFlowStepKind.DeadLetterForwarded,
            MessageFlowStepKind.Enqueued,
        ], expiredSteps.Select(s => s.Kind));
        Assert.Equal("MessageTimeToLiveExpired", expiredSteps[3].Reason);
        Assert.Equal("Message TTL elapsed.", expiredSteps[3].Detail);
        Assert.Equal("dlq-sink", expiredSteps[6].TargetEntity);
        Assert.Equal("MessageTimeToLiveExpired", expiredSteps[6].Reason);
        Assert.Equal("dlq-sink", expiredSteps[7].TargetEntity);
        Assert.Equal("MessageTimeToLiveExpired", expiredSteps[7].Reason);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Purge_and_DeleteEntity_record_removed_steps_with_flow_parity(bool durable)
    {
        var steps = AssertFlowParityAcrossHistoryModes(durable, (history, tracker, store, clock) =>
        {
            using var purged = CreateQueue("purged", null, store, clock, history, tracker);
            purged.Enqueue(NewFlowMessage("purge-dlq"));
            purged.Enqueue(NewFlowMessage("purge-live"));
            var received = purged.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal("purge-dlq", received.MessageId);
            Assert.Equal(SettlementResult.Success, purged.DeadLetter(received.LockToken!, "TestReason", "Detail"));
            purged.Purge();

            using var deleted = CreateQueue("deleted", null, store, clock, history, tracker);
            deleted.Enqueue(NewFlowMessage("delete-live"));
            Assert.True(deleted.DeleteEntity(() => true));
        });

        Assert.Contains(steps, s =>
            s.MessageId == "purge-live" && s.Kind == MessageFlowStepKind.Removed && s.TargetEntity == "purged");
        Assert.Contains(steps, s =>
            s.MessageId == "purge-dlq" && s.Kind == MessageFlowStepKind.Removed &&
            s.SourceEntity == "purged" && s.TargetEntity == "purged/$deadletterqueue");
        Assert.Contains(steps, s =>
            s.MessageId == "delete-live" && s.Kind == MessageFlowStepKind.Removed && s.TargetEntity == "deleted");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Move_with_destination_only_flow_tracker_propagates_flow_identity(bool durable)
    {
        var steps = AssertFlowParityAcrossHistoryModes(durable, (history, tracker, store, clock) =>
        {
            using var drainSource = CreateQueue("drain-source", null, store, clock, history, tracker: null);
            using var drainTarget = CreateQueue("drain-target", null, store, clock, history, tracker);
            drainSource.Enqueue(NewFlowMessage("target-only-drain"));
            drainSource.UpdateOptions(new QueueOptions { ForwardTo = "drain-target" });
            AttachForwarder(drainSource, drainTarget);
            Assert.Equal(1, drainSource.DrainForwarding());

            using var dlqSource = CreateQueue("dlq-source",
                new QueueOptions { ForwardDeadLetteredMessagesTo = "dlq-target" }, store, clock, history, tracker: null);
            using var dlqTarget = CreateQueue("dlq-target", null, store, clock, history, tracker);
            AttachDeadLetterForwarder(dlqSource, dlqTarget);
            dlqSource.Enqueue(NewFlowMessage("target-only-dlq"));
            var received = dlqSource.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, dlqSource.DeadLetter(received.LockToken!, "Bad", "Invalid"));

            Assert.True(tracker.TryGetTrace("target-only-dlq", out var dlqTrace));
            Assert.Equal(2, dlqTrace.Steps.Count);
            Assert.Equal(dlqTrace.Steps[0].FlowId, dlqTrace.Steps[1].FlowId);
        });

        Assert.Contains(steps, s =>
            s.MessageId == "target-only-drain" && s.Kind == MessageFlowStepKind.Enqueued &&
            s.TargetEntity == "drain-target");
        var dlqSteps = steps.Where(s => s.MessageId == "target-only-dlq").ToArray();
        Assert.Equal([MessageFlowStepKind.DeadLetterForwarded, MessageFlowStepKind.Enqueued],
            dlqSteps.Select(s => s.Kind));
        Assert.Equal("dlq-source", dlqSteps[0].SourceEntity);
        Assert.Equal("dlq-target", dlqSteps[0].TargetEntity);
        Assert.Equal("dlq-target", dlqSteps[1].TargetEntity);
        Assert.Equal("Bad", dlqSteps[1].Reason);
        Assert.Equal("Invalid", dlqSteps[1].Detail);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Asymmetric_history_untracked_source_to_tracked_target_records_target_history(bool withFlowTracker)
    {
        var clock = new FakeTimeProvider(BaseTime);
        var targetHistory = new DiagnosticHistory(timeProvider: clock);
        var tracker = withFlowTracker ? new MessageFlowTracker(clock) : null;

        // 1. Forwarded EnqueueBatch, DrainForwarding, and DLQ forwarding from History == null -> History != null
        using var forwardSource = CreateQueue("forward-source", new QueueOptions { ForwardTo = "target" },
            null, clock, history: null, tracker);
        using var drainSource = CreateQueue("drain-source", null, null, clock, history: null, tracker);
        using var dlqSource = CreateQueue("dlq-source",
            new QueueOptions { ForwardDeadLetteredMessagesTo = "target" }, null, clock, history: null, tracker);
        using var target = CreateQueue("target", null, null, clock, targetHistory, tracker);
        AttachForwarder(forwardSource, target);
        AttachDeadLetterForwarder(dlqSource, target);

        MessageQueue.EnqueueBatch([(forwardSource, NewFlowMessage("fwd-1"), null)]);

        drainSource.Enqueue(NewFlowMessage("drain-1"));
        drainSource.UpdateOptions(new QueueOptions { ForwardTo = "target" });
        AttachForwarder(drainSource, target);
        Assert.Equal(1, drainSource.DrainForwarding());

        dlqSource.Enqueue(NewFlowMessage("dlq-1"));
        var received = dlqSource.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, dlqSource.DeadLetter(received.LockToken!, "Bad", "Detail"));

        var targetEvents = targetHistory.Snapshot().Events;
        Assert.Contains(targetEvents, e =>
            e.Message.MessageId == "fwd-1" && e.Kind == DiagnosticEventKind.Forwarded &&
            e.EntityPath == "target" && e.SourceEntityPath == "forward-source");
        Assert.Contains(targetEvents, e =>
            e.Message.MessageId == "drain-1" && e.Kind == DiagnosticEventKind.Forwarded &&
            e.EntityPath == "target" && e.SourceEntityPath == "drain-source");
        Assert.Contains(targetEvents, e =>
            e.Message.MessageId == "dlq-1" && e.Kind == DiagnosticEventKind.DeadLetterForwarded &&
            e.EntityPath == "target" && e.SourceEntityPath == "dlq-source");
        Assert.DoesNotContain(targetEvents, e => e.EntityPath is "forward-source" or "drain-source" or "dlq-source");

        // 2. Multi-queue batch where first queue has History == null and second queue has History != null
        var batchHistory = new DiagnosticHistory(timeProvider: clock);
        using var untrackedQueue = CreateQueue("untracked", null, null, clock, history: null, tracker);
        using var trackedQueue = CreateQueue("tracked", null, null, clock, batchHistory, tracker);
        MessageQueue.EnqueueBatch([
            (untrackedQueue, NewFlowMessage("batch-untracked"), null),
            (trackedQueue, NewFlowMessage("batch-tracked"), null),
        ]);

        var batchEvents = batchHistory.Snapshot().Events;
        var recorded = Assert.Single(batchEvents);
        Assert.Equal(DiagnosticEventKind.Published, recorded.Kind);
        Assert.Equal("tracked", recorded.EntityPath);
        Assert.Equal("batch-tracked", recorded.Message.MessageId);

        // 3. Duplicate suppression recorded iff the suppressing entity itself has History
        var dupHistory = new DiagnosticHistory(timeProvider: clock);
        var dupWindow = TimeSpan.FromMinutes(10);
        using var dupUntrackedSource = CreateQueue("dup-source",
            new QueueOptions
            {
                ForwardTo = "dup-target",
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = dupWindow,
            }, null, clock, history: null, tracker);
        using var dupTrackedTarget = CreateQueue("dup-target",
            new QueueOptions
            {
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = dupWindow,
            }, null, clock, dupHistory, tracker);
        AttachForwarder(dupUntrackedSource, dupTrackedTarget);

        // First send accepted; second rejected by untracked source -> no DuplicateSuppressed in target history.
        Assert.Equal([1L], MessageQueue.EnqueueBatch([(dupUntrackedSource, NewFlowMessage("dup-source-hit"), null)]));
        Assert.Equal([0L], MessageQueue.EnqueueBatch([(dupUntrackedSource, NewFlowMessage("dup-source-hit"), null)]));
        Assert.DoesNotContain(dupHistory.Snapshot().Events, e => e.Kind == DiagnosticEventKind.DuplicateSuppressed);

        // Seed target directly, then send through untracked source -> target suppresses and records DuplicateSuppressed.
        Assert.Equal(2L, dupTrackedTarget.Enqueue(NewFlowMessage("dup-target-hit")));
        Assert.Equal([0L], MessageQueue.EnqueueBatch([(dupUntrackedSource, NewFlowMessage("dup-target-hit"), null)]));
        Assert.Contains(dupHistory.Snapshot().Events, e =>
            e.Kind == DiagnosticEventKind.DuplicateSuppressed &&
            e.Message.MessageId == "dup-target-hit" &&
            e.EntityPath == "DUP-TARGET");

        // Multi-queue batch with untracked first queue and tracked suppressing second queue.
        Assert.Equal([2L, 0L], MessageQueue.EnqueueBatch([
            (untrackedQueue, NewFlowMessage("batch-ok"), null),
            (dupTrackedTarget, NewFlowMessage("dup-target-hit"), null),
        ]));
        Assert.Equal(2, dupHistory.Snapshot().Events.Count(e =>
            e.Kind == DiagnosticEventKind.DuplicateSuppressed &&
            e.Message.MessageId == "dup-target-hit"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Asymmetric_history_tracked_source_to_untracked_target_records_only_source_history(bool withFlowTracker)
    {
        var clock = new FakeTimeProvider(BaseTime);
        var sourceHistory = new DiagnosticHistory(timeProvider: clock);
        var tracker = withFlowTracker ? new MessageFlowTracker(clock) : null;
        var dupWindow = TimeSpan.FromMinutes(10);

        using var forwardSource = CreateQueue("forward-source",
            new QueueOptions
            {
                ForwardTo = "untracked-target",
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = dupWindow,
            }, null, clock, sourceHistory, tracker);
        using var drainSource = CreateQueue("drain-source", null, null, clock, sourceHistory, tracker);
        using var dlqSource = CreateQueue("dlq-source",
            new QueueOptions { ForwardDeadLetteredMessagesTo = "untracked-target" }, null, clock, sourceHistory, tracker);
        using var target = CreateQueue("untracked-target",
            new QueueOptions
            {
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = dupWindow,
            }, null, clock, history: null, tracker);
        AttachForwarder(forwardSource, target);
        AttachDeadLetterForwarder(dlqSource, target);

        // Forwarded EnqueueBatch: source records Published hop; target records no history.
        Assert.Equal([1L], MessageQueue.EnqueueBatch([(forwardSource, NewFlowMessage("fwd-src-only"), null)]));

        // Source-level duplicate suppression records on sourceHistory.
        Assert.Equal([0L], MessageQueue.EnqueueBatch([(forwardSource, NewFlowMessage("fwd-src-only"), null)]));

        // Target-only duplicate suppression does NOT record on sourceHistory.
        Assert.Equal(2L, target.Enqueue(NewFlowMessage("dup-untracked-target")));
        Assert.Equal([0L], MessageQueue.EnqueueBatch([(forwardSource, NewFlowMessage("dup-untracked-target"), null)]));

        // DrainForwarding from tracked source to untracked target.
        drainSource.Enqueue(NewFlowMessage("drain-src-only"));
        drainSource.UpdateOptions(new QueueOptions { ForwardTo = "untracked-target" });
        AttachForwarder(drainSource, target);
        Assert.Equal(1, drainSource.DrainForwarding());

        // TransferToForwardedDeadLetter from tracked source to untracked target.
        dlqSource.Enqueue(NewFlowMessage("dlq-src-only"));
        var received = dlqSource.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, dlqSource.DeadLetter(received.LockToken!, "Bad", "Detail"));

        var sourceEvents = sourceHistory.Snapshot().Events;
        Assert.DoesNotContain(sourceEvents, e => e.EntityPath == "untracked-target");
        Assert.Contains(sourceEvents, e =>
            e.Message.MessageId == "fwd-src-only" && e.Kind == DiagnosticEventKind.Published &&
            e.EntityPath == "forward-source");
        Assert.Contains(sourceEvents, e =>
            e.Message.MessageId == "fwd-src-only" && e.Kind == DiagnosticEventKind.DuplicateSuppressed &&
            e.EntityPath == "FORWARD-SOURCE");
        Assert.DoesNotContain(sourceEvents, e =>
            e.Message.MessageId == "dup-untracked-target" && e.Kind == DiagnosticEventKind.DuplicateSuppressed);
        Assert.Contains(sourceEvents, e =>
            e.Message.MessageId == "drain-src-only" && e.Kind == DiagnosticEventKind.Removed &&
            e.EntityPath == "drain-source");
        Assert.Contains(sourceEvents, e =>
            e.Message.MessageId == "dlq-src-only" && e.Kind == DiagnosticEventKind.DeadLettered &&
            e.EntityPath == "dlq-source");
        Assert.Equal(4, target.Count);

        if (tracker is not null)
        {
            var fwdTraces = tracker.GetTraces().Where(t => t.MessageId == "fwd-src-only").ToArray();
            Assert.Equal(2, fwdTraces.Length);
            Assert.Equal([MessageFlowStepKind.Published, MessageFlowStepKind.Forwarded, MessageFlowStepKind.Enqueued],
                fwdTraces[0].Steps.Select(s => s.Kind));
            Assert.Equal([MessageFlowStepKind.Published, MessageFlowStepKind.Forwarded],
                fwdTraces[1].Steps.Select(s => s.Kind));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Asymmetric_multihop_flow_tracker_keeps_single_connected_trace(bool durable)
    {
        RunCase(durable, (store, clock, tracker) =>
        {
            using var source = CreateQueue("source", new QueueOptions { ForwardTo = "mid" },
                store, clock, history: null, tracker: null);
            using var mid = CreateQueue("mid", new QueueOptions { ForwardTo = "target" },
                store, clock, history: null, tracker);
            using var target = CreateQueue("target", null, store, clock, history: null, tracker);
            AttachForwarder(source, mid);
            AttachForwarder(mid, target);

            // Exercises LockAndExpand's two ExpandForwarding passes; must not leave an orphan preview trace.
            MessageQueue.EnqueueBatch([(source, NewFlowMessage("hop-batch"), null)]);

            var trace = Assert.Single(tracker.GetTraces());
            Assert.Equal([MessageFlowStepKind.Forwarded, MessageFlowStepKind.Enqueued],
                trace.Steps.Select(s => s.Kind));
            Assert.Equal("mid", trace.Steps[0].SourceEntity);
            Assert.Equal("target", trace.Steps[0].TargetEntity);
            Assert.Equal("target", trace.Steps[1].TargetEntity);
            Assert.Equal(trace.FlowId, trace.Steps[0].FlowId);
            Assert.Equal(trace.FlowId, trace.Steps[1].FlowId);
        });

        RunCase(durable, (store, clock, tracker) =>
        {
            using var source = CreateQueue("source", null, store, clock, history: null, tracker: null);
            using var mid = CreateQueue("mid", new QueueOptions { ForwardTo = "target" },
                store, clock, history: null, tracker);
            using var target = CreateQueue("target", null, store, clock, history: null, tracker);
            AttachForwarder(mid, target);

            source.Enqueue(NewFlowMessage("hop-drain-active"));
            source.UpdateOptions(new QueueOptions { ForwardTo = "mid" });
            AttachForwarder(source, mid);
            Assert.Equal(1, source.DrainForwarding());

            var trace = Assert.Single(tracker.GetTraces());
            Assert.Equal([MessageFlowStepKind.Forwarded, MessageFlowStepKind.Enqueued],
                trace.Steps.Select(s => s.Kind));
            Assert.Equal("mid", trace.Steps[0].SourceEntity);
            Assert.Equal("target", trace.Steps[0].TargetEntity);
            Assert.Equal("target", trace.Steps[1].TargetEntity);
        });

        RunCase(durable, (store, clock, tracker) =>
        {
            using var source = CreateQueue("source", null, store, clock, history: null, tracker: null);
            using var mid = CreateQueue("mid", new QueueOptions { ForwardTo = "target" },
                store, clock, history: null, tracker);
            using var target = CreateQueue("target", null, store, clock, history: null, tracker);
            AttachForwarder(mid, target);

            source.Schedule(NewFlowMessage("hop-drain-scheduled"), clock.GetUtcNow().AddMinutes(5));
            source.UpdateOptions(new QueueOptions { ForwardTo = "mid" });
            AttachForwarder(source, mid);
            Assert.Equal(1, source.DrainForwarding());

            clock.Advance(TimeSpan.FromMinutes(5));
            var received = target.Receive(ReceiveMode.ReceiveAndDelete);
            Assert.NotNull(received);
            Assert.Equal("hop-drain-scheduled", received.MessageId);

            var trace = Assert.Single(tracker.GetTraces());
            Assert.Equal(
            [
                MessageFlowStepKind.Forwarded,
                MessageFlowStepKind.Scheduled,
                MessageFlowStepKind.Activated,
                MessageFlowStepKind.ReceivedAndDeleted,
            ], trace.Steps.Select(s => s.Kind));
        });

        RunCase(durable, (store, clock, tracker) =>
        {
            using var source = CreateQueue("source",
                new QueueOptions { ForwardDeadLetteredMessagesTo = "mid" },
                store, clock, history: null, tracker: null);
            using var mid = CreateQueue("mid", new QueueOptions { ForwardTo = "target" },
                store, clock, history: null, tracker);
            using var target = CreateQueue("target", null, store, clock, history: null, tracker);
            AttachForwarder(mid, target);
            AttachDeadLetterForwarder(source, mid);

            source.Enqueue(NewFlowMessage("hop-dlq"));
            var received = source.Receive(ReceiveMode.PeekLock)!;
            Assert.Equal(SettlementResult.Success, source.DeadLetter(received.LockToken!, "Bad", "Detail"));

            var trace = Assert.Single(tracker.GetTraces());
            Assert.Equal(
            [
                MessageFlowStepKind.Forwarded,
                MessageFlowStepKind.DeadLetterForwarded,
                MessageFlowStepKind.Enqueued,
            ], trace.Steps.Select(s => s.Kind));
            Assert.Equal("mid", trace.Steps[0].SourceEntity);
            Assert.Equal("target", trace.Steps[0].TargetEntity);
            Assert.Equal("source", trace.Steps[1].SourceEntity);
            Assert.Equal("target", trace.Steps[1].TargetEntity);
            Assert.Equal("target", trace.Steps[2].TargetEntity);
            Assert.Equal("Bad", trace.Steps[2].Reason);
            Assert.Equal("Detail", trace.Steps[2].Detail);
        });

        static void RunCase(bool durableMode, Action<SqliteQueueStore?, FakeTimeProvider, MessageFlowTracker> body)
        {
            string? directory = null;
            SqliteQueueStore? store = null;
            try
            {
                var clock = new FakeTimeProvider(BaseTime);
                var tracker = new MessageFlowTracker(clock);
                if (durableMode)
                {
                    directory = Path.Combine(Path.GetTempPath(), $"servicebus-lite-multihop-{Guid.NewGuid():N}");
                    Directory.CreateDirectory(directory);
                    store = new SqliteQueueStore(Path.Combine(directory, "queues.db"));
                }

                body(store, clock, tracker);
            }
            finally
            {
                store?.Dispose();
                if (directory is not null && Directory.Exists(directory))
                {
                    Directory.Delete(directory, recursive: true);
                }
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void LockAndExpand_queue_to_topic_fanout_suppresses_preview_rule_matched_branches(bool sourceHasFlowTracker)
    {
        var clock = new FakeTimeProvider(BaseTime);
        var tracker = new MessageFlowTracker(clock);
        using var source = CreateQueue("entry", new QueueOptions { ForwardTo = "events" },
            null, clock, history: null, tracker: sourceHasFlowTracker ? tracker : null);
        using var subA = CreateQueue("events/Subscriptions/sub-a", null, null, clock, history: null, tracker);
        using var subB = CreateQueue("events/Subscriptions/sub-b", null, null, clock, history: null, tracker);

        int expansions = 0;
        source.Forwarder = (from, message, scheduledFor, _) =>
        {
            expansions++;
            Guid flowId = message.FlowId ??= MessageFlowTracker.NewFlowId();
            Guid parentBranchId = message.BranchId ??= flowId;
            if (from.FlowTracker is { } sourceTracker)
            {
                sourceTracker.Record(new MessageFlowRecord(
                    flowId,
                    MessageFlowStepKind.Forwarded,
                    message.MessageId,
                    message.CorrelationId,
                    from.Name,
                    "events",
                    "events",
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    BranchId: parentBranchId,
                    Subject: message.Subject));
            }

            var targets = new List<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)>(2);
            foreach (var (subName, subQueue, ruleName) in new[]
            {
                ("sub-a", subA, "rule-a"),
                ("sub-b", subB, "rule-b"),
            })
            {
                Guid branchId = MessageFlowTracker.NewFlowId();
                tracker.Record(new MessageFlowRecord(
                    flowId,
                    MessageFlowStepKind.RuleMatched,
                    message.MessageId,
                    message.CorrelationId,
                    "events",
                    subQueue.Name,
                    "events",
                    subName,
                    ruleName,
                    null,
                    null,
                    null,
                    null,
                    BranchId: branchId,
                    ParentBranchId: parentBranchId,
                    Subject: message.Subject));

                var copy = NewFlowMessage(
                    message.MessageId!,
                    message.CorrelationId,
                    message.Subject,
                    copyRule: ruleName,
                    flowId: flowId,
                    branchId: branchId);
                targets.Add((subQueue, copy, scheduledFor));
            }

            return targets;
        };

        MessageQueue.EnqueueBatch([(source, NewFlowMessage("fanout-1"), null)]);

        Assert.Equal(2, expansions);
        var trace = Assert.Single(tracker.GetTraces());
        var expectedSteps = sourceHasFlowTracker ? 6 : 4;
        Assert.Equal(expectedSteps, trace.Steps.Count);

        var ruleMatched = trace.Steps.Where(s => s.Kind == MessageFlowStepKind.RuleMatched).ToArray();
        var enqueued = trace.Steps.Where(s => s.Kind == MessageFlowStepKind.Enqueued).ToArray();
        Assert.Equal(2, ruleMatched.Length);
        Assert.Equal(2, enqueued.Length);
        Assert.Equal(
            ruleMatched.Select(s => (s.TargetEntity, s.RuleName, s.BranchId)),
            enqueued.Select(s => (s.TargetEntity, s.RuleName, s.BranchId)));
        var distinctBranches = trace.Steps.Select(s => s.BranchId).Distinct().Count();
        Assert.Equal(sourceHasFlowTracker ? 3 : 2, distinctBranches);
    }

    [Fact]
    public void Mixed_batch_forwarding_records_each_source_in_its_own_history()
    {
        var clock = new FakeTimeProvider(BaseTime);
        var history1 = new DiagnosticHistory(timeProvider: clock);
        var history2 = new DiagnosticHistory(timeProvider: clock);
        var history3 = new DiagnosticHistory(timeProvider: clock);

        using var untrackedDirect = CreateQueue("untracked-direct", null, null, clock, history: null, tracker: null);
        using var untrackedTarget = CreateQueue("untracked-target", null, null, clock, history: null, tracker: null);
        using var trackedOtherH1 = CreateQueue("tracked-other-h1", null, null, clock, history1, tracker: null);
        using var trackedSourceH2 = CreateQueue("tracked-source-h2", new QueueOptions { ForwardTo = "untracked-target" },
            null, clock, history2, tracker: null);
        using var bareTrackedSourceH3 = CreateQueue("bare-source-h3", new QueueOptions { ForwardTo = "untracked-target" },
            null, clock, history3, tracker: null);

        AttachForwarder(trackedSourceH2, untrackedTarget);
        bareTrackedSourceH3.Forwarder = (from, message, scheduledFor, _) =>
            [(untrackedTarget, message.WithForwardingSource(from), scheduledFor)];

        // Order 1: untracked direct first, tracked forwarding source second (no duplicate detection)
        MessageQueue.EnqueueBatch([
            (untrackedDirect, NewFlowMessage("order1-direct"), null),
            (trackedSourceH2, NewFlowMessage("order1-fwd"), null),
        ]);

        // Order 2: tracked forwarding source first, untracked direct second
        MessageQueue.EnqueueBatch([
            (trackedSourceH2, NewFlowMessage("order2-fwd"), null),
            (untrackedDirect, NewFlowMessage("order2-direct"), null),
        ]);

        // Distinct histories H1 and H2 in the same batch: H2 must own trackedSourceH2's Published event, never H1
        MessageQueue.EnqueueBatch([
            (trackedOtherH1, NewFlowMessage("distinct-h1"), null),
            (trackedSourceH2, NewFlowMessage("distinct-h2-fwd"), null),
        ]);

        // Bare WithForwardingSource forwarder (no ForwardHops) in a mixed batch with untracked first queue
        MessageQueue.EnqueueBatch([
            (untrackedDirect, NewFlowMessage("bare-direct"), null),
            (bareTrackedSourceH3, NewFlowMessage("bare-h3-fwd"), null),
        ]);

        var h1Events = history1.Snapshot().Events;
        var h1Single = Assert.Single(h1Events);
        Assert.Equal("distinct-h1", h1Single.Message.MessageId);
        Assert.Equal("tracked-other-h1", h1Single.EntityPath);
        Assert.Equal(DiagnosticEventKind.Published, h1Single.Kind);

        var h2Events = history2.Snapshot().Events;
        Assert.Equal(
            ["order1-fwd", "order2-fwd", "distinct-h2-fwd"],
            h2Events.Select(e => e.Message.MessageId));
        Assert.All(h2Events, e =>
        {
            Assert.Equal(DiagnosticEventKind.Published, e.Kind);
            Assert.Equal("tracked-source-h2", e.EntityPath);
        });

        var h3Events = history3.Snapshot().Events;
        var h3Single = Assert.Single(h3Events);
        Assert.Equal("bare-h3-fwd", h3Single.Message.MessageId);
        Assert.Equal("bare-source-h3", h3Single.EntityPath);
        Assert.Equal(DiagnosticEventKind.Published, h3Single.Kind);
    }

    [Fact]
    public void Contiguous_multihop_history_ownership_skips_untracked_hops_and_preserves_sources()
    {
        var clock = new FakeTimeProvider(BaseTime);

        // 1. Q1[H1] -> Q2[null] -> Q3[H2] -> Q4[null]
        var h1 = new DiagnosticHistory(timeProvider: clock);
        var h2 = new DiagnosticHistory(timeProvider: clock);
        using var q1 = CreateQueue("Q1", new QueueOptions { ForwardTo = "Q2" }, null, clock, h1, tracker: null);
        using var q2 = CreateQueue("Q2", new QueueOptions { ForwardTo = "Q3" }, null, clock, history: null, tracker: null);
        using var q3 = CreateQueue("Q3", new QueueOptions { ForwardTo = "Q4" }, null, clock, h2, tracker: null);
        using var q4 = CreateQueue("Q4", null, null, clock, history: null, tracker: null);
        AttachForwarder(q1, q2);
        AttachForwarder(q2, q3);
        AttachForwarder(q3, q4);

        MessageQueue.EnqueueBatch([(q1, NewFlowMessage("chain-1"), null)]);
        Assert.Equal(1, q4.Count);

        var h1Event = Assert.Single(h1.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Published, h1Event.Kind);
        Assert.Equal("Q1", h1Event.EntityPath);
        Assert.Null(h1Event.SourceEntityPath);

        var h2Event = Assert.Single(h2.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Forwarded, h2Event.Kind);
        Assert.Equal("Q3", h2Event.EntityPath);
        Assert.Equal("Q2", h2Event.SourceEntityPath);
        Assert.Equal(h1Event.Message.RootInstanceId, h2Event.Message.RootInstanceId);

        // 2. Q1[null] -> Q2[H2] -> Q3[null] across EnqueueBatch and DrainForwarding
        var midBatchHistory = new DiagnosticHistory(timeProvider: clock);
        using var batchSrc = CreateQueue("B1", new QueueOptions { ForwardTo = "B2" }, null, clock, history: null, tracker: null);
        using var batchMid = CreateQueue("B2", new QueueOptions { ForwardTo = "B3" }, null, clock, midBatchHistory, tracker: null);
        using var batchDst = CreateQueue("B3", null, null, clock, history: null, tracker: null);
        AttachForwarder(batchSrc, batchMid);
        AttachForwarder(batchMid, batchDst);

        MessageQueue.EnqueueBatch([(batchSrc, NewFlowMessage("mid-batch"), null)]);
        Assert.Equal(1, batchDst.Count);

        var midBatchEvent = Assert.Single(midBatchHistory.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Forwarded, midBatchEvent.Kind);
        Assert.Equal("B2", midBatchEvent.EntityPath);
        Assert.Equal("B1", midBatchEvent.SourceEntityPath);

        var midDrainHistory = new DiagnosticHistory(timeProvider: clock);
        using var drainSrc = CreateQueue("D1", null, null, clock, history: null, tracker: null);
        using var drainMid = CreateQueue("D2", new QueueOptions { ForwardTo = "D3" }, null, clock, midDrainHistory, tracker: null);
        using var drainDst = CreateQueue("D3", null, null, clock, history: null, tracker: null);
        AttachForwarder(drainMid, drainDst);

        drainSrc.Enqueue(NewFlowMessage("mid-drain"));
        drainSrc.UpdateOptions(new QueueOptions { ForwardTo = "D2" });
        AttachForwarder(drainSrc, drainMid);
        Assert.Equal(1, drainSrc.DrainForwarding());
        Assert.Equal(1, drainDst.Count);

        var midDrainEvent = Assert.Single(midDrainHistory.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Forwarded, midDrainEvent.Kind);
        Assert.Equal("D2", midDrainEvent.EntityPath);
        Assert.Equal("D1", midDrainEvent.SourceEntityPath);
    }

    [Fact]
    public void DeadLetter_forward_through_untracked_hop_records_forwarded_on_downstream_target()
    {
        var clock = new FakeTimeProvider(BaseTime);
        var h1 = new DiagnosticHistory(timeProvider: clock);
        var h3 = new DiagnosticHistory(timeProvider: clock);

        using var q1 = CreateQueue("Q1", new QueueOptions { ForwardDeadLetteredMessagesTo = "Q2" },
            null, clock, h1, tracker: null);
        using var q2 = CreateQueue("Q2", new QueueOptions { ForwardTo = "Q3" },
            null, clock, history: null, tracker: null);
        using var q3 = CreateQueue("Q3", null, null, clock, h3, tracker: null);
        AttachForwarder(q2, q3);
        AttachDeadLetterForwarder(q1, q2);

        q1.Enqueue(NewFlowMessage("dlq-chain-1"));
        var received = q1.Receive(ReceiveMode.PeekLock)!;
        Assert.Equal(SettlementResult.Success, q1.DeadLetter(received.LockToken!, "Bad", "Detail"));

        var h1Events = h1.Snapshot().Events;
        Assert.All(h1Events, e => Assert.Equal("Q1", e.EntityPath));
        Assert.Contains(h1Events, e => e.Kind == DiagnosticEventKind.DeadLettered);

        var h3Event = Assert.Single(h3.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Forwarded, h3Event.Kind);
        Assert.Equal("Q3", h3Event.EntityPath);
        Assert.Equal("Q2", h3Event.SourceEntityPath);
        Assert.Equal(h1Events[0].Message.RootInstanceId, h3Event.Message.RootInstanceId);
    }

    [Fact]
    public void Mixed_batch_untracked_topic_marker_never_leaks_history_or_publication_lineage()
    {
        var clock = new FakeTimeProvider(BaseTime);
        var h1 = new DiagnosticHistory(timeProvider: clock);
        var h2 = new DiagnosticHistory(timeProvider: clock);

        using var trackedQueue = CreateQueue("tracked-q", null, null, clock, h1, tracker: null);
        using var trackedTopic = CreateQueue("topic-1/$scheduled", null, null, clock, h1, tracker: null, topicName: "topic-1");
        using var untrackedTopic = CreateQueue("topic-2/$scheduled", null, null, clock, history: null, tracker: null, topicName: "topic-2");
        using var trackedSub2 = CreateQueue("topic-2/Subscriptions/sub-2", null, null, clock, h2, tracker: null);

        // Order 1: tracked queue first, untracked topic marker second
        MessageQueue.EnqueueBatch([
            (trackedQueue, NewFlowMessage("q-first"), null),
            (untrackedTopic, new Message
            {
                Payload = [],
                MessageId = "untracked-topic-1",
                PublishTopic = "topic-2",
                DiagnosticUnmatched = true,
            }, null),
        ]);

        // Order 2: untracked topic marker first, tracked queue second
        MessageQueue.EnqueueBatch([
            (untrackedTopic, new Message
            {
                Payload = [],
                MessageId = "untracked-topic-2",
                PublishTopic = "topic-2",
                DiagnosticUnmatched = true,
            }, null),
            (trackedQueue, NewFlowMessage("q-second"), null),
        ]);

        Assert.Equal(
            ["q-first", "q-second"],
            h1.Snapshot().Events.Select(e => e.Message.MessageId));
        Assert.DoesNotContain(h1.Snapshot().Events, e => e.EntityPath == "topic-2");

        // Tracked topic 1 followed by untracked topic 2 with a tracked subscription copy (CopyRule = "r2", DiagnosticParent = null)
        var topic1Identity = MessageQueue.CreateDiagnosticMessage(NewFlowMessage("topic-1-msg"));
        MessageQueue.EnqueueBatch([
            (trackedTopic, new Message
            {
                Payload = [],
                MessageId = "topic-1-msg",
                PublishTopic = "topic-1",
                DiagnosticIdentity = topic1Identity,
            }, null),
            (untrackedTopic, new Message
            {
                Payload = [],
                MessageId = "topic-2-msg",
                PublishTopic = "topic-2",
            }, null),
            (trackedSub2, NewFlowMessage("topic-2-msg", copyRule: "r2", diagnosticParent: null), null),
        ]);

        var h1Events = h1.Snapshot().Events;
        Assert.DoesNotContain(h1Events, e => e.EntityPath == "topic-2");
        var topic1Event = Assert.Single(h1Events, e => e.EntityPath == "topic-1");

        var sub2Event = Assert.Single(h2.Snapshot().Events);
        Assert.Equal("topic-2/Subscriptions/sub-2", sub2Event.EntityPath);
        Assert.Equal("topic-2-msg", sub2Event.Message.MessageId);
        Assert.NotEqual(topic1Event.Message.RootInstanceId, sub2Event.Message.RootInstanceId);
        Assert.Null(sub2Event.Message.ParentInstanceId);
    }

    [Fact]
    public void Mixed_batch_topic_publication_does_not_leak_to_independent_sends_and_flows_through_untracked_topic()
    {
        var clock = new FakeTimeProvider(BaseTime);
        var h1 = new DiagnosticHistory(timeProvider: clock);
        var h2 = new DiagnosticHistory(timeProvider: clock);
        var h3 = new DiagnosticHistory(timeProvider: clock);

        using var topic1 = CreateQueue("topic-1/$scheduled", null, null, clock, h1, tracker: null, topicName: "topic-1");
        using var q1 = CreateQueue("Q1", new QueueOptions { ForwardTo = "Q2" }, null, clock, history: null, tracker: null);
        using var q2 = CreateQueue("Q2", null, null, clock, h2, tracker: null);
        using var q3 = CreateQueue("Q3", new QueueOptions { ForwardTo = "topic-2" }, null, clock, history: null, tracker: null);
        using var topic2 = CreateQueue("topic-2/$scheduled", null, null, clock, h3, tracker: null, topicName: "topic-2");
        AttachForwarder(q1, q2);

        // Part A: Tracked PublishTopic marker (H1) followed by independent forwarded queue (Q1[null]->Q2[H2])
        // and independent forwarded topic marker (Q3[null]->Topic2[H3]).
        var topic1Identity = MessageQueue.CreateDiagnosticMessage(NewFlowMessage("t1-msg"));
        var forwardedTopic2Marker = new Message
        {
            Payload = [],
            MessageId = "t2-msg",
            PublishTopic = "topic-2",
            ForwardHops = [new DiagnosticForwardHop("Q3", "topic-2", StepIdentity: null, History: null)],
        }.WithForwardingSource(q3);

        MessageQueue.EnqueueBatch([
            (topic1, new Message
            {
                Payload = [],
                MessageId = "t1-msg",
                PublishTopic = "topic-1",
                DiagnosticIdentity = topic1Identity,
            }, null),
            (q1, NewFlowMessage("q1-to-q2"), null),
            (topic2, forwardedTopic2Marker, null),
        ]);

        var t1Event = Assert.Single(h1.Snapshot().Events);
        Assert.Equal("topic-1", t1Event.EntityPath);

        var q2Event = Assert.Single(h2.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Forwarded, q2Event.Kind);
        Assert.Equal("Q2", q2Event.EntityPath);
        Assert.Equal("Q1", q2Event.SourceEntityPath);
        Assert.Null(q2Event.Message.ParentInstanceId);
        Assert.NotEqual(topic1Identity.RootInstanceId, q2Event.Message.RootInstanceId);

        var t2Event = Assert.Single(h3.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Forwarded, t2Event.Kind);
        Assert.Equal("topic-2", t2Event.EntityPath);
        Assert.Equal("Q3", t2Event.SourceEntityPath);
        Assert.Null(t2Event.Message.ParentInstanceId);
        Assert.NotEqual(topic1Identity.RootInstanceId, t2Event.Message.RootInstanceId);

        // Part B: Q1[H1] -> Topic[null] -> Sub[H2] preserves Copied (RuleName) and Q1's RootInstanceId
        var srcHistory = new DiagnosticHistory(timeProvider: clock);
        var subHistory = new DiagnosticHistory(timeProvider: clock);
        using var srcQueue = CreateQueue("Q1-src", new QueueOptions { ForwardTo = "untracked-topic" },
            null, clock, srcHistory, tracker: null);
        using var untrackedTopic = CreateQueue("untracked-topic/$scheduled", null, null, clock,
            history: null, tracker: null, topicName: "untracked-topic");
        using var trackedSub = CreateQueue("untracked-topic/Subscriptions/sub-1", null, null, clock,
            subHistory, tracker: null);

        var srcIdentity = MessageQueue.CreateDiagnosticMessage(NewFlowMessage("q-to-untracked-topic"));
        var untrackedTopicMarker = new Message
        {
            Payload = [],
            MessageId = "q-to-untracked-topic",
            PublishTopic = "untracked-topic",
            ForwardHops =
            [
                new DiagnosticForwardHop("Q1-src", "untracked-topic", StepIdentity: srcIdentity, History: srcHistory),
            ],
        }.WithForwardingSource(srcQueue);

        MessageQueue.EnqueueBatch([
            (untrackedTopic, untrackedTopicMarker, null),
            (trackedSub, NewFlowMessage("q-to-untracked-topic", copyRule: "r1", diagnosticParent: null), null),
        ]);

        var srcEvent = Assert.Single(srcHistory.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Published, srcEvent.Kind);
        Assert.Equal("Q1-src", srcEvent.EntityPath);

        var subEvent = Assert.Single(subHistory.Snapshot().Events);
        Assert.Equal(DiagnosticEventKind.Copied, subEvent.Kind);
        Assert.Equal("untracked-topic/Subscriptions/sub-1", subEvent.EntityPath);
        Assert.Equal("r1", subEvent.RuleName);
        Assert.Equal(srcEvent.Message.RootInstanceId, subEvent.Message.RootInstanceId);
        Assert.Equal(srcEvent.Message.InstanceId, subEvent.Message.ParentInstanceId);
    }
}
