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
}
