using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class LifecycleObservationTests
{
    [Theory]
    [InlineData(DiagnosticEventKind.Completed, "Completed")]
    [InlineData(DiagnosticEventKind.Expired, "Expired")]
    [InlineData(DiagnosticEventKind.DeadLettered, "DeadLettered")]
    [InlineData(DiagnosticEventKind.Forwarded, "Forwarded")]
    [InlineData(DiagnosticEventKind.Deferred, "Deferred")]
    [InlineData(DiagnosticEventKind.Scheduled, "Scheduled")]
    [InlineData(DiagnosticEventKind.Delivered, "Delivered")]
    [InlineData(DiagnosticEventKind.Published, "Unknown")]
    public void Observation_is_supported_by_retained_event(
        DiagnosticEventKind kind,
        string expected
    )
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);
        var message = new DiagnosticMessage("parcel");
        history.Record(kind, message, "orders", sequenceNumber: 1);

        var observation = LifecycleDiagnostics.Observe(
            diagnostics.TraceMessage(new(MessageId: "parcel"))
        );

        Assert.Equal(expected, observation.State);
        Assert.Equal(kind.ToString(), observation.Evidence?.Result);
        Assert.Equal(1, observation.Evidence?.Position);
    }

    [Fact]
    public void Missing_ambiguous_and_truncated_history_is_not_completion()
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);
        Assert.Equal(
            "Unknown",
            LifecycleDiagnostics.Observe(diagnostics.TraceMessage(new(MessageId: "missing"))).State
        );

        var first = new DiagnosticMessage("same");
        history.Record(DiagnosticEventKind.Published, first, "orders");
        history.Record(DiagnosticEventKind.Completed, first, "orders");
        Assert.Equal(
            "Incomplete",
            LifecycleDiagnostics
                .Observe(diagnostics.TraceMessage(new(MessageId: "same", MaxEvents: 1)))
                .State
        );
        history.Record(DiagnosticEventKind.Published, new DiagnosticMessage("same"), "orders");
        Assert.Equal(
            "Ambiguous",
            LifecycleDiagnostics.Observe(diagnostics.TraceMessage(new(MessageId: "same"))).State
        );
    }
}
