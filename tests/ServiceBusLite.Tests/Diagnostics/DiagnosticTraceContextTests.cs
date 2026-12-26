using ServiceBusLite.Broker.Diagnostics;
using Xunit;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Tests.Diagnostics;

public sealed class DiagnosticTraceContextTests
{
    private const string ValidTraceParent = "00-11111111111111111111111111111111-2222222222222222-01";
    private const string ValidDiagnosticId = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01";

    [Fact]
    public void Extract_prefers_traceparent_falls_back_to_diagnostic_id_and_ignores_invalid_or_arbitrary_properties()
    {
        var both = new Dictionary<string, object?>
        {
            ["traceparent"] = ValidTraceParent,
            ["Diagnostic-Id"] = ValidDiagnosticId,
            ["tracestate"] = "vendor=secret",
            ["custom"] = "do-not-capture"
        };
        var extracted = DiagnosticTraceContext.Extract(both);
        Assert.Equal(("11111111111111111111111111111111", "traceparent"), extracted);

        var fallback = new Dictionary<string, object?>
        {
            ["traceparent"] = "not-a-traceparent",
            ["Diagnostic-Id"] = ValidDiagnosticId
        };
        Assert.Equal(("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "Diagnostic-Id"), DiagnosticTraceContext.Extract(fallback));

        var invalid = new Dictionary<string, object?>
        {
            ["traceparent"] = "00-00000000000000000000000000000000-2222222222222222-01",
            ["Diagnostic-Id"] = "00-11111111111111111111111111111111-0000000000000000-01",
            ["other"] = ValidTraceParent
        };
        Assert.Null(DiagnosticTraceContext.Extract(invalid));
        Assert.Null(DiagnosticTraceContext.Extract(null));
    }

    [Fact]
    public void Multi_hop_copies_preserve_root_instance_id_and_immediate_parent_and_omit_oversized_metadata()
    {
        var root = new DiagnosticMessage("parcel-1", "corr-1", "ParcelAccepted", ValidTraceParent, "traceparent");
        Assert.Equal(root.InstanceId, root.RootInstanceId);
        Assert.Null(root.ParentInstanceId);
        Assert.Equal("11111111111111111111111111111111", root.TraceId);
        Assert.Equal("traceparent", root.TraceSource);
        Assert.Equal("ParcelAccepted", root.Subject);

        var subCopy = root.CreateCopy();
        Assert.Equal(root.InstanceId, subCopy.ParentInstanceId);
        Assert.Equal(root.InstanceId, subCopy.RootInstanceId);
        Assert.Equal(root.TraceId, subCopy.TraceId);

        var forwarded = subCopy.CreateCopy("parcel-1", "corr-1", "ParcelAccepted");
        Assert.Equal(subCopy.InstanceId, forwarded.ParentInstanceId);
        Assert.Equal(root.InstanceId, forwarded.RootInstanceId);
        Assert.NotEqual(subCopy.InstanceId, forwarded.InstanceId);

        string huge = new('s', 200);
        var oversized = new DiagnosticMessage(huge, huge, huge, "not-valid-hex", "custom-header");
        Assert.Null(oversized.MessageId);
        Assert.Null(oversized.CorrelationId);
        Assert.Null(oversized.Subject);
        Assert.Null(oversized.TraceId);
        Assert.Null(oversized.TraceSource);
    }

    [Fact]
    public void Snapshot_returns_chronological_metadata_with_source_entity_path_and_eviction_gaps()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 2, 1, 0, 0, 0, TimeSpan.Zero));
        var history = new DiagnosticHistory(capacity: 3, bodyByteBudget: 128, timeProvider: clock);
        var root = new DiagnosticMessage("m1", "c1", "ParcelAccepted");
        var copy = root.CreateCopy();

        history.Record(Published, root, "parcels", body: "secret-body"u8.ToArray());
        history.Record(Copied, copy, "parcels/Subscriptions/sorting", ruleName: "$Default");
        history.Record(Forwarded, copy.CreateCopy(), "sorting-work", sequenceNumber: 1,
            sourceEntityPath: "parcels/Subscriptions/sorting");
        history.Record(Completed, copy.CreateCopy(), "sorting-work", sequenceNumber: 1, deliveryAttempt: 1);

        var snapshot = history.Snapshot();
        Assert.Equal(history.BrokerInstanceId, snapshot.BrokerInstanceId);
        Assert.True(snapshot.Enabled);
        Assert.Equal(4, snapshot.Latest);
        Assert.Equal(1, snapshot.MissingThrough);
        Assert.Equal(3, snapshot.Events.Count);
        Assert.Equal([2L, 3L, 4L], snapshot.Events.Select(e => e.Cursor.Position));
        Assert.Equal("parcels/Subscriptions/sorting", snapshot.Events[1].SourceEntityPath);
        Assert.Equal("sorting-work", snapshot.Events[1].EntityPath);
        Assert.Equal(Forwarded, snapshot.Events[1].Kind);

        string hugePath = new('p', 600);
        history.Record(Forwarded, copy.CreateCopy(), "ok-target", sourceEntityPath: hugePath);
        var afterHuge = history.Snapshot();
        Assert.Null(afterHuge.Events[^1].SourceEntityPath);
    }
}
