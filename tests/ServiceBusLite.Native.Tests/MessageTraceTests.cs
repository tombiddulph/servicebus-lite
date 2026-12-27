using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Transport;
using Xunit;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Native.Tests;

public sealed class MessageTraceTests
{
    private const string TraceParentA = "00-11111111111111111111111111111111-1111111111111111-01";
    private const string TraceParentB = "00-11111111111111111111111111111111-2222222222222222-01";
    private const string TraceIdHex = "11111111111111111111111111111111";

    [Fact]
    public void TraceMessage_pages_a_fixed_snapshot_and_rejects_expired_history()
    {
        var history = new DiagnosticHistory(capacity: 512);
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);
        var root = new DiagnosticMessage("paging", "shared");
        history.Record(Published, root, "parcels");
        for (int i = 0; i < 160; i++)
        {
            history.Record(Copied, root.CreateCopy(), $"depot-{i}");
        }
        for (int i = 0; i < 30; i++)
        {
            history.Record(Published, new DiagnosticMessage($"related-{i}", "shared"), "other");
        }
        var query = new MessageTraceQuery(
            PublicationId: root.InstanceId,
            MaxEvents: 17,
            MaxRelated: 3
        );
        var first = diagnostics.TraceMessage(query);
        Assert.Equal(161, first.RetainedEventCount);
        Assert.Equal(30, first.RetainedRelatedCount);
        query = query with
        {
            BrokerInstanceId = first.BrokerInstanceId,
            SnapshotPosition = first.LatestPosition,
            SnapshotMissingThrough = first.MissingThrough,
        };
        history.Record(Completed, root, "parcels");
        history.Record(Published, new DiagnosticMessage("late", "shared"), "other");
        var positions = new List<long>();
        var related = new List<Guid>();
        MessageTraceResult page;
        do
        {
            page = diagnostics.TraceMessage(query);
            positions.AddRange(page.BrokerObservedEvents.Select(item => item.Position));
            related.AddRange(page.RelatedSends.Select(item => item.Summary.PublicationId));
            query = query with
            {
                EventsAfter =
                    page.BrokerObservedEvents.Count > 0
                        ? page.BrokerObservedEvents[^1].Position
                        : query.EventsAfter,
                RelatedAfter =
                    page.RelatedSends.Count > 0
                        ? page.RelatedSends[^1].FirstPosition
                        : query.RelatedAfter,
            };
        } while (page.EventsTruncated || page.RelatedTruncated);
        Assert.Equal(161, positions.Count);
        Assert.Equal(positions.Order(), positions);
        Assert.Equal(161, positions.Distinct().Count());
        Assert.Equal(30, related.Distinct().Count());
        for (int i = 0; i < 512; i++)
        {
            history.Record(Published, new DiagnosticMessage($"noise-{i}"), "noise");
        }
        Assert.Equal(
            ManagementError.StaleTarget,
            Assert.Throws<ManagementException>(() => diagnostics.TraceMessage(query)).Error
        );
    }

    [Fact]
    public void TraceMessage_resolves_by_entity_and_sequence_and_separates_broker_observed_flow_from_related_sends()
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);

        var parcelRoot = new DiagnosticMessage(
            "parcel-1",
            "corr-42",
            "ParcelAccepted",
            TraceParentA,
            "traceparent"
        );
        var sortingSub = parcelRoot.CreateCopy();
        var sortingQueue = sortingSub.CreateCopy();
        var trackingSub = parcelRoot.CreateCopy();

        history.Record(Published, parcelRoot, "parcels");
        history.Record(Copied, sortingSub, "parcels/Subscriptions/sorting", ruleName: "to-sorting");
        history.Record(
            Forwarded,
            sortingQueue,
            "sorting-work",
            sequenceNumber: 1,
            sourceEntityPath: "parcels/Subscriptions/sorting"
        );
        history.Record(
            Copied,
            trackingSub,
            "parcels/Subscriptions/tracking",
            sequenceNumber: 1,
            ruleName: "$Default"
        );
        history.Record(
            Delivered,
            sortingQueue,
            "sorting-work",
            sequenceNumber: 1,
            deliveryAttempt: 1
        );
        history.Record(
            Completed,
            sortingQueue,
            "sorting-work",
            sequenceNumber: 1,
            deliveryAttempt: 1
        );

        var routeRoot = new DiagnosticMessage(
            "route-1",
            "corr-42",
            "RouteAssigned",
            TraceParentB,
            "Diagnostic-Id"
        );
        var routeSub = routeRoot.CreateCopy();
        history.Record(Published, routeRoot, "routes");
        history.Record(
            Copied,
            routeSub,
            "routes/Subscriptions/dispatch",
            sequenceNumber: 1,
            ruleName: "$Default"
        );

        var unrelated = new DiagnosticMessage("other-1", "corr-999", "OtherEvent");
        history.Record(Published, unrelated, "other", sequenceNumber: 1);

        MessageTraceResult trace = diagnostics.TraceMessage(
            new MessageTraceQuery(EntityPath: "sorting-work", SequenceNumber: 1)
        );

        Assert.Equal(MessageTraceResolution.Resolved, trace.Resolution);
        Assert.NotNull(trace.Target);
        Assert.Equal(parcelRoot.InstanceId, trace.Target.PublicationId);
        Assert.Equal("ParcelAccepted", trace.Target.Subject);
        Assert.Equal(TraceIdHex, trace.Target.TraceId);
        Assert.Equal("traceparent", trace.Target.TraceSource);
        Assert.Equal(6, trace.BrokerObservedEvents.Count);
        Assert.Equal(
            ["Published", "Copied", "Forwarded", "Copied", "Delivered", "Completed"],
            trace.BrokerObservedEvents.Select(e => e.Result)
        );
        Assert.Equal(
            "parcels/Subscriptions/sorting",
            trace.BrokerObservedEvents[2].SourceEntityPath
        );
        Assert.Equal("sorting-work", trace.BrokerObservedEvents[2].EntityPath);
        Assert.All(trace.BrokerObservedEvents, e =>
            Assert.Equal(parcelRoot.InstanceId, e.RootInstanceId)
        );

        RelatedMessageTrace related = Assert.Single(trace.RelatedSends);
        Assert.Equal(routeRoot.InstanceId, related.Summary.PublicationId);
        Assert.Equal("RouteAssigned", related.Summary.Subject);
        Assert.Equal(2, related.Evidence.Count);
        Assert.Contains(related.Evidence, e =>
            e.Kind == TraceEvidenceKind.CorrelationId
            && e.Value == "corr-42"
            && e.Explanation.Contains("do not prove causality", StringComparison.OrdinalIgnoreCase)
        );
        Assert.Contains(related.Evidence, e =>
            e.Kind == TraceEvidenceKind.TraceId
            && e.Value == TraceIdHex
            && e.Source == "Diagnostic-Id"
            && e.Explanation.Contains("do not prove causality", StringComparison.OrdinalIgnoreCase)
        );
        Assert.Contains(trace.Notes, n => n.Kind == TraceNoteKind.SharedIdDoesNotProveCausality);
        Assert.Empty(trace.Gaps);
    }

    [Fact]
    public void TraceMessage_reports_ambiguity_when_two_messages_reuse_a_message_id_and_disambiguates_by_entity_sequence()
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);

        var first = new DiagnosticMessage("dup-id", null, "FirstSend");
        var second = new DiagnosticMessage("dup-id", null, "SecondSend");
        history.Record(Published, first, "orders", sequenceNumber: 1);
        history.Record(Completed, first, "orders", sequenceNumber: 1, deliveryAttempt: 1);
        history.Record(Published, second, "orders", sequenceNumber: 2);

        MessageTraceResult ambiguous = diagnostics.TraceMessage(
            new MessageTraceQuery(MessageId: "dup-id")
        );
        Assert.Equal(MessageTraceResolution.Ambiguous, ambiguous.Resolution);
        Assert.Null(ambiguous.Target);
        Assert.Empty(ambiguous.BrokerObservedEvents);
        Assert.Equal(2, ambiguous.AmbiguousMatches.Count);
        Assert.Contains(ambiguous.Notes, n => n.Kind == TraceNoteKind.AmbiguousMatch);

        MessageTraceResult resolved = diagnostics.TraceMessage(
            new MessageTraceQuery(EntityPath: "orders", SequenceNumber: 1)
        );
        Assert.Equal(MessageTraceResolution.Resolved, resolved.Resolution);
        Assert.Equal(first.InstanceId, resolved.Target!.PublicationId);
        Assert.Equal(2, resolved.BrokerObservedEvents.Count);
        Assert.Empty(resolved.RelatedSends);
    }

    [Fact]
    public void TraceMessage_reports_missing_correlation_id_without_creating_false_links()
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);

        var first = new DiagnosticMessage("msg-1", correlationId: null, subject: "First");
        var second = new DiagnosticMessage("msg-2", correlationId: null, subject: "Second");
        history.Record(Published, first, "orders", sequenceNumber: 1);
        history.Record(Published, second, "orders", sequenceNumber: 2);

        MessageTraceResult trace = diagnostics.TraceMessage(
            new MessageTraceQuery(EntityPath: "orders", SequenceNumber: 1)
        );

        Assert.Equal(MessageTraceResolution.Resolved, trace.Resolution);
        Assert.Empty(trace.RelatedSends);
        Assert.Contains(trace.Notes, n => n.Kind == TraceNoteKind.MissingCorrelationId);
        Assert.Contains(trace.Notes, n => n.Kind == TraceNoteKind.MissingTraceContext);
        Assert.Contains(trace.Notes, n => n.Kind == TraceNoteKind.NoRelatedSends);
    }

    [Fact]
    public void TraceMessage_reports_evicted_history_missing_origin_and_disabled_capture_gaps()
    {
        var history = new DiagnosticHistory(capacity: 4);
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);

        var root = new DiagnosticMessage("parcel-evicted", "corr-gap", "ParcelAccepted");
        var copy = root.CreateCopy();
        history.Record(Published, root, "parcels");
        history.Record(Published, new DiagnosticMessage("noise-1"), "noise", sequenceNumber: 1);
        history.Record(Published, new DiagnosticMessage("noise-2"), "noise", sequenceNumber: 2);
        history.Record(
            Copied,
            copy,
            "parcels/Subscriptions/sorting",
            sequenceNumber: 1,
            ruleName: "$Default"
        );
        history.Record(
            Completed,
            copy,
            "parcels/Subscriptions/sorting",
            sequenceNumber: 1,
            deliveryAttempt: 1
        );

        MessageTraceResult evicted = diagnostics.TraceMessage(
            new MessageTraceQuery(EntityPath: "parcels/Subscriptions/sorting", SequenceNumber: 1)
        );

        Assert.Equal(MessageTraceResolution.Resolved, evicted.Resolution);
        Assert.Equal(1, evicted.MissingThrough);
        Assert.Contains(evicted.Gaps, g =>
            g.Kind == TraceGapKind.HistoryEvicted && g.MissingThrough == 1
        );
        Assert.Contains(evicted.Gaps, g =>
            g.Kind == TraceGapKind.OriginMissing && g.MissingThrough == 1
        );
        Assert.Contains(evicted.Notes, n => n.Kind == TraceNoteKind.HistoryIncomplete);

        diagnostics.SetCapture(false);
        MessageTraceResult disabled = diagnostics.TraceMessage(
            new MessageTraceQuery(MessageId: "parcel-evicted")
        );
        Assert.Equal(MessageTraceResolution.NotFound, disabled.Resolution);
        Assert.False(disabled.CaptureEnabled);
        Assert.Contains(disabled.Gaps, g => g.Kind == TraceGapKind.CaptureDisabled);
        Assert.Contains(disabled.Notes, n => n.Kind == TraceNoteKind.HistoryIncomplete);
    }

    [Fact]
    public void TraceMessage_validates_inputs_and_detects_stale_broker_instance()
    {
        var history = new DiagnosticHistory();
        using var diagnostics = new NativeDiagnostics(new NativeEntityRegistry(), history: history);

        Assert.Equal(
            ManagementError.InvalidRequest,
            Assert
                .Throws<ManagementException>(() =>
                    diagnostics.TraceMessage(new MessageTraceQuery())
                )
                .Error
        );
        Assert.Equal(
            ManagementError.InvalidRequest,
            Assert
                .Throws<ManagementException>(() =>
                    diagnostics.TraceMessage(new MessageTraceQuery(SequenceNumber: 1))
                )
                .Error
        );
        Assert.Equal(
            ManagementError.InvalidRequest,
            Assert
                .Throws<ManagementException>(() =>
                    diagnostics.TraceMessage(
                        new MessageTraceQuery(EntityPath: "orders", SequenceNumber: 0)
                    )
                )
                .Error
        );
        Assert.Equal(
            ManagementError.InvalidRequest,
            Assert
                .Throws<ManagementException>(() =>
                    diagnostics.TraceMessage(new MessageTraceQuery(TraceId: "not-hex"))
                )
                .Error
        );
        Assert.Equal(
            ManagementError.StaleTarget,
            Assert
                .Throws<ManagementException>(() =>
                    diagnostics.TraceMessage(
                        new MessageTraceQuery(BrokerInstanceId: Guid.NewGuid(), MessageId: "m1")
                    )
                )
                .Error
        );
    }
}
