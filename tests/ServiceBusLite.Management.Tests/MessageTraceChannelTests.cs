using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Management.Tests;

public sealed class MessageTraceChannelTests
{
    [Fact]
    public async Task TraceMessage_round_trips_resolved_ambiguous_and_gap_results_over_local_ipc()
    {
        var services = new LocalTestServices();
        var brokerId = Guid.NewGuid();
        var pubA = Guid.NewGuid();
        var pubB = Guid.NewGuid();

        services.TraceHandler = query =>
        {
            if (query.MessageId == "dup-id")
            {
                return new MessageTraceResult(
                    brokerId,
                    MessageTraceResolution.Ambiguous,
                    CaptureEnabled: true,
                    LatestPosition: 50,
                    MissingThrough: 10,
                    Target: null,
                    BrokerObservedEvents: [],
                    RelatedSends: [],
                    AmbiguousMatches:
                    [
                        new MessageTraceSummary(pubA, "parcels", null, ManagementExamples.Now, ManagementExamples.Now,
                            "dup-id", null, "ParcelAccepted", null, null, 2, ["parcels", "parcels/Subscriptions/sorting"], ["Published", "Copied"]),
                        new MessageTraceSummary(pubB, "parcels", null, ManagementExamples.Now.AddSeconds(1), ManagementExamples.Now.AddSeconds(1),
                            "dup-id", null, "ParcelAccepted", null, null, 1, ["parcels"], ["Published"])
                    ],
                    Gaps: [new TraceGap(TraceGapKind.HistoryEvicted, "Events 1-10 evicted.", 10)],
                    Notes: [new TraceNote(TraceNoteKind.AmbiguousMatch, "Matched 2 distinct publications.")]);
            }

            var targetSummary = new MessageTraceSummary(
                pubA, "parcels", null, ManagementExamples.Now, ManagementExamples.Now,
                "parcel-1", "corr-1", "ParcelAccepted", "11111111111111111111111111111111", "traceparent",
                2, ["parcels", "sorting-work"], ["Published", "Forwarded"]);
            var relatedSummary = new MessageTraceSummary(
                pubB, "routes", null, ManagementExamples.Now.AddSeconds(1), ManagementExamples.Now.AddSeconds(1),
                "route-1", "corr-1", "RouteAssigned", null, null,
                1, ["routes"], ["Published"]);
            return new MessageTraceResult(
                brokerId,
                MessageTraceResolution.Resolved,
                CaptureEnabled: true,
                LatestPosition: 50,
                MissingThrough: 0,
                Target: targetSummary,
                BrokerObservedEvents:
                [
                    new MessageTraceEvent(1, ManagementExamples.Now, "Published", "parcels", null, null, null, null,
                        pubA, null, pubA, "parcel-1", "corr-1", "ParcelAccepted", "11111111111111111111111111111111", "traceparent"),
                    new MessageTraceEvent(2, ManagementExamples.Now, "Forwarded", "sorting-work", "parcels/Subscriptions/sorting",
                        7, null, null, Guid.NewGuid(), pubA, pubA, "parcel-1", "corr-1", "ParcelAccepted",
                        "11111111111111111111111111111111", "traceparent")
                ],
                RelatedSends:
                [
                    new RelatedMessageTrace(
                        relatedSummary,
                        [new TraceLinkEvidence(TraceEvidenceKind.CorrelationId, "corr-1", null,
                            "Shared CorrelationId 'corr-1'. Shared IDs alone do not prove causality.")],
                        [new MessageTraceEvent(3, ManagementExamples.Now.AddSeconds(1), "Published", "routes", null,
                            null, null, null, pubB, null, pubB, "route-1", "corr-1", "RouteAssigned")])
                ],
                AmbiguousMatches: [],
                Gaps: [],
                Notes: [new TraceNote(TraceNoteKind.SharedIdDoesNotProveCausality,
                    "Shared IDs alone do not prove causality.")]);
        };

        var instance = "sbl-trc-" + Guid.NewGuid().ToString("N")[..10];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services,
            ActivityReader = services
        });
        await using var client = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance,
            Capability = server.Capability
        });

        MessageTraceResult resolved = client.TraceMessage(new MessageTraceQuery(
            EntityPath: "sorting-work",
            SequenceNumber: 7));
        Assert.Equal(MessageTraceResolution.Resolved, resolved.Resolution);
        Assert.Equal(pubA, resolved.Target!.PublicationId);
        Assert.Equal("parcels/Subscriptions/sorting", resolved.BrokerObservedEvents[1].SourceEntityPath);
        RelatedMessageTrace related = Assert.Single(resolved.RelatedSends);
        Assert.Equal("RouteAssigned", related.Summary.Subject);
        Assert.Equal(TraceEvidenceKind.CorrelationId, Assert.Single(related.Evidence).Kind);

        MessageTraceResult ambiguous = client.TraceMessage(new MessageTraceQuery(MessageId: "dup-id"));
        Assert.Equal(MessageTraceResolution.Ambiguous, ambiguous.Resolution);
        Assert.Equal(2, ambiguous.AmbiguousMatches.Count);
        Assert.Equal(10, ambiguous.MissingThrough);
        Assert.Single(ambiguous.Gaps);

        Assert.Equal(ManagementError.InvalidRequest,
            Assert.Throws<ManagementException>(() => client.TraceMessage(new MessageTraceQuery())).Error);
        Assert.Equal(ManagementError.InvalidRequest,
            Assert.Throws<ManagementException>(() => client.TraceMessage(new MessageTraceQuery(SequenceNumber: 7))).Error);
    }

    [Fact]
    public async Task TraceMessage_fails_when_activity_capability_is_not_advertised()
    {
        var instance = "sbl-noa-" + Guid.NewGuid().ToString("N")[..10];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = new ManagementExamples()
        });
        await using var client = await LocalManagementClient.ConnectAsync(new LocalManagementClientOptions
        {
            Instance = instance,
            Capability = server.Capability
        });

        Assert.Throws<NotSupportedException>(() =>
            client.TraceMessage(new MessageTraceQuery(MessageId: "order-97")));
    }
}
