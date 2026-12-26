using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Management.Tests;

public sealed class DeadLetterDeliveryHistoryChannelTests
{
    [Fact]
    public async Task GetDeadLetterDeliveryHistory_round_trips_complete_redrive_and_unavailable_results_over_local_ipc()
    {
        var services = new LocalTestServices();
        var brokerId = Guid.NewGuid();
        var originalId = Guid.NewGuid();
        var redriveId = Guid.NewGuid();

        services.DeadLetterHistoryHandler = query =>
        {
            if (query.SequenceNumber == 99)
            {
                return new DeadLetterDeliveryHistory(
                    brokerId,
                    DeadLetterHistoryStatus.Unavailable,
                    CaptureEnabled: false,
                    LatestPosition: 40,
                    MissingThrough: 40,
                    Sample: new DeadLetterSampleSummary(
                        "label-prints",
                        "label-prints/$deadletterqueue",
                        99,
                        null,
                        ManagementExamples.Now,
                        null,
                        ExistsInDeadLetterQueue: true,
                        DeadLetterDeliveryCount: 0,
                        ObservedDeliveryAttempts: 0,
                        DeadLetterReason: "MaxDeliveryCountExceeded",
                        DeadLetterReasonOmitted: false,
                        MessageId: "job-99",
                        CorrelationId: null,
                        Subject: null,
                        InstanceId: null,
                        ParentInstanceId: null,
                        RootInstanceId: null,
                        Origin: DeadLetterDeliveryOrigin.Unknown),
                    Attempts: [],
                    Timeline: [],
                    RelatedDeliveries: [],
                    Gaps:
                    [
                        new DeadLetterHistoryGap(DeadLetterHistoryGapKind.CaptureDisabled, "Capture disabled."),
                        new DeadLetterHistoryGap(DeadLetterHistoryGapKind.HistoryUnavailable, "No retained events.")
                    ],
                    Notes:
                    [
                        new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.CauseNotInferredFromCount,
                            "Do not infer cause from delivery count alone.")
                    ]);
            }

            var e1 = new DeadLetterTimelineEvent(10, ManagementExamples.Now, "Delivered", "label-prints", null, 2, 1, null, false);
            var e2 = new DeadLetterTimelineEvent(11, ManagementExamples.Now.AddSeconds(2), "Abandoned", "label-prints", null, 2, 1, null, false);
            var e3 = new DeadLetterTimelineEvent(12, ManagementExamples.Now.AddSeconds(3), "Delivered", "label-prints", null, 2, 2, null, false);
            var e4 = new DeadLetterTimelineEvent(13, ManagementExamples.Now.AddSeconds(33), "LockExpired", "label-prints", null, 2, 2, null, false);
            var e5 = new DeadLetterTimelineEvent(14, ManagementExamples.Now.AddSeconds(33), "DeadLettered", "label-prints/$deadletterqueue", null, query.SequenceNumber, 2, null, true);

            return new DeadLetterDeliveryHistory(
                brokerId,
                DeadLetterHistoryStatus.Complete,
                CaptureEnabled: true,
                LatestPosition: 40,
                MissingThrough: 0,
                Sample: new DeadLetterSampleSummary(
                    "label-prints",
                    "label-prints/$deadletterqueue",
                    query.SequenceNumber,
                    OriginalSequenceNumber: 2,
                    EnqueuedAtUtc: ManagementExamples.Now,
                    DeadLetteredAtUtc: ManagementExamples.Now.AddSeconds(33),
                    ExistsInDeadLetterQueue: true,
                    DeadLetterDeliveryCount: 0,
                    ObservedDeliveryAttempts: 2,
                    DeadLetterReason: "MaxDeliveryCountExceeded",
                    DeadLetterReasonOmitted: false,
                    MessageId: "job-2",
                    CorrelationId: "corr-2",
                    Subject: "LabelPrintJob",
                    InstanceId: redriveId,
                    ParentInstanceId: originalId,
                    RootInstanceId: originalId,
                    Origin: DeadLetterDeliveryOrigin.Redrive),
                Attempts:
                [
                    new DeadLetterDeliveryAttempt(1, e1.TimestampUtc, e2.TimestampUtc, "Abandoned", false, 0, false, [e1, e2]),
                    new DeadLetterDeliveryAttempt(2, e3.TimestampUtc, e4.TimestampUtc, "LockExpired", false, 0, true, [e3, e4, e5])
                ],
                Timeline: [e1, e2, e3, e4, e5],
                RelatedDeliveries:
                [
                    new DeadLetterRelatedDelivery(
                        DeadLetterRelatedKind.OriginalDelivery,
                        originalId,
                        "label-prints",
                        MainSequenceNumber: 1,
                        DeadLetterSequenceNumber: 1,
                        FirstObservedUtc: ManagementExamples.Now.AddMinutes(-2),
                        LastObservedUtc: ManagementExamples.Now.AddMinutes(-1),
                        DeadLetteredAtUtc: ManagementExamples.Now.AddMinutes(-1),
                        RedrivenAtUtc: ManagementExamples.Now.AddSeconds(-5),
                        Attempts: [],
                        Outcomes: ["Published", "Delivered", "Abandoned", "DeadLettered", "Redriven"])
                ],
                Gaps: [],
                Notes:
                [
                    new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.RedriveDistinguished,
                        "Original and redriven attempts are kept separate.")
                ]);
        };

        var instance = "sbl-dlh-" + Guid.NewGuid().ToString("N")[..10];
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

        DeadLetterDeliveryHistory complete = client.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", 2));
        Assert.Equal(DeadLetterHistoryStatus.Complete, complete.Status);
        Assert.Equal(DeadLetterDeliveryOrigin.Redrive, complete.Sample.Origin);
        Assert.Equal(["Abandoned", "LockExpired"], complete.Attempts.Select(a => a.Outcome));
        Assert.True(complete.Attempts[1].LedToDeadLetter);
        Assert.Equal(DeadLetterRelatedKind.OriginalDelivery, Assert.Single(complete.RelatedDeliveries).Relationship);

        DeadLetterDeliveryHistory unavailable = client.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", 99));
        Assert.Equal(DeadLetterHistoryStatus.Unavailable, unavailable.Status);
        Assert.False(unavailable.CaptureEnabled);
        Assert.Empty(unavailable.Attempts);
        Assert.Contains(unavailable.Gaps, g => g.Kind == DeadLetterHistoryGapKind.CaptureDisabled);
        Assert.Contains(unavailable.Notes, n => n.Kind == DeadLetterHistoryNoteKind.CauseNotInferredFromCount);

        Assert.Equal(ManagementError.InvalidRequest,
            Assert.Throws<ManagementException>(() =>
                client.GetDeadLetterDeliveryHistory(new DeadLetterDeliveryQuery("", 1))).Error);
        Assert.Equal(ManagementError.InvalidRequest,
            Assert.Throws<ManagementException>(() =>
                client.GetDeadLetterDeliveryHistory(new DeadLetterDeliveryQuery("label-prints", 0))).Error);
    }

    [Fact]
    public async Task GetDeadLetterDeliveryHistory_fails_when_activity_capability_is_not_advertised()
    {
        var instance = "sbl-nod-" + Guid.NewGuid().ToString("N")[..10];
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
            client.GetDeadLetterDeliveryHistory(new DeadLetterDeliveryQuery("orders", 1)));
    }
}
