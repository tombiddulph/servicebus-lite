using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBusLite.Explorer;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Management.Tests;
using Xunit;

namespace ServiceBusLite.Explorer.Host.Tests;

public sealed class DeadLetterDeliveryHistoryApiAndViewTests
{
    private const string Api = "/$explorer/api/v1/";

    [Fact]
    public async Task Dead_letter_history_api_returns_attempts_flags_missing_history_and_enforces_capability_and_validation()
    {
        var services = new LocalTestServices();
        var originalId = Guid.NewGuid();
        var redriveId = Guid.NewGuid();

        services.DeadLetterHistoryHandler = query =>
        {
            if (query.SequenceNumber == 50)
            {
                return new DeadLetterDeliveryHistory(
                    Guid.NewGuid(),
                    DeadLetterHistoryStatus.Unavailable,
                    CaptureEnabled: false,
                    LatestPosition: 25,
                    MissingThrough: 25,
                    Sample: new DeadLetterSampleSummary(
                        "label-prints",
                        "label-prints/$deadletterqueue",
                        50,
                        null,
                        ManagementExamples.Now,
                        null,
                        ExistsInDeadLetterQueue: true,
                        DeadLetterDeliveryCount: 0,
                        ObservedDeliveryAttempts: 0,
                        DeadLetterReason: "MaxDeliveryCountExceeded",
                        DeadLetterReasonOmitted: false,
                        MessageId: "job-50",
                        CorrelationId: null,
                        Subject: "LabelPrintJob",
                        InstanceId: null,
                        ParentInstanceId: null,
                        RootInstanceId: null,
                        Origin: DeadLetterDeliveryOrigin.Unknown),
                    Attempts: [],
                    Timeline: [],
                    RelatedDeliveries: [],
                    Gaps:
                    [
                        new DeadLetterHistoryGap(DeadLetterHistoryGapKind.CaptureDisabled,
                            "Activity capture is disabled."),
                        new DeadLetterHistoryGap(DeadLetterHistoryGapKind.HistoryUnavailable,
                            "No retained delivery attempts were found.")
                    ],
                    Notes:
                    [
                        new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.CauseNotInferredFromCount,
                            "Causes are not inferred from delivery count alone.")
                    ]);
            }

            var d1 = new DeadLetterTimelineEvent(1, ManagementExamples.Now, "Delivered", "label-prints", null, 1, 1, null, false);
            var a1 = new DeadLetterTimelineEvent(2, ManagementExamples.Now.AddSeconds(1), "Abandoned", "label-prints", null, 1, 1, null, false);
            var d2 = new DeadLetterTimelineEvent(3, ManagementExamples.Now.AddSeconds(2), "Delivered", "label-prints", null, 1, 2, null, false);
            var l2 = new DeadLetterTimelineEvent(4, ManagementExamples.Now.AddSeconds(32), "LockExpired", "label-prints", null, 1, 2, null, false);
            var dl = new DeadLetterTimelineEvent(5, ManagementExamples.Now.AddSeconds(32), "DeadLettered", "label-prints/$deadletterqueue", null, query.SequenceNumber, 2, null, true);

            return new DeadLetterDeliveryHistory(
                Guid.NewGuid(),
                DeadLetterHistoryStatus.Complete,
                CaptureEnabled: true,
                LatestPosition: 25,
                MissingThrough: 0,
                Sample: new DeadLetterSampleSummary(
                    "label-prints",
                    "label-prints/$deadletterqueue",
                    query.SequenceNumber,
                    1,
                    ManagementExamples.Now,
                    ManagementExamples.Now.AddSeconds(32),
                    ExistsInDeadLetterQueue: true,
                    DeadLetterDeliveryCount: 0,
                    ObservedDeliveryAttempts: 2,
                    DeadLetterReason: "MaxDeliveryCountExceeded",
                    DeadLetterReasonOmitted: false,
                    MessageId: "label-job-1",
                    CorrelationId: "corr-1",
                    Subject: "LabelPrintJob",
                    InstanceId: redriveId,
                    ParentInstanceId: originalId,
                    RootInstanceId: originalId,
                    Origin: DeadLetterDeliveryOrigin.Redrive),
                Attempts:
                [
                    new DeadLetterDeliveryAttempt(1, d1.TimestampUtc, a1.TimestampUtc, "Abandoned", false, 0, false, [d1, a1]),
                    new DeadLetterDeliveryAttempt(2, d2.TimestampUtc, l2.TimestampUtc, "LockExpired", false, 0, true, [d2, l2, dl])
                ],
                Timeline: [d1, a1, d2, l2, dl],
                RelatedDeliveries:
                [
                    new DeadLetterRelatedDelivery(
                        DeadLetterRelatedKind.OriginalDelivery,
                        originalId,
                        "label-prints",
                        1,
                        1,
                        ManagementExamples.Now.AddMinutes(-3),
                        ManagementExamples.Now.AddMinutes(-2),
                        ManagementExamples.Now.AddMinutes(-2),
                        ManagementExamples.Now.AddSeconds(-5),
                        [],
                        ["Published", "Delivered", "Abandoned", "DeadLettered", "Redriven"])
                ],
                Gaps: [],
                Notes:
                [
                    new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.RedriveDistinguished,
                        "Original and redriven attempts are kept separate.")
                ]);
        };

        var instance = "sbl-dlx-" + Guid.NewGuid().ToString("N")[..10];
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services,
            ActivityReader = services
        });
        await using var host = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions
            {
                Instance = instance,
                Capability = server.Capability
            }
        });
        using var http = new HttpClient { BaseAddress = host.Endpoint };

        var resolved = await http.GetFromJsonAsync<JsonElement>(
            Api + "dead-letter-history?entity=label-prints&sequenceNumber=2");
        Assert.Equal("Complete", resolved.GetProperty("status").GetString());
        Assert.Equal("Redrive", resolved.GetProperty("sample").GetProperty("origin").GetString());
        Assert.Equal(2, resolved.GetProperty("attempts").GetArrayLength());
        Assert.Equal("Abandoned", resolved.GetProperty("attempts")[0].GetProperty("outcome").GetString());
        Assert.Equal("LockExpired", resolved.GetProperty("attempts")[1].GetProperty("outcome").GetString());
        Assert.True(resolved.GetProperty("attempts")[1].GetProperty("ledToDeadLetter").GetBoolean());
        Assert.Equal("OriginalDelivery",
            resolved.GetProperty("relatedDeliveries")[0].GetProperty("relationship").GetString());
        string raw = resolved.GetRawText();
        Assert.DoesNotContain("lockToken", raw, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("body", raw, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("applicationProperties", raw, StringComparison.OrdinalIgnoreCase);

        var unavailable = await http.GetFromJsonAsync<JsonElement>(
            Api + "dead-letter-history?entity=label-prints&sequenceNumber=50");
        Assert.Equal("Unavailable", unavailable.GetProperty("status").GetString());
        Assert.Empty(unavailable.GetProperty("attempts").EnumerateArray());
        Assert.Contains(unavailable.GetProperty("gaps").EnumerateArray(),
            g => g.GetProperty("kind").GetString() == "CaptureDisabled");

        using var missingParams = await http.GetAsync(Api + "dead-letter-history");
        Assert.Equal(HttpStatusCode.BadRequest, missingParams.StatusCode);
        using var zeroSequence = await http.GetAsync(Api + "dead-letter-history?entity=label-prints&sequenceNumber=0");
        Assert.Equal(HttpStatusCode.BadRequest, zeroSequence.StatusCode);

        // Without Activity capability, /dead-letter-history is not mapped.
        var noActivityInstance = "sbl-nda-" + Guid.NewGuid().ToString("N")[..10];
        await using var readerOnlyServer = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = noActivityInstance,
            Reader = new ManagementExamples()
        });
        await using var readerOnlyHost = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions
            {
                Instance = noActivityInstance,
                Capability = readerOnlyServer.Capability
            }
        });
        using var readerOnlyHttp = new HttpClient { BaseAddress = readerOnlyHost.Endpoint };
        using var notFound = await readerOnlyHttp.GetAsync(
            Api + "dead-letter-history?entity=orders&sequenceNumber=1");
        Assert.Equal(HttpStatusCode.NotFound, notFound.StatusCode);
    }

    [Fact]
    public async Task DeadLetterAttemptsView_renders_attempts_redrive_separation_and_missing_history_banners()
    {
        await using var provider = new ServiceCollection().AddLogging().BuildServiceProvider();
        await using var renderer = new HtmlRenderer(provider, provider.GetRequiredService<ILoggerFactory>());

        var originalId = Guid.NewGuid();
        var redriveId = Guid.NewGuid();
        var d1 = new DeadLetterTimelineEvent(1, ManagementExamples.Now, "Delivered", "label-prints", null, 2, 1, null, false);
        var a1 = new DeadLetterTimelineEvent(2, ManagementExamples.Now.AddSeconds(1), "Abandoned", "label-prints", null, 2, 1, null, false);
        var d2 = new DeadLetterTimelineEvent(3, ManagementExamples.Now.AddSeconds(2), "Delivered", "label-prints", null, 2, 2, null, false);
        var l2 = new DeadLetterTimelineEvent(4, ManagementExamples.Now.AddSeconds(32), "LockExpired", "label-prints", null, 2, 2, null, false);
        var dl = new DeadLetterTimelineEvent(5, ManagementExamples.Now.AddSeconds(32), "DeadLettered", "label-prints/$deadletterqueue", null, 2, 2, null, true);

        var complete = new DeadLetterDeliveryHistory(
            Guid.NewGuid(),
            DeadLetterHistoryStatus.Complete,
            CaptureEnabled: true,
            LatestPosition: 50,
            MissingThrough: 0,
            Sample: new DeadLetterSampleSummary(
                "label-prints", "label-prints/$deadletterqueue", 2, 2,
                ManagementExamples.Now, ManagementExamples.Now.AddSeconds(32),
                ExistsInDeadLetterQueue: true, 0, 2, "MaxDeliveryCountExceeded", false,
                "label-job-1", null, "LabelPrintJob", redriveId, originalId, originalId,
                DeadLetterDeliveryOrigin.Redrive),
            Attempts:
            [
                new DeadLetterDeliveryAttempt(1, d1.TimestampUtc, a1.TimestampUtc, "Abandoned", false, 0, false, [d1, a1]),
                new DeadLetterDeliveryAttempt(2, d2.TimestampUtc, l2.TimestampUtc, "LockExpired", false, 0, true, [d2, l2, dl])
            ],
            Timeline: [d1, a1, d2, l2, dl],
            RelatedDeliveries:
            [
                new DeadLetterRelatedDelivery(
                    DeadLetterRelatedKind.OriginalDelivery,
                    originalId,
                    "label-prints",
                    1,
                    1,
                    ManagementExamples.Now.AddMinutes(-2),
                    ManagementExamples.Now.AddMinutes(-1),
                    ManagementExamples.Now.AddMinutes(-1),
                    ManagementExamples.Now.AddSeconds(-10),
                    [
                        new DeadLetterDeliveryAttempt(1, ManagementExamples.Now.AddMinutes(-2),
                            ManagementExamples.Now.AddMinutes(-2).AddSeconds(1), "Abandoned", false, 0, false, [])
                    ],
                    ["Published", "Delivered", "Abandoned", "DeadLettered", "Redriven"])
            ],
            Gaps: [],
            Notes:
            [
                new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.RedriveDistinguished,
                    "Original delivery attempts and redriven delivery attempts are tracked separately.")
            ]);

        var unavailable = new DeadLetterDeliveryHistory(
            Guid.NewGuid(),
            DeadLetterHistoryStatus.Unavailable,
            CaptureEnabled: false,
            LatestPosition: 50,
            MissingThrough: 50,
            Sample: new DeadLetterSampleSummary(
                "label-prints", "label-prints/$deadletterqueue", 9, null,
                ManagementExamples.Now, null, ExistsInDeadLetterQueue: true, 0, 0,
                "MaxDeliveryCountExceeded", false, "label-job-9", null, null, null, null, null,
                DeadLetterDeliveryOrigin.Unknown),
            Attempts: [],
            Timeline: [],
            RelatedDeliveries: [],
            Gaps:
            [
                new DeadLetterHistoryGap(DeadLetterHistoryGapKind.CaptureDisabled,
                    "Activity capture is disabled; delivery attempts and settlements are not being recorded."),
                new DeadLetterHistoryGap(DeadLetterHistoryGapKind.HistoryUnavailable,
                    "No retained delivery attempts or settlements were found for this dead-lettered message.")
            ],
            Notes:
            [
                new DeadLetterHistoryNote(DeadLetterHistoryNoteKind.CauseNotInferredFromCount,
                    "Retained delivery history is unavailable; abandonment or lock-expiry causes are not inferred from delivery count or dead-letter reason.")
            ]);

        await renderer.Dispatcher.InvokeAsync(async () =>
        {
            var completeHtml = (await renderer.RenderComponentAsync<DeadLetterAttemptsView>(ParameterView.FromDictionary(
                new Dictionary<string, object?> { [nameof(DeadLetterAttemptsView.History)] = complete }))).ToHtmlString();
            Assert.Contains("Redrive (replayed from an earlier dead letter)", completeHtml, StringComparison.Ordinal);
            Assert.Contains("Abandoned", completeHtml, StringComparison.Ordinal);
            Assert.Contains("LockExpired", completeHtml, StringComparison.Ordinal);
            Assert.Contains("Distinguished original and redrive deliveries (1)", completeHtml, StringComparison.Ordinal);
            Assert.Contains("Original delivery (prior to redrive)", completeHtml, StringComparison.Ordinal);
            Assert.Contains("lock tokens and message bodies are omitted", completeHtml, StringComparison.OrdinalIgnoreCase);

            var unavailableHtml = (await renderer.RenderComponentAsync<DeadLetterAttemptsView>(ParameterView.FromDictionary(
                new Dictionary<string, object?> { [nameof(DeadLetterAttemptsView.History)] = unavailable }))).ToHtmlString();
            Assert.Contains("CaptureDisabled", unavailableHtml, StringComparison.Ordinal);
            Assert.Contains("HistoryUnavailable", unavailableHtml, StringComparison.Ordinal);
            Assert.Contains("not inferred from delivery count", unavailableHtml, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("No retained delivery attempts were found", unavailableHtml, StringComparison.Ordinal);
        });
    }
}
