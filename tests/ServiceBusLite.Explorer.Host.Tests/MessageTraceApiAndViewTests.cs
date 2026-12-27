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

public sealed class MessageTraceApiAndViewTests
{
    private const string Api = "/$explorer/api/v1/";

    [Fact]
    public async Task Trace_api_resolves_observed_instance_reports_ambiguity_and_enforces_capability_and_validation()
    {
        var services = new LocalTestServices();
        var pubA = Guid.NewGuid();
        var pubB = Guid.NewGuid();
        services.TraceHandler = query =>
        {
            if (query.MessageId == "reused")
            {
                return new MessageTraceResult(
                    Guid.NewGuid(),
                    MessageTraceResolution.Ambiguous,
                    true,
                    20,
                    5,
                    null,
                    [],
                    [],
                    [
                        new MessageTraceSummary(pubA, "parcels", null, ManagementExamples.Now, ManagementExamples.Now,
                            "reused", null, "ParcelAccepted", null, null, 2, ["parcels"], ["Published"]),
                        new MessageTraceSummary(pubB, "parcels", null, ManagementExamples.Now.AddSeconds(1), ManagementExamples.Now.AddSeconds(1),
                            "reused", null, "ParcelAccepted", null, null, 1, ["parcels"], ["Published"])
                    ],
                    [new TraceGap(TraceGapKind.HistoryEvicted, "Events 1-5 evicted.", 5)],
                    [new TraceNote(TraceNoteKind.AmbiguousMatch, "Matched 2 distinct broker publications.")]);
            }

            return new MessageTraceResult(
                Guid.NewGuid(),
                MessageTraceResolution.Resolved,
                true,
                20,
                0,
                new MessageTraceSummary(pubA, "parcels", null, ManagementExamples.Now, ManagementExamples.Now,
                    "parcel-1", "corr-1", "ParcelAccepted", null, null, 2,
                    ["parcels", "sorting-work"], ["Published", "Forwarded"]),
                [
                    new MessageTraceEvent(1, ManagementExamples.Now, "Published", "parcels", null, null, null, null,
                        pubA, null, pubA, "parcel-1", "corr-1", "ParcelAccepted"),
                    new MessageTraceEvent(2, ManagementExamples.Now, "Forwarded", "sorting-work",
                        "parcels/Subscriptions/sorting", 1, null, null, Guid.NewGuid(), pubA, pubA,
                        "parcel-1", "corr-1", "ParcelAccepted")
                ],
                [
                    new RelatedMessageTrace(
                        new MessageTraceSummary(pubB, "routes", null, ManagementExamples.Now.AddSeconds(1),
                            ManagementExamples.Now.AddSeconds(1), "route-1", "corr-1", "RouteAssigned", null, null,
                            1, ["routes"], ["Published"]),
                        [new TraceLinkEvidence(TraceEvidenceKind.CorrelationId, "corr-1", null,
                            "Shared CorrelationId 'corr-1'. Shared IDs alone do not prove causality.")],
                        [new MessageTraceEvent(3, ManagementExamples.Now.AddSeconds(1), "Published", "routes", null,
                            null, null, null, pubB, null, pubB, "route-1", "corr-1", "RouteAssigned")])
                ],
                [],
                [],
                [new TraceNote(TraceNoteKind.SharedIdDoesNotProveCausality,
                    "Shared IDs alone do not prove causality.")]);
        };

        var instance = "sbl-exp-" + Guid.NewGuid().ToString("N")[..10];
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
            Api + "trace?entity=sorting-work&sequenceNumber=1");
        Assert.Equal("Resolved", resolved.GetProperty("resolution").GetString());
        Assert.Equal("ParcelAccepted", resolved.GetProperty("target").GetProperty("subject").GetString());
        Assert.Equal("parcels/Subscriptions/sorting",
            resolved.GetProperty("brokerObservedEvents")[1].GetProperty("sourceEntityPath").GetString());
        Assert.Equal("RouteAssigned",
            resolved.GetProperty("relatedSends")[0].GetProperty("summary").GetProperty("subject").GetString());
        Assert.Equal("CorrelationId",
            resolved.GetProperty("relatedSends")[0].GetProperty("evidence")[0].GetProperty("kind").GetString());
        string raw = resolved.GetRawText();
        Assert.DoesNotContain("body", raw, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("applicationProperties", raw, StringComparison.OrdinalIgnoreCase);

        var ambiguous = await http.GetFromJsonAsync<JsonElement>(Api + "trace?messageId=reused");
        Assert.Equal("Ambiguous", ambiguous.GetProperty("resolution").GetString());
        Assert.Equal(2, ambiguous.GetProperty("ambiguousMatches").GetArrayLength());
        Assert.Equal("5", ambiguous.GetProperty("missingThrough").GetString());

        using var invalid = await http.GetAsync(Api + "trace");
        Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);

        // Without Activity capability, /trace is not mapped.
        var noActivityInstance = "sbl-noa-" + Guid.NewGuid().ToString("N")[..10];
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
        using var notFound = await readerOnlyHttp.GetAsync(Api + "trace?messageId=order-97");
        Assert.Equal(HttpStatusCode.NotFound, notFound.StatusCode);
    }

    [Fact]
    public async Task MessageTraceView_renders_broker_observed_flow_related_evidence_ambiguity_and_gaps()
    {
        await using var provider = new ServiceCollection().AddLogging().BuildServiceProvider();
        await using var renderer = new HtmlRenderer(provider, provider.GetRequiredService<ILoggerFactory>());

        var pubA = Guid.NewGuid();
        var pubB = Guid.NewGuid();
        var resolved = new MessageTraceResult(
            Guid.NewGuid(),
            MessageTraceResolution.Resolved,
            true,
            100,
            12,
            new MessageTraceSummary(pubA, "parcels", null, ManagementExamples.Now, ManagementExamples.Now,
                "parcel-1", "corr-1", "ParcelAccepted", null, null, 2,
                ["parcels", "sorting-work"], ["Published", "Forwarded"]),
            [
                new MessageTraceEvent(13, ManagementExamples.Now, "Published", "parcels", null, null, null, null,
                    pubA, null, pubA, "parcel-1", "corr-1", "ParcelAccepted"),
                new MessageTraceEvent(14, ManagementExamples.Now, "Forwarded", "sorting-work",
                    "parcels/Subscriptions/sorting", 1, null, null, Guid.NewGuid(), pubA, pubA,
                    "parcel-1", "corr-1", "ParcelAccepted")
            ],
            [
                new RelatedMessageTrace(
                    new MessageTraceSummary(pubB, "routes", null, ManagementExamples.Now.AddSeconds(1),
                        ManagementExamples.Now.AddSeconds(1), "route-1", "corr-1", "RouteAssigned", null, null,
                        1, ["routes"], ["Published"]),
                    [new TraceLinkEvidence(TraceEvidenceKind.CorrelationId, "corr-1", null,
                        "Shared CorrelationId 'corr-1'. Shared IDs alone do not prove causality.")],
                    [new MessageTraceEvent(15, ManagementExamples.Now.AddSeconds(1), "Published", "routes", null,
                        null, null, null, pubB, null, pubB, "route-1", "corr-1", "RouteAssigned")])
            ],
            [],
            [new TraceGap(TraceGapKind.HistoryEvicted, "Activity history is incomplete: events 1–12 expired.", 12)],
            [new TraceNote(TraceNoteKind.SharedIdDoesNotProveCausality,
                "Related sends are separate broker publications; shared IDs alone do not prove causality.")]);

        var ambiguous = new MessageTraceResult(
            Guid.NewGuid(),
            MessageTraceResolution.Ambiguous,
            true,
            100,
            0,
            null,
            [],
            [],
            [
                new MessageTraceSummary(pubA, "orders", 1, ManagementExamples.Now, ManagementExamples.Now,
                    "dup-1", null, "First", null, null, 1, ["orders"], ["Published"]),
                new MessageTraceSummary(pubB, "orders", 2, ManagementExamples.Now.AddSeconds(1),
                    ManagementExamples.Now.AddSeconds(1), "dup-1", null, "Second", null, null, 1, ["orders"], ["Published"])
            ],
            [],
            [new TraceNote(TraceNoteKind.AmbiguousMatch, "Matched 2 distinct broker publications.")]);

        await renderer.Dispatcher.InvokeAsync(async () =>
        {
            var resolvedHtml = (await renderer.RenderComponentAsync<MessageTraceView>(ParameterView.FromDictionary(
                new Dictionary<string, object?> { [nameof(MessageTraceView.Trace)] = resolved }))).ToHtmlString();
            Assert.Contains("Last retained lifecycle observation: Forwarded", resolvedHtml, StringComparison.Ordinal);
            Assert.Contains("Evidence: Forwarded", resolvedHtml, StringComparison.Ordinal);
            Assert.Contains("Broker-observed copies, forwarding and settlements", resolvedHtml, StringComparison.Ordinal);
            Assert.Contains("parcels/Subscriptions/sorting → sorting-work", resolvedHtml, StringComparison.Ordinal);
            Assert.Contains("Related separate sends (1)", resolvedHtml, StringComparison.Ordinal);
            Assert.Contains("RouteAssigned", resolvedHtml, StringComparison.Ordinal);
            Assert.Contains("Evidence (related, not broker-observed causality)", resolvedHtml, StringComparison.Ordinal);
            Assert.Contains("do not prove causality", resolvedHtml, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("HistoryEvicted", resolvedHtml, StringComparison.Ordinal);

            var ambiguousHtml = (await renderer.RenderComponentAsync<MessageTraceView>(ParameterView.FromDictionary(
                new Dictionary<string, object?> { [nameof(MessageTraceView.Trace)] = ambiguous }))).ToHtmlString();
            Assert.Contains("Last retained lifecycle observation: Ambiguous", ambiguousHtml, StringComparison.Ordinal);
            Assert.Contains("Ambiguous match (2 publications)", ambiguousHtml, StringComparison.Ordinal);
            Assert.Contains("First", ambiguousHtml, StringComparison.Ordinal);
            Assert.Contains("Second", ambiguousHtml, StringComparison.Ordinal);
        });
    }
}
