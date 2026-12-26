using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class MessageTraceConformanceTests
{
    private const string TraceParentA = "00-44444444444444444444444444444444-1111111111111111-01";
    private const string TraceParentB = "00-44444444444444444444444444444444-2222222222222222-01";
    private const string TraceIdHex = "44444444444444444444444444444444";

    private const string ParcelConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "trace-conformance",
              "Queues": [
                {
                  "Name": "sorting-work",
                  "Properties": { "ForwardDeadLetteredMessagesTo": "sorting-dlq" }
                },
                { "Name": "sorting-dlq" },
                { "Name": "plain" }
              ],
              "Topics": [
                {
                  "Name": "parcels",
                  "Subscriptions": [
                    {
                      "Name": "sorting",
                      "Properties": { "ForwardTo": "sorting-work" }
                    },
                    {
                      "Name": "tracking"
                    }
                  ]
                },
                {
                  "Name": "routes",
                  "Subscriptions": [
                    { "Name": "dispatch" }
                  ]
                }
              ]
            }]
          }
        }
        """;

    [Fact]
    public async Task Running_broker_traces_parcel_fanout_forwarding_dead_letter_forwarding_and_correlated_or_traced_sends()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(ParcelConfigJson), _ => { });
        int port = FreePort();
        using var host = new AmqpHost(port, store);
        host.Start();

        var activity = Assert.IsAssignableFrom<IActivityReader>(host.CreateManagementReader());
        await using var client = CreateClient(port);
        await using var parcelsSender = client.CreateSender("parcels");
        await using var routesSender = client.CreateSender("routes");
        await using var sortingReceiver = client.CreateReceiver("sorting-work");
        await using var sortingDlqReceiver = client.CreateReceiver("sorting-dlq");
        await using var trackingReceiver = client.CreateReceiver("parcels", "tracking");

        // 1. ParcelAccepted fans out to sorting (forwarded to sorting-work) and tracking.
        // Sorting dead-letters -> forwarded to sorting-dlq; sorting also publishes RouteAssigned with same CorrelationId.
        await parcelsSender.SendMessageAsync(new ServiceBusMessage("secret-parcel-payload")
        {
            MessageId = "parcel-accepted-1",
            CorrelationId = "parcel-corr-1",
            Subject = "ParcelAccepted",
            ApplicationProperties = { ["secretProp"] = "secret-prop-value" }
        });

        ServiceBusReceivedMessage? sortingDelivery = await sortingReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(sortingDelivery);
        await routesSender.SendMessageAsync(new ServiceBusMessage("secret-route-payload")
        {
            MessageId = "route-assigned-1",
            CorrelationId = "parcel-corr-1",
            Subject = "RouteAssigned",
            ApplicationProperties = { ["secretProp"] = "secret-route-value" }
        });
        await sortingReceiver.DeadLetterMessageAsync(sortingDelivery, "SortingFailure", "secret-dlq-description");

        ServiceBusReceivedMessage? dlqForwarded = await sortingDlqReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(dlqForwarded);
        await sortingDlqReceiver.CompleteMessageAsync(dlqForwarded);

        ServiceBusReceivedMessage? trackingDelivery = await trackingReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(trackingDelivery);
        await trackingReceiver.CompleteMessageAsync(trackingDelivery);

        // Resolving from the dead-letter-forwarded copy recovers the entire broker-observed lineage!
        MessageTraceResult trace = activity.TraceMessage(new MessageTraceQuery(
            EntityPath: "sorting-dlq",
            SequenceNumber: dlqForwarded.SequenceNumber));

        Assert.Equal(MessageTraceResolution.Resolved, trace.Resolution);
        Assert.NotNull(trace.Target);
        Assert.Equal("ParcelAccepted", trace.Target.Subject);
        Assert.Contains(trace.BrokerObservedEvents, e => e.Result == "Published" && e.EntityPath == "parcels");
        Assert.Contains(trace.BrokerObservedEvents, e => e.Result == "Copied" && e.EntityPath == "parcels/Subscriptions/sorting");
        Assert.Contains(trace.BrokerObservedEvents, e =>
            e.Result == "Forwarded" &&
            e.SourceEntityPath == "parcels/Subscriptions/sorting" &&
            e.EntityPath == "sorting-work");
        Assert.Contains(trace.BrokerObservedEvents, e => e.Result == "Copied" && e.EntityPath == "parcels/Subscriptions/tracking");
        Assert.Contains(trace.BrokerObservedEvents, e =>
            e.Result == "DeadLetterForwarded" &&
            e.SourceEntityPath == "sorting-work" &&
            e.EntityPath == "sorting-dlq");
        Assert.Contains(trace.BrokerObservedEvents, e => e.Result == "Completed" && e.EntityPath == "sorting-dlq");
        Assert.Contains(trace.BrokerObservedEvents, e => e.Result == "Completed" && e.EntityPath == "parcels/Subscriptions/tracking");

        RelatedMessageTrace relatedRoute = Assert.Single(trace.RelatedSends);
        Assert.Equal("RouteAssigned", relatedRoute.Summary.Subject);
        TraceLinkEvidence corrEvidence = Assert.Single(relatedRoute.Evidence);
        Assert.Equal(TraceEvidenceKind.CorrelationId, corrEvidence.Kind);
        Assert.Equal("parcel-corr-1", corrEvidence.Value);
        Assert.Contains(trace.Notes, n => n.Kind == TraceNoteKind.SharedIdDoesNotProveCausality);

        // 2. Separate sends with missing CorrelationId linked solely by W3C trace context.
        await using var plainSender = client.CreateSender("plain");
        await plainSender.SendMessageAsync(new ServiceBusMessage("trace-first")
        {
            MessageId = "trace-only-1",
            Subject = "ParcelAccepted",
            ApplicationProperties = { ["traceparent"] = TraceParentA }
        });
        await routesSender.SendMessageAsync(new ServiceBusMessage("trace-second")
        {
            MessageId = "trace-only-2",
            Subject = "RouteAssigned",
            ApplicationProperties = { ["Diagnostic-Id"] = TraceParentB }
        });

        MessageTraceResult traceOnly = activity.TraceMessage(new MessageTraceQuery(
            EntityPath: "plain",
            SequenceNumber: 1));
        Assert.Equal(MessageTraceResolution.Resolved, traceOnly.Resolution);
        Assert.Contains(traceOnly.Notes, n => n.Kind == TraceNoteKind.MissingCorrelationId);
        RelatedMessageTrace relatedByTrace = Assert.Single(traceOnly.RelatedSends);
        Assert.Equal("RouteAssigned", relatedByTrace.Summary.Subject);
        TraceLinkEvidence traceEvidence = Assert.Single(relatedByTrace.Evidence);
        Assert.Equal(TraceEvidenceKind.TraceId, traceEvidence.Kind);
        Assert.Equal(TraceIdHex, traceEvidence.Value);
        Assert.Equal("Diagnostic-Id", traceEvidence.Source);

        // 3. Reused MessageId ambiguity + missing correlation ID + truncated history.
        await plainSender.SendMessageAsync(new ServiceBusMessage("dup-a") { MessageId = "dup-msg" });
        await plainSender.SendMessageAsync(new ServiceBusMessage("dup-b") { MessageId = "dup-msg" });
        MessageTraceResult ambiguous = activity.TraceMessage(new MessageTraceQuery(MessageId: "dup-msg"));
        Assert.Equal(MessageTraceResolution.Ambiguous, ambiguous.Resolution);
        Assert.Equal(2, ambiguous.AmbiguousMatches.Count);

        ((IActivityCapture)activity).ClearHistory();
        await plainSender.SendMessageAsync(new ServiceBusMessage("post-clear") { MessageId = "post-clear-1" });
        MessageTraceResult truncated = activity.TraceMessage(new MessageTraceQuery(MessageId: "post-clear-1"));
        Assert.Equal(MessageTraceResolution.Resolved, truncated.Resolution);
        Assert.True(truncated.MissingThrough > 0);
        Assert.Contains(truncated.Gaps, g => g.Kind == TraceGapKind.HistoryEvicted);
        Assert.Contains(truncated.Notes, n => n.Kind == TraceNoteKind.MissingCorrelationId);
        Assert.Contains(truncated.Notes, n => n.Kind == TraceNoteKind.HistoryIncomplete);
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=test;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
            });

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
