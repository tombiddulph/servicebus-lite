# Message journey assertions

Start a flow recording **before** publishing, then assert against the publication's original `MessageId`. Assertions read retained recording metadata and never receive or settle messages.

```csharp
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testing;

await using var host = await ServiceBusLiteHost.StartAsync();
await host.Administration.CreateTopicAsync("parcels");
foreach (string destination in new[] { "sorting", "tracking" })
{
    await host.Administration.CreateQueueAsync(destination);
    await host.Administration.CreateSubscriptionAsync(
        new CreateSubscriptionOptions("parcels", destination) { ForwardTo = destination });
}
await host.Administration.CreateQueueAsync("private-notifications");

await using var client = host.CreateClient();
await using var sender = client.CreateSender("parcels");
await using var sorting = client.CreateReceiver("sorting");
await using var tracking = client.CreateReceiver("tracking");

using var recording = host.StartFlowRecording();
await sender.SendMessageAsync(new ServiceBusMessage("parcel")
{
    MessageId = "parcel-1",
    Subject = "ParcelAccepted"
});

var expectation = new MessageJourneyExpectation()
    .ExpectPath(MessageFlowOutcomeKind.Completed, 1, "sorting")
    .ExpectPath(MessageFlowOutcomeKind.Completed, 1, "tracking")
    .ExcludeDestination("private-notifications");

Task assertion = recording.AssertJourneyAsync("parcel-1", expectation,
    timeout: TimeSpan.FromSeconds(5), observationWindow: TimeSpan.FromMilliseconds(250));

// Application receivers consume and settle messages as usual
var sorted = await sorting.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
var tracked = await tracking.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
await sorting.CompleteMessageAsync(sorted);
await tracking.CompleteMessageAsync(tracked);
await assertion;
```

## Rules and limits

- **Paths:** Each path is an ordered subsequence of hop destination names (ordinal match). Counts are exact and every matching leaf copy must reach the expected outcome. Other paths are allowed unless explicitly excluded.
- **Ambiguity & scope:** Reusing the same `MessageId` for multiple observed publications fails as ambiguous. Separate application sends (even sharing a `CorrelationId`) are not broker-created copies.
- **Timeouts & observation windows:** `timeout` is the total wall-clock bound. Exclusions require a positive `observationWindow` measured from assertion start; success waits until that window elapses.
- **Completeness:** Stopped, invalidated, or truncated recordings fail rather than passing on partial history. Failure messages never include message bodies.
