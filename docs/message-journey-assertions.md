# Message journey assertions

Start a flow recording **before** publishing, then assert against the publication's original
message ID. Assertions read metadata retained by the recording; they never receive or settle
messages. The following uses the real Azure Service Bus SDK against the embedded host:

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
    MessageId = "parcel-1", Subject = "ParcelAccepted"
});

var expectation = new MessageJourneyExpectation()
    .ExpectPath(MessageFlowOutcomeKind.Completed, 1, "sorting")
    .ExpectPath(MessageFlowOutcomeKind.Completed, 1, "tracking")
    .ExcludeDestination("private-notifications");
Task assertion = recording.AssertJourneyAsync("parcel-1", expectation,
    timeout: TimeSpan.FromSeconds(5), observationWindow: TimeSpan.FromMilliseconds(250));

// Application code owns these receivers; the assertion does not consume from them.
var sorted = await sorting.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
var tracked = await tracking.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
await sorting.CompleteMessageAsync(sorted);
await tracking.CompleteMessageAsync(tracked);
await assertion;
```

Each path is an ordered subsequence of hop destination names. Its count is exact, and
every matching leaf copy must have the specified outcome; other paths are not forbidden
unless explicitly excluded. Multiple expectations may overlap. Matching is ordinal.
Copy identities and independent branch ordering do not appear in the diff. Related
application sends, even with the same correlation ID, are not broker-created copies.
Reusing the original message ID for multiple observed publications is ambiguous and fails.

The timeout is a total wall-clock bound. An exclusion requires a positive observation
window measured from assertion invocation, and success is delayed until it expires.
Choose a window appropriate to the application: absence after that window cannot prove
that a later delivery will never occur. A cancellation token can cancel the wait.
Assertions require an active recording; stopped, invalidated, or truncated recordings
fail rather than claiming complete history. The recording limits apply to all flows,
including unrelated ones. No message bodies are included in assertion failures.
