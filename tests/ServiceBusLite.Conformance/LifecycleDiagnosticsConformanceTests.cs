using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Clock;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class LifecycleDiagnosticsConformanceTests
{
    private const string Config = """
        { "UserConfig": { "Namespaces": [{ "Name": "lifecycle", "Queues": [
          { "Name": "expire" },
          { "Name": "dead", "Properties": { "DeadLetteringOnMessageExpiration": true } },
          { "Name": "duplicates", "Properties": { "RequiresDuplicateDetection": true } }
        ], "Topics": [{ "Name": "empty" }, { "Name": "duplicate-topic", "Properties": { "RequiresDuplicateDetection": true } }] }] } }
        """;

    [Fact]
    public async Task Expiry_duplicates_unmatched_and_lookups_are_observed_without_receiving()
    {
        var clock = new ManualBrokerClock(DateTimeOffset.UtcNow);
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(Config), _ => { });
        int port = FreePort();
        using var host = new AmqpHost(port, store, timeProvider: clock);
        host.Start();
        var activity = Assert.IsAssignableFrom<IActivityReader>(host.CreateManagementReader());
        await using var client = CreateClient(port);
        await using var expiring = client.CreateSender("expire");
        await using var dead = client.CreateSender("dead");
        await using var duplicates = client.CreateSender("duplicates");
        await using var topic = client.CreateSender("empty");
        await using var duplicateTopic = client.CreateSender("duplicate-topic");
        await expiring.SendMessageAsync(new ServiceBusMessage("body") { MessageId = "expiry", TimeToLive = TimeSpan.FromSeconds(10) });
        await dead.SendMessageAsync(new ServiceBusMessage("body") { MessageId = "dlq", TimeToLive = TimeSpan.FromSeconds(10) });
        await duplicates.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "duplicate" });
        await duplicates.SendMessageAsync(new ServiceBusMessage("second") { MessageId = "duplicate" });
        await topic.SendMessageAsync(new ServiceBusMessage("body") { MessageId = "unmatched" });
        await topic.ScheduleMessageAsync(new ServiceBusMessage("body") { MessageId = "scheduled-unmatched" }, clock.GetUtcNow().AddSeconds(5));
        await duplicateTopic.SendMessageAsync(new ServiceBusMessage("body") { MessageId = "topic-duplicate" });
        await duplicateTopic.SendMessageAsync(new ServiceBusMessage("body") { MessageId = "topic-duplicate" });
        var topicDuplicates = activity.TraceMessage(new(MessageId: "topic-duplicate"));
        Assert.Equal(MessageTraceResolution.Ambiguous, topicDuplicates.Resolution);
        Assert.Single(topicDuplicates.AmbiguousMatches, x => x.Outcomes.Contains("DuplicateSuppressed"));
        Assert.Single(topicDuplicates.AmbiguousMatches, x => x.Outcomes.Contains("Unmatched"));
        Assert.Equal("Scheduled", LifecycleDiagnostics.Observe(activity.TraceMessage(new(MessageId: "scheduled-unmatched"))).State);

        var ambiguous = activity.TraceMessage(new(MessageId: "duplicate"));
        Assert.Equal(MessageTraceResolution.Ambiguous, ambiguous.Resolution);
        Assert.Equal(2, ambiguous.AmbiguousMatches.Count);
        var suppressed = Assert.Single(ambiguous.AmbiguousMatches, x => x.Outcomes.Contains("DuplicateSuppressed"));
        var accepted = Assert.Single(ambiguous.AmbiguousMatches, x => x.Outcomes.Contains("Published"));
        Assert.NotEqual(accepted.PublicationId, suppressed.PublicationId);
        Assert.Equal("DuplicateSuppressed", LifecycleDiagnostics.Observe(activity.TraceMessage(new(PublicationId: suppressed.PublicationId))).State);
        Assert.Equal("Unmatched", LifecycleDiagnostics.Observe(activity.TraceMessage(new(MessageId: "unmatched"))).State);

        await using var duplicateReceiver = client.CreateReceiver("duplicates");
        Assert.NotNull(await duplicateReceiver.PeekMessageAsync());
        for (int i = 0; i < 3; i++)
        {
            var observed = activity.TraceMessage(new(PublicationId: accepted.PublicationId));
            Assert.DoesNotContain(observed.BrokerObservedEvents, e => e.Result is "Delivered" or "Completed");
        }
        var received = await duplicateReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(received);
        Assert.Equal(1, received.DeliveryCount);
        Assert.Equal("Delivered", LifecycleDiagnostics.Observe(activity.TraceMessage(new(PublicationId: accepted.PublicationId))).State);
        await duplicateReceiver.CompleteMessageAsync(received);
        Assert.Equal("Completed", LifecycleDiagnostics.Observe(activity.TraceMessage(new(PublicationId: accepted.PublicationId))).State);

        clock.Advance(TimeSpan.FromSeconds(11));
        host.AdvanceTime();
        Assert.Equal("Unmatched", LifecycleDiagnostics.Observe(activity.TraceMessage(new(MessageId: "scheduled-unmatched"))).State);
        await using var trigger = client.CreateReceiver("expire");
        await using var triggerDead = client.CreateReceiver("dead", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        await trigger.PeekMessageAsync();
        var dlq = await triggerDead.PeekMessageAsync();
        Assert.NotNull(dlq);
        Assert.Equal("Expired", LifecycleDiagnostics.Observe(activity.TraceMessage(new(MessageId: "expiry"))).State);
        Assert.Equal("DeadLettered", LifecycleDiagnostics.Observe(activity.TraceMessage(new(MessageId: "dlq"))).State);
        await using var verifyDead = client.CreateReceiver("dead", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        Assert.Equal("dlq", (await verifyDead.PeekMessageAsync())!.MessageId);

        await duplicates.SendMessageAsync(new ServiceBusMessage("body") { MessageId = "lock" });
        var locked = await duplicateReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(locked);
        var delivery = LifecycleDiagnostics.Observe(activity.TraceMessage(new(MessageId: "lock")));
        Assert.Equal("Delivered", delivery.State);
        Assert.Contains("not a live lock check", delivery.Explanation);
        clock.Advance(TimeSpan.FromMinutes(2));
        host.AdvanceTime();
        Assert.NotEqual("Delivered", LifecycleDiagnostics.Observe(activity.TraceMessage(new(MessageId: "lock"))).State);

        Guid oldBroker = activity.GetActivityStatus().BrokerInstanceId;
        clock.Advance(TimeSpan.FromMinutes(31));
        var missing = activity.TraceMessage(new(MessageId: "dlq"));
        Assert.True(missing.MissingThrough > 0);
        Assert.Equal("Unknown", LifecycleDiagnostics.Observe(missing).State);
        Assert.True(LifecycleDiagnostics.Observe(missing).Incomplete);
        host.Dispose();
        using var restartedStore = new QueueMetadataStore();
        restartedStore.SeedQueues(ConfigJsonParser.Parse(Config), _ => { });
        using var restarted = new AmqpHost(FreePort(), restartedStore);
        restarted.Start();
        var newActivity = Assert.IsAssignableFrom<IActivityReader>(restarted.CreateManagementReader());
        Assert.Equal("Unknown", LifecycleDiagnostics.Observe(newActivity.TraceMessage(new(MessageId: "dlq"))).State);
        Assert.Throws<ManagementException>(() => newActivity.TraceMessage(new(BrokerInstanceId: oldBroker, MessageId: "dlq")));
    }

    private static ServiceBusClient CreateClient(int port) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=test;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
