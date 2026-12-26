using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Clock;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class DeadLetterDeliveryHistoryConformanceTests
{
    private const string ConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [{
              "Name": "dlq-history-conformance",
              "Queues": [
                {
                  "Name": "label-prints",
                  "Properties": {
                    "MaxDeliveryCount": 2,
                    "LockDuration": "PT20S"
                  }
                }
              ],
              "Topics": [
                {
                  "Name": "print-jobs",
                  "Subscriptions": [
                    {
                      "Name": "thermal",
                      "Properties": {
                        "MaxDeliveryCount": 2,
                        "LockDuration": "PT20S"
                      }
                    }
                  ]
                }
              ]
            }]
          }
        }
        """;

    [Fact]
    public async Task Broker_links_dead_lettered_queue_and_subscription_messages_to_attempts_distinguishes_redrives_and_flags_gaps()
    {
        var clock = new ManualBrokerClock(new DateTimeOffset(2026, 12, 26, 16, 0, 0, TimeSpan.Zero));
        using var store = new QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse(ConfigJson), _ => { });
        int port = FreePort();
        using var host = new AmqpHost(port, store, timeProvider: clock);
        host.Start();

        var reader = host.CreateManagementReader();
        var activity = Assert.IsAssignableFrom<IActivityReader>(reader);
        var capture = Assert.IsAssignableFrom<IActivityCapture>(reader);
        var redrive = Assert.IsAssignableFrom<IRedrive>(reader);

        await using var client = CreateClient(port);
        await using var queueSender = client.CreateSender("label-prints");
        await using var queueReceiver = client.CreateReceiver("label-prints");

        // 1. Queue scenario: 1 abandoned delivery followed by 1 lock expiry -> MaxDeliveryCountExceeded.
        await queueSender.SendMessageAsync(new ServiceBusMessage("secret-zpl-payload")
        {
            MessageId = "zpl-1",
            Subject = "LabelPrintJob",
            ApplicationProperties = { ["printer"] = "bay-4" }
        });

        ServiceBusReceivedMessage? first = await queueReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(first);
        clock.Advance(TimeSpan.FromSeconds(3));
        await queueReceiver.AbandonMessageAsync(first);

        ServiceBusReceivedMessage? second = await queueReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(second);
        clock.Advance(TimeSpan.FromSeconds(21));
        host.AdvanceTime();

        DeadLetterDeliveryHistory queueHistory = activity.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", 1));
        Assert.Equal(DeadLetterHistoryStatus.Complete, queueHistory.Status);
        Assert.Equal(DeadLetterDeliveryOrigin.Original, queueHistory.Sample.Origin);
        Assert.True(queueHistory.Sample.ExistsInDeadLetterQueue);
        Assert.Equal("MaxDeliveryCountExceeded", queueHistory.Sample.DeadLetterReason);
        Assert.Equal(["Abandoned", "LockExpired"], queueHistory.Attempts.Select(a => a.Outcome));
        Assert.Equal([1, 2], queueHistory.Attempts.Select(a => a.AttemptNumber));
        Assert.True(queueHistory.Attempts[1].LedToDeadLetter);
        Assert.True(queueHistory.Attempts[0].SettledAtUtc < queueHistory.Attempts[1].SettledAtUtc);

        // 2. Redrive the queue DLQ message -> complete it -> verify original DLQ #1 and redrive remain distinct.
        var queueEntity = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        await redrive.RedriveAsync(
            new RedriveRequest(
                new MessageKey(queueEntity, Subqueue.DeadLetter, 1),
                new SendRequest(queueEntity, "zpl-retry"u8.ToArray(), MessageId: "zpl-1", Subject: "LabelPrintJob"),
                queueEntity.Name),
            default);

        ServiceBusReceivedMessage? redriven = await queueReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(redriven);
        await queueReceiver.CompleteMessageAsync(redriven);

        DeadLetterDeliveryHistory afterRedrive = activity.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("label-prints", 1));
        Assert.Equal(DeadLetterDeliveryOrigin.Original, afterRedrive.Sample.Origin);
        Assert.False(afterRedrive.Sample.ExistsInDeadLetterQueue);
        Assert.Equal(["Abandoned", "LockExpired"], afterRedrive.Attempts.Select(a => a.Outcome));
        DeadLetterRelatedDelivery later = Assert.Single(afterRedrive.RelatedDeliveries);
        Assert.Equal(DeadLetterRelatedKind.LaterRedrive, later.Relationship);
        Assert.Equal(["Completed"], later.Attempts.Select(a => a.Outcome));

        // 3. Subscription scenario: abandon + lock expiry -> subscription DLQ #1.
        await using var topicSender = client.CreateSender("print-jobs");
        await using var subReceiver = client.CreateReceiver("print-jobs", "thermal");
        await topicSender.SendMessageAsync(new ServiceBusMessage("thermal-label") { MessageId = "thermal-1" });

        ServiceBusReceivedMessage? s1 = await subReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(s1);
        await subReceiver.AbandonMessageAsync(s1);
        ServiceBusReceivedMessage? s2 = await subReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(s2);
        clock.Advance(TimeSpan.FromSeconds(21));
        host.AdvanceTime();

        DeadLetterDeliveryHistory subHistory = activity.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("print-jobs/Subscriptions/thermal", 1));
        Assert.Equal(DeadLetterHistoryStatus.Complete, subHistory.Status);
        Assert.Equal(DeadLetterDeliveryOrigin.Original, subHistory.Sample.Origin);
        Assert.True(subHistory.Sample.ExistsInDeadLetterQueue);
        Assert.Equal(["Abandoned", "LockExpired"], subHistory.Attempts.Select(a => a.Outcome));

        // 4. Advance clock past 30-minute diagnostic retention -> history expires while DLQ message remains intact.
        clock.Advance(TimeSpan.FromMinutes(31));
        DeadLetterDeliveryHistory expired = activity.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("print-jobs/Subscriptions/thermal", 1));
        Assert.Equal(DeadLetterHistoryStatus.Unavailable, expired.Status);
        Assert.True(expired.Sample.ExistsInDeadLetterQueue);
        Assert.Equal("MaxDeliveryCountExceeded", expired.Sample.DeadLetterReason);
        Assert.Empty(expired.Attempts);
        Assert.Contains(expired.Gaps, g => g.Kind == DeadLetterHistoryGapKind.HistoryEvicted);
        Assert.Contains(expired.Gaps, g => g.Kind == DeadLetterHistoryGapKind.HistoryUnavailable);
        Assert.Contains(expired.Notes, n => n.Kind == DeadLetterHistoryNoteKind.CauseNotInferredFromCount);

        // Verify the subscription DLQ message is still untouched in the DLQ.
        await using var subDlqReceiver = client.CreateReceiver("print-jobs", "thermal",
            new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        ServiceBusReceivedMessage? peeked = await subDlqReceiver.PeekMessageAsync();
        Assert.NotNull(peeked);
        Assert.Equal("thermal-1", peeked.MessageId);
        Assert.Equal("MaxDeliveryCountExceeded", peeked.DeadLetterReason);

        // 5. Disable capture and verify CaptureDisabled is flagged.
        capture.SetCapture(false);
        DeadLetterDeliveryHistory disabled = activity.GetDeadLetterDeliveryHistory(
            new DeadLetterDeliveryQuery("print-jobs/Subscriptions/thermal", 1));
        Assert.Equal(DeadLetterHistoryStatus.Unavailable, disabled.Status);
        Assert.False(disabled.CaptureEnabled);
        Assert.Contains(disabled.Gaps, g => g.Kind == DeadLetterHistoryGapKind.CaptureDisabled);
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
