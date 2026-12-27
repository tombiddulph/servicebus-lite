using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testing;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class MessageJourneyTests
{
    [Fact]
    public async Task PublicationBranches_AreScopedAndObservedWithoutReceivingByAssertion()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        await host.Administration.CreateTopicAsync("parcels");
        foreach (string name in new[] { "sorting", "tracking" })
        {
            await host.Administration.CreateQueueAsync(name);
            await host.Administration.CreateSubscriptionAsync(
                new CreateSubscriptionOptions("parcels", name) { ForwardTo = name }
            );
        }
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("parcels");
        await using var sorting = client.CreateReceiver("sorting");
        await using var tracking = client.CreateReceiver("tracking");
        using var recording = host.StartFlowRecording();
        await sender.SendMessageAsync(
            new ServiceBusMessage("secret payload")
            {
                MessageId = "parcel",
                CorrelationId = "shared",
                Subject = "ParcelAccepted",
            }
        );
        var expectations = new MessageJourneyExpectation()
            .ExpectPath(MessageFlowOutcomeKind.Completed, 1, "sorting")
            .ExpectPath(MessageFlowOutcomeKind.Completed, 1, "tracking")
            .ExcludeDestination("private");
        Task assertion = recording.AssertJourneyAsync(
            "parcel",
            expectations,
            TimeSpan.FromSeconds(5),
            TimeSpan.FromMilliseconds(100)
        );

        var sortMessage = await sorting.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        var trackMessage = await tracking.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(sortMessage);
        Assert.NotNull(trackMessage);
        await sorting.CompleteMessageAsync(sortMessage);
        await tracking.CompleteMessageAsync(trackMessage);
        await assertion;

        var excluded = await Assert.ThrowsAsync<MessageJourneyException>(() =>
            recording.AssertJourneyAsync(
                "parcel",
                new MessageJourneyExpectation().ExcludeDestination("sorting"),
                TimeSpan.FromMilliseconds(150),
                TimeSpan.FromMilliseconds(50)
            )
        );
        Assert.Contains("Excluded destination sorting", excluded.Message);
        var duplicate = await Assert.ThrowsAsync<MessageJourneyException>(() =>
            recording.AssertJourneyAsync(
                "parcel",
                new MessageJourneyExpectation().ExpectPath(
                    MessageFlowOutcomeKind.Completed,
                    1,
                    "parcels"
                ),
                TimeSpan.FromMilliseconds(100)
            )
        );
        Assert.Contains("observed 2", duplicate.Message);

        var failure = await Assert.ThrowsAsync<MessageJourneyException>(() =>
            recording.AssertJourneyAsync(
                "parcel",
                new MessageJourneyExpectation().ExpectPath(
                    MessageFlowOutcomeKind.DeadLettered,
                    2,
                    "sorting"
                ),
                TimeSpan.FromMilliseconds(100)
            )
        );
        Assert.Contains("expected 2 copies", failure.Message);
        Assert.Contains("Completed", failure.Message);
        Assert.DoesNotContain("secret payload", failure.Message);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            recording.AssertJourneyAsync(
                "parcel",
                new MessageJourneyExpectation().ExcludeDestination("private"),
                TimeSpan.FromSeconds(1)
            )
        );
    }

    [Fact]
    public async Task MissingAmbiguousTruncatedAndCancelled_AreNotSuccessful()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        await host.Administration.CreateQueueAsync("work");
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("work");
        using var recording = host.StartFlowRecording();
        var missing = await Assert.ThrowsAsync<MessageJourneyException>(() =>
            recording.AssertJourneyAsync(
                "missing",
                new MessageJourneyExpectation(),
                TimeSpan.FromMilliseconds(50)
            )
        );
        Assert.Contains("Missing publication", missing.Message);
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            recording.AssertJourneyAsync(
                "missing",
                new MessageJourneyExpectation(),
                TimeSpan.FromSeconds(1),
                cancellationToken: cancelled.Token
            )
        );
        await sender.SendMessageAsync(new ServiceBusMessage("a") { MessageId = "same" });
        await sender.SendMessageAsync(new ServiceBusMessage("b") { MessageId = "same" });
        var ambiguous = await Assert.ThrowsAsync<MessageJourneyException>(() =>
            recording.AssertJourneyAsync(
                "same",
                new MessageJourneyExpectation(),
                TimeSpan.FromSeconds(1)
            )
        );
        Assert.Contains("Ambiguous", ambiguous.Message);
        using var limited = host.StartFlowRecording(
            new MessageFlowRecordingOptions { MaxSteps = 1 }
        );
        await sender.SendMessageAsync(new ServiceBusMessage("a") { MessageId = "limited" });
        var incomplete = await Assert.ThrowsAsync<MessageJourneyException>(() =>
            limited.AssertJourneyAsync(
                "limited",
                new MessageJourneyExpectation(),
                TimeSpan.FromSeconds(1)
            )
        );
        Assert.Contains("Incomplete history", incomplete.Message);
    }

    [Fact]
    public async Task RelatedSend_DoesNotContributeToSelectedPublication()
    {
        await using var host = await ServiceBusLiteHost.StartAsync();
        await host.Administration.CreateQueueAsync("work");
        await using var client = host.CreateClient();
        await using var sender = client.CreateSender("work");
        using var recording = host.StartFlowRecording();
        await sender.SendMessageAsync(
            new ServiceBusMessage("first") { MessageId = "first", CorrelationId = "shared" }
        );
        await sender.SendMessageAsync(
            new ServiceBusMessage("second") { MessageId = "second", CorrelationId = "shared" }
        );
        await recording.AssertJourneyAsync(
            "first",
            new MessageJourneyExpectation().ExpectPath(MessageFlowOutcomeKind.Enqueued, 1, "work"),
            TimeSpan.FromSeconds(2)
        );
    }
}
