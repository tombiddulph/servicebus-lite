using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class TopicAdministrationTests
{
    [Fact]
    public async Task Official_client_manages_topic_metadata_over_http()
    {
        await using var server = await QueueAdministrationServer.StartAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var admin = new ServiceBusAdministrationClient(
            $"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
            });
        const string topicName = "events-admin";
        var createOptions = new CreateTopicOptions(topicName)
        {
            DefaultMessageTimeToLive = TimeSpan.FromHours(4)
        };

        var created = await admin.CreateTopicAsync(createOptions, timeout.Token);
        Assert.Equal(topicName, created.Value.Name);
        Assert.Equal(TimeSpan.FromHours(4), created.Value.DefaultMessageTimeToLive);
        Assert.Null(server.Store.Get(topicName));

        var fetched = await admin.GetTopicAsync(topicName, timeout.Token);
        Assert.Equal(TimeSpan.FromHours(4), fetched.Value.DefaultMessageTimeToLive);

        var listed = new List<TopicProperties>();
        await foreach (var topic in admin.GetTopicsAsync(timeout.Token))
        {
            listed.Add(topic);
        }

        Assert.Contains(listed, topic => topic.Name == topicName);

        fetched.Value.DefaultMessageTimeToLive = TimeSpan.FromHours(2);
        var updated = await admin.UpdateTopicAsync(fetched.Value, timeout.Token);
        Assert.Equal(TimeSpan.FromHours(2), updated.Value.DefaultMessageTimeToLive);
        Assert.Equal(TimeSpan.FromHours(2), (await admin.GetTopicAsync(topicName, timeout.Token)).Value.DefaultMessageTimeToLive);

        var duplicate = await Assert.ThrowsAsync<ServiceBusException>(
            () => admin.CreateTopicAsync(createOptions, timeout.Token));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityAlreadyExists, duplicate.Reason);

        await admin.DeleteTopicAsync(topicName, timeout.Token);
        var missing = await Assert.ThrowsAsync<ServiceBusException>(
            () => admin.GetTopicAsync(topicName, timeout.Token));
        Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, missing.Reason);
    }

    [Fact]
    public async Task Official_client_round_trips_topic_duplicate_detection_metadata()
    {
        await using var server = await QueueAdministrationServer.StartAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var admin = new ServiceBusAdministrationClient(
            $"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions
            {
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
            });
        var created = await admin.CreateTopicAsync(new CreateTopicOptions("duplicate-events")
        {
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(30)
        }, timeout.Token);
        Assert.True(created.Value.RequiresDuplicateDetection);
        Assert.Equal(TimeSpan.FromSeconds(30), created.Value.DuplicateDetectionHistoryTimeWindow);

        var fetched = await admin.GetTopicAsync("duplicate-events", timeout.Token);
        Assert.True(fetched.Value.RequiresDuplicateDetection);
        Assert.Equal(TimeSpan.FromSeconds(30), fetched.Value.DuplicateDetectionHistoryTimeWindow);
    }
}
