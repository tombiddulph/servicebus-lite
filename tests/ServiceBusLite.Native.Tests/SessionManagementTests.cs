using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class SessionManagementTests
{
    private const string SessionQueueXml = """
        <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
          <RequiresSession>true</RequiresSession>
        </QueueDescription>
        """;

    [Fact]
    public async Task Session_queue_requires_a_session_id_and_round_trips_group_ids()
    {
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("sessions", SessionQueueXml)));
        var port = FreePort();
        using var host = new AmqpHost(port, store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, configFile: null);
        var summary = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items);
        Assert.True(summary.RequiresSession);
        var queue = summary.Id;

        var missing = await Assert.ThrowsAsync<ManagementException>(
            () => ((IMessageSender)reader).SendAsync(new SendRequest(queue, "body"u8.ToArray()), default));
        Assert.Equal(ManagementError.InvalidRequest, missing.Error);
        Assert.Contains("Session ID", missing.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Empty((await reader.ListMessagesAsync(new(queue), default)).Items);

        var sent = await ((IMessageSender)reader).SendAsync(new SendRequest(
            queue, "body"u8.ToArray(), MessageId: "session-message", SessionId: "order-42",
            ReplyToSessionId: "reply-7"), default);
        Assert.Equal("session-message", sent.MessageId);
        Assert.True(sent.SequenceNumber > 0);
        var row = Assert.Single((await reader.ListMessagesAsync(new(queue), default)).Items);
        var detail = await reader.GetMessageAsync(row.Key, default);
        Assert.Equal("order-42", detail.SystemProperties["group-id"].Value);
        Assert.Equal("reply-7", detail.SystemProperties["reply-to-group-id"].Value);
    }

    [Fact]
    public async Task Topic_routing_preview_matches_session_filters_and_actions()
    {
        using var store = new QueueMetadataStore();
        var emptyProperties = new Dictionary<string, System.Text.Json.JsonElement>();
        var topic = new TopicConfiguration("events", new TopicProperties(null, null, null),
        [
            new SubscriptionConfiguration("correlation",
                new SubscriptionProperties(false, null, null, null, null, null, null),
                [new RuleConfiguration("session-correlation", new CorrelationRuleFilter(
                    null, null, null, null, null, "reply-7", "order-42", null, emptyProperties), null)],
                CreateDefaultRuleWhenEmpty: false),
            new SubscriptionConfiguration("sql",
                new SubscriptionProperties(false, null, null, null, null, null, null),
                [new RuleConfiguration("session-sql",
                    new SqlRuleFilter("sys.SessionId = 'order-42' AND sys.ReplyToSessionId = 'reply-7'"),
                    "SET routed = 'yes'")],
                CreateDefaultRuleWhenEmpty: false)
        ]);
        Assert.Equal(TopicMutationResult.Success, store.TryAddTopic(TopicMetadataOptionsMapper.FromConfiguration(topic)));
        var port = FreePort();
        using var host = new AmqpHost(port, store);
        host.Start();
        var reader = new NativeReader(host, store, TimeProvider.System, configFile: null);
        var topicId = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Topic), default)).Items).Id;

        var matched = reader.Preview(new SendRequest(topicId, "draft"u8.ToArray(),
            SessionId: "order-42", ReplyToSessionId: "reply-7"), default);
        Assert.Equal(1, matched.Subscriptions.Single(sub => sub.Name == "correlation").Copies);
        var sql = matched.Subscriptions.Single(sub => sub.Name == "sql");
        Assert.Equal(1, sql.Copies);
        Assert.Equal("yes", Assert.Single(Assert.Single(sql.Rules).Changes).After.Value);

        var unmatched = reader.Preview(new SendRequest(topicId, "draft"u8.ToArray(),
            SessionId: "other-session", ReplyToSessionId: "reply-7"), default);
        Assert.Equal(0, unmatched.Subscriptions.Single(sub => sub.Name == "correlation").Copies);
        Assert.Equal(0, unmatched.Subscriptions.Single(sub => sub.Name == "sql").Copies);
    }

    private static int FreePort()
    {
        using var listener = new System.Net.Sockets.TcpListener(
            System.Net.IPAddress.Loopback, 0);
        listener.Start();
        return ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
    }
}
