using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

[Collection("explorer-host")]
public sealed class SessionSendApiTests
{
    private const string SessionQueueXml = """
        <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
          <RequiresSession>true</RequiresSession>
        </QueueDescription>
        """;

    [Fact]
    public async Task Explorer_api_sends_session_messages_for_SDK_AcceptSession_round_trip()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        using var store = new QueueMetadataStore();
        Assert.True(store.TryAdd(new QueueMetadata("sessions", SessionQueueXml)));
        var port = FreePort();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader(), store);
        using var http = await SessionAsync(server.Endpoint);

        var entities = await http.GetFromJsonAsync<JsonElement>("entities?kind=Queue&search=sessions");
        var entity = entities.GetProperty("items")[0];
        Assert.True(entity.GetProperty("requiresSession").GetBoolean());
        var destination = entity.GetProperty("id");

        using var missing = await http.PostAsJsonAsync("send", new { destination, body = "aGVsbG8=" });
        Assert.Equal(HttpStatusCode.BadRequest, missing.StatusCode);
        var tooLong = await http.PostAsJsonAsync("send", new
        {
            destination,
            body = "aGVsbG8=",
            sessionId = new string('x', 129)
        });
        Assert.Equal(HttpStatusCode.BadRequest, tooLong.StatusCode);

        using var sent = await http.PostAsJsonAsync("send", new
        {
            destination,
            body = "aGVsbG8=",
            messageId = "session-message",
            sessionId = "order-42",
            replyToSessionId = "reply-7"
        }, ct);
        sent.EnsureSuccessStatusCode();
        var sentJson = await sent.Content.ReadFromJsonAsync<JsonElement>(ct);
        Assert.Equal("session-message", sentJson.GetProperty("messageId").GetString());
        Assert.NotNull(sentJson.GetProperty("sequenceNumber").GetString());

        await using var client = new ServiceBusClient(Connection(port),
            new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });
        await using var session = await client.AcceptSessionAsync("sessions", "order-42", cancellationToken: ct);
        var received = await session.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
        Assert.NotNull(received);
        Assert.Equal("session-message", received.MessageId);
        Assert.Equal("order-42", received.SessionId);
        Assert.Equal("reply-7", received.ReplyToSessionId);
        Assert.Equal("hello", received.Body.ToString());
        await session.CompleteMessageAsync(received, ct);
    }

    [Fact]
    public async Task Explorer_routing_preview_evaluates_session_filters()
    {
        using var store = new QueueMetadataStore();
        var noProperties = new Dictionary<string, JsonElement>();
        var topic = new TopicConfiguration("events", new TopicProperties(null, null, null),
        [
            new SubscriptionConfiguration("correlation",
                new SubscriptionProperties(false, null, null, null, null, null, null),
                [new RuleConfiguration("session-correlation", new CorrelationRuleFilter(
                    null, null, null, null, null, "reply-7", "order-42", null, noProperties), null)],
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
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader(), store);
        using var http = await SessionAsync(server.Endpoint);
        var entities = await http.GetFromJsonAsync<JsonElement>("entities?kind=Topic&search=events");
        var destination = entities.GetProperty("items")[0].GetProperty("id");

        using var response = await http.PostAsJsonAsync("preview-routing", new
        {
            destination,
            body = "AQ==",
            sessionId = "order-42",
            replyToSessionId = "reply-7"
        });
        response.EnsureSuccessStatusCode();
        var subscriptions = (await response.Content.ReadFromJsonAsync<JsonElement>())
            .GetProperty("subscriptions").EnumerateArray().ToDictionary(
                item => item.GetProperty("name").GetString()!, item => item.GetProperty("copies").GetInt32());
        Assert.Equal(1, subscriptions["correlation"]);
        Assert.Equal(1, subscriptions["sql"]);

        using var unmatched = await http.PostAsJsonAsync("preview-routing", new
        {
            destination,
            body = "AQ==",
            sessionId = "other-session",
            replyToSessionId = "reply-7"
        });
        unmatched.EnsureSuccessStatusCode();
        var unmatchedSubscriptions = (await unmatched.Content.ReadFromJsonAsync<JsonElement>())
            .GetProperty("subscriptions").EnumerateArray().ToDictionary(
                item => item.GetProperty("name").GetString()!, item => item.GetProperty("copies").GetInt32());
        Assert.Equal(0, unmatchedSubscriptions["correlation"]);
        Assert.Equal(0, unmatchedSubscriptions["sql"]);
    }

    private static async Task<HttpClient> SessionAsync(Uri endpoint)
    {
        var http = new HttpClient { BaseAddress = new(endpoint, "/$explorer/api/v1/") };
        http.DefaultRequestHeaders.Add("Origin", endpoint.GetLeftPart(UriPartial.Authority));
        var bootstrap = await http.GetFromJsonAsync<JsonElement>("antiforgery");
        http.DefaultRequestHeaders.Add("RequestVerificationToken", bootstrap.GetProperty("requestToken").GetString());
        return http;
    }

    private static int FreePort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }

    private static string Connection(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
}
