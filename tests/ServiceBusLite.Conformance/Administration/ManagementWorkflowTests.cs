using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class ManagementWorkflowTests
{
    [Fact]
    public async Task A_removal_review_is_bound_to_its_owner_scope_and_exact_sequences()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(reader: host.CreateManagementReader());
        using var owner = await SessionAsync(server);
        using var other = await SessionAsync(server);
        await using var client = new ServiceBusClient(Connection(port));
        await using var sender = client.CreateSender("orders");
        await sender.SendMessagesAsync([new("delete"), new("keep")]);
        var queues = await owner.GetFromJsonAsync<JsonElement>("entities?kind=Queue");
        var entity = queues.GetProperty("items")[0].GetProperty("id");
        var selection = new { entity, subqueue = "Main", sequenceNumbers = new[] { "1" } };
        using var response = await owner.PostAsJsonAsync("preview-removal", selection);
        response.EnsureSuccessStatusCode();
        var reviewId = (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("reviewId");
        var command = new { entity, subqueue = "Main", reviewId, confirmation = "orders" };
        Assert.Equal(HttpStatusCode.Conflict, (await other.PostAsJsonAsync("remove", command)).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await owner.PostAsJsonAsync("remove", command with { subqueue = "DeadLetter" })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await owner.PostAsJsonAsync("remove", command with { confirmation = "Orders" })).StatusCode);
        using var removed = await owner.PostAsJsonAsync("remove", command);
        removed.EnsureSuccessStatusCode();
        Assert.Equal("1", (await removed.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("removed")[0].GetString());
        Assert.Equal(HttpStatusCode.Conflict, (await owner.PostAsJsonAsync("remove", command)).StatusCode);
        await using var receiver = client.CreateReceiver("orders");
        Assert.Equal("keep", Assert.Single(await receiver.PeekMessagesAsync(5)).Body.ToString());
    }

    [Fact]
    public async Task Moving_a_dead_letter_requires_the_exact_name_and_does_not_repeat()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(reader: host.CreateManagementReader());
        using var owner = await SessionAsync(server);
        await using var client = new ServiceBusClient(Connection(port));
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await sender.SendMessageAsync(new("failed"));
        await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)), "Invalid");
        var queues = await owner.GetFromJsonAsync<JsonElement>("entities?kind=Queue");
        var destination = queues.GetProperty("items")[0].GetProperty("id");
        var page = await owner.GetFromJsonAsync<JsonElement>(
            $"messages?kind=Queue&name=orders&instanceId={destination.GetProperty("instanceId")}&subqueue=DeadLetter");
        var source = page.GetProperty("items")[0].GetProperty("key");
        var move = new { source, replacement = new { destination, body = "b2s=" }, confirmation = "orders" };
        Assert.Equal(HttpStatusCode.BadRequest, (await owner.PostAsJsonAsync("redrive", move with { confirmation = "" })).StatusCode);
        (await owner.PostAsJsonAsync("redrive", move)).EnsureSuccessStatusCode();
        Assert.Equal(HttpStatusCode.Conflict, (await owner.PostAsJsonAsync("redrive", move)).StatusCode);
        Assert.Equal("ok", Assert.Single(await receiver.PeekMessagesAsync(5)).Body.ToString());
    }

    [Fact]
    public async Task A_versioned_rule_edit_changes_preview_and_live_SDK_routing()
    {
        using var store = new QueueMetadataStore();
        store.SeedQueues(Broker.Configuration.ConfigJsonParser.Parse(
            await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json"))), Assert.Fail);
        var port = FreePort();
        using var host = new AmqpHost(port, store);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(store, reader: host.CreateManagementReader());
        using var http = await SessionAsync(server);
        var admin = new ServiceBusAdministrationClient(Connection(server.Port));
        var owned = await http.GetFromJsonAsync<JsonElement>("entity?kind=Topic&name=events");
        using var rejected = await http.PutAsJsonAsync("entity", new
        {
            target = owned.GetProperty("target"),
            version = owned.GetProperty("version"),
            settings = new { defaultTimeToLive = "00:10:00" }
        });
        Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);

        var topic = new { kind = "Topic", name = "products" };
        using var created = await http.PostAsJsonAsync("entities", new { target = topic });
        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        var version = (await created.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("version");
        var target = new { kind = "Subscription", topic = "products", name = "local" };
        (await http.PostAsJsonAsync("entities", new { target, parentVersion = version })).EnsureSuccessStatusCode();
        var definitions = await http.GetFromJsonAsync<JsonElement>("rules?topic=products&subscription=local");
        var rule = new { name = "$Default", sqlFilter = "region = 'west'", sqlAction = "SET routed = 'yes'" };
        var edit = new { target, rule, version = definitions.GetProperty("version") };
        (await http.PutAsJsonAsync("rule", edit)).EnsureSuccessStatusCode();
        Assert.Equal(HttpStatusCode.Conflict, (await http.PutAsJsonAsync("rule", edit)).StatusCode);
        Assert.Equal(rule.sqlFilter, Assert.IsType<SqlRuleFilter>(
            (await admin.GetRuleAsync("products", "local", "$Default")).Value.Filter).SqlExpression);

        var entities = await http.GetFromJsonAsync<JsonElement>("entities?kind=Topic&search=products");
        var destination = entities.GetProperty("items")[0].GetProperty("id");
        var draft = new
        {
            destination,
            body = "AQI=",
            applicationProperties = new { region = new { type = "string", value = "west" } }
        };
        using var preview = await http.PostAsJsonAsync("preview-routing", draft);
        preview.EnsureSuccessStatusCode();
        var prediction = (await preview.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("subscriptions")[0];
        Assert.Equal(1, prediction.GetProperty("copies").GetInt32());
        Assert.Equal("yes", prediction.GetProperty("rules")[0].GetProperty("changes")[0]
            .GetProperty("after").GetProperty("value").GetString());
        await using var client = new ServiceBusClient(Connection(port));
        await using var receiver = client.CreateReceiver("products", "local");
        Assert.Null(await receiver.PeekMessageAsync());
        (await http.PostAsJsonAsync("send", draft)).EnsureSuccessStatusCode();
        var copy = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("yes", copy.ApplicationProperties["routed"]);
        await receiver.CompleteMessageAsync(copy);
    }

    [Fact]
    public async Task A_handle_is_bound_to_the_proven_interaction_that_received_it()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var server = await QueueAdministrationServer.StartAsync(reader: host.CreateManagementReader());
        using var owner = await SessionAsync(server);
        using var other = await SessionAsync(server);
        await using var client = new ServiceBusClient(Connection(port));
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new("original"));
        var queues = await owner.GetFromJsonAsync<JsonElement>("entities?kind=Queue");
        var entity = queues.GetProperty("items")[0].GetProperty("id");
        using var rejected = await owner.PostAsJsonAsync("receive", new { entity, mode = "ReceiveAndDelete" });
        Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);
        using var response = await owner.PostAsJsonAsync("receive", new { entity });
        response.EnsureSuccessStatusCode();
        var delivery = (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items")[0];
        var handle = delivery.GetProperty("handle").GetGuid();
        var sequence = delivery.GetProperty("message").GetProperty("summary").GetProperty("key").GetProperty("sequenceNumber");
        await Settle(other, handle, "Complete", "LockLost");
        await Settle(owner, handle, "Renew", "Succeeded");
        await Settle(owner, handle, "Defer", "Succeeded");
        using var search = await owner.PostAsJsonAsync("search", new { query = new { entity, sequence, bodyContains = "original" } });
        search.EnsureSuccessStatusCode();
        var match = (await search.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items")[0];
        Assert.Equal("Deferred", match.GetProperty("state").GetString());
        Assert.Equal(sequence.GetString(), match.GetProperty("key").GetProperty("sequenceNumber").GetString());
        using var deferred = await owner.PostAsJsonAsync("receive-deferred", new { entity, sequenceNumbers = new[] { sequence } });
        deferred.EnsureSuccessStatusCode();
        var newHandle = (await deferred.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items")[0].GetProperty("handle").GetGuid();
        Assert.NotEqual(handle, newHandle);
        await Settle(owner, handle, "Complete", "LockLost");
        await Settle(owner, newHandle, "Complete", "Succeeded");
        await using var receiver = client.CreateReceiver("orders");
        Assert.Null(await receiver.PeekMessageAsync());

        async Task Settle(HttpClient http, Guid id, string action, string expected)
        {
            using var result = await http.PostAsJsonAsync("settle", new { entity, handles = new[] { id }, action });
            result.EnsureSuccessStatusCode();
            Assert.Equal(expected, (await result.Content.ReadFromJsonAsync<JsonElement>())[0].GetProperty("outcome").GetString());
        }
    }

    private static async Task<HttpClient> SessionAsync(QueueAdministrationServer server)
    {
        var http = new HttpClient { BaseAddress = new(server.Endpoint, "/$explorer/api/v1/") };
        http.DefaultRequestHeaders.Add("Origin", server.Endpoint.GetLeftPart(UriPartial.Authority));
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
