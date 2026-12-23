using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

[Collection("explorer-host")]
public sealed class ManagementWorkflowTests
{
    [Fact]
    public async Task Batch_recovery_is_single_use_and_excludes_new_arrivals_and_competing_SDK_receives()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader());
        using var owner = await SessionAsync(server.Endpoint);
        using var other = await SessionAsync(server.Endpoint);
        await using var client = new ServiceBusClient(Connection(port));
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await using var dlq = client.CreateReceiver("orders", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        async Task Fail(string id)
        {
            await sender.SendMessageAsync(new(id) { MessageId = id, ApplicationProperties = { ["n"] = 42 } });
            await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)), "Test");
        }
        await Fail("locked");
        await Fail("abandoned");
        await Fail("recover");
        var queues = await owner.GetFromJsonAsync<JsonElement>("entities?kind=Queue");
        var entity = queues.GetProperty("items")[0].GetProperty("id");
        var selection = new { entity, subqueue = "DeadLetter", sequenceNumbers = new[] { "1", "2", "3", "4" } };
        Assert.Equal(HttpStatusCode.BadRequest,
            (await owner.PostAsJsonAsync("preview-redrive", selection with { subqueue = "Main" })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest,
            (await owner.PostAsJsonAsync("preview-redrive", selection with { sequenceNumbers = ["1", "1"] })).StatusCode);
        using var preview = await owner.PostAsJsonAsync("preview-redrive", selection);
        preview.EnsureSuccessStatusCode();
        var review = await preview.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("Missing", review.GetProperty("items").EnumerateArray().Single(i =>
            i.GetProperty("sequenceNumber").GetString() == "4").GetProperty("exclusion").GetString());
        var command = new { reviewId = review.GetProperty("reviewId"), entity, selection.subqueue, confirmation = "orders" };
        Assert.Equal(HttpStatusCode.Conflict, (await other.PostAsJsonAsync("redrive-batch", command)).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await owner.PostAsJsonAsync("remove", command)).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict,
            (await owner.PostAsJsonAsync("redrive-batch", command with { subqueue = "Main" })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest,
            (await owner.PostAsJsonAsync("redrive-batch", command with { confirmation = "Orders" })).StatusCode);
        await Fail("new");
        var locked = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        await dlq.AbandonMessageAsync(await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
        using var response = await owner.PostAsJsonAsync("redrive-batch", command);
        response.EnsureSuccessStatusCode();
        var results = (await response.Content.ReadFromJsonAsync<JsonElement>()).EnumerateArray()
            .ToDictionary(row => row.GetProperty("sequenceNumber").GetString()!, row => row.GetProperty("outcome").GetString()!);
        Assert.Equal(["Skipped", "Skipped", "Committed", "Skipped"], [results["1"], results["2"], results["3"], results["4"]]);
        Assert.Equal(HttpStatusCode.Conflict, (await owner.PostAsJsonAsync("redrive-batch", command)).StatusCode);
        await dlq.CompleteMessageAsync(locked);
        Assert.Equal(["abandoned", "new"], (await dlq.PeekMessagesAsync(5)).Select(m => m.MessageId));
        var copy = Assert.Single(await receiver.PeekMessagesAsync(5));
        Assert.Equal("recover", copy.MessageId);
        Assert.Equal("recover", copy.Body.ToString());
        Assert.Equal(42, copy.ApplicationProperties["n"]);
        Assert.Null(copy.DeadLetterReason);
    }

    [Fact]
    public async Task A_removal_review_is_bound_to_its_owner_scope_and_exact_sequences()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader());
        using var owner = await SessionAsync(server.Endpoint);
        using var other = await SessionAsync(server.Endpoint);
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
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader());
        using var owner = await SessionAsync(server.Endpoint);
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
        await using var adminServer = await QueueAdministrationServer.StartAsync(store);
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader(), store);
        using var http = await SessionAsync(server.Endpoint);
        var admin = new ServiceBusAdministrationClient(Connection(adminServer.Port));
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
        await receiver.DeadLetterMessageAsync(copy, "Test");
        var subs = await http.GetFromJsonAsync<JsonElement>(
            $"entities?kind=Subscription&topic=products&topicInstanceId={destination.GetProperty("instanceId")}");
        var entity = subs.GetProperty("items")[0].GetProperty("id");
        var selection = new { entity, subqueue = "DeadLetter", sequenceNumbers = new[] { "1" } };
        using var plan = await http.PostAsJsonAsync("preview-redrive", selection);
        var review = await plan.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal(1, review.GetProperty("items")[0].GetProperty("copies").GetProperty("products/Subscriptions/local").GetInt32());
        var current = await http.GetFromJsonAsync<JsonElement>("rules?topic=products&subscription=local");
        using var updated = await http.PutAsJsonAsync("rule", edit with
        {
            version = current.GetProperty("version"),
            rule = rule with { sqlFilter = "region = 'east'" }
        });
        updated.EnsureSuccessStatusCode();
        using var recovered = await http.PostAsJsonAsync("redrive-batch", new
        {
            entity,
            selection.subqueue,
            reviewId = review.GetProperty("reviewId"),
            confirmation = "local"
        });
        Assert.Equal("Skipped", (await recovered.Content.ReadFromJsonAsync<JsonElement>())[0].GetProperty("outcome").GetString());
        using var retry = await http.PostAsJsonAsync("preview-redrive", selection);
        var item = (await retry.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("items")[0];
        Assert.Equal("No matching subscription", item.GetProperty("exclusion").GetString());
        await using var dead = client.CreateReceiver("products", "local", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        Assert.Equal(copy.MessageId, (await dead.PeekMessageAsync()).MessageId);
    }

    [Fact]
    public async Task A_handle_is_bound_to_the_proven_interaction_that_received_it()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader());
        using var owner = await SessionAsync(server.Endpoint);
        using var other = await SessionAsync(server.Endpoint);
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
