using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

[Collection("explorer-host")]
public sealed class SnapshotWorkflowTests
{
    private const string Api = "/$explorer/api/v1/";
    private static readonly string[] SequenceTwo = ["2"];

    [Fact]
    public async Task Snapshot_restore_invalidates_handles_reviews_instance_ids_and_edit_versions()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        host.Start();
        await using var server = await ExplorerHostFixture.StartAsync(host.CreateManagementReader(), host.Store);
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        var origin = server.Endpoint.GetLeftPart(UriPartial.Authority);
        var antiforgery = await http.GetFromJsonAsync<JsonElement>(Api + "antiforgery");
        var token = antiforgery.GetProperty("requestToken").GetString()!;
        http.DefaultRequestHeaders.Add("Origin", origin);
        http.DefaultRequestHeaders.Add("RequestVerificationToken", token);

        await using var client = new ServiceBusClient(Connection(port),
            new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0 } });
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("one") { MessageId = "one" });
        await using var receiver = client.CreateReceiver("orders");
        var liveMessage = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(liveMessage);
        await receiver.CompleteMessageAsync(liveMessage);
        await sender.SendMessageAsync(new ServiceBusMessage("two") { MessageId = "two" });

        using (var saved = await http.PostAsJsonAsync(Api + "snapshots", new { name = "base" }))
        {
            Assert.Equal(HttpStatusCode.Created, saved.StatusCode);
            using var payload = JsonDocument.Parse(await saved.Content.ReadAsStringAsync());
            Assert.Equal("base", payload.RootElement.GetProperty("name").GetString());
            Assert.Equal(1, payload.RootElement.GetProperty("queueCount").GetInt32());
        }

        var entities = await http.GetFromJsonAsync<JsonElement>(Api + "entities?kind=Queue&search=orders&exactName=true");
        var oldEntity = entities.GetProperty("items")[0].GetProperty("id");
        var oldInstanceId = oldEntity.GetProperty("instanceId").GetString();
        var entity = await http.GetFromJsonAsync<JsonElement>(Api + "entity?kind=Queue&name=orders");
        var oldVersion = entity.GetProperty("version").GetString();

        using var preview = await http.PostAsJsonAsync(Api + "preview-removal",
            new { entity = oldEntity, subqueue = "Main", sequenceNumbers = SequenceTwo });
        preview.EnsureSuccessStatusCode();
        var reviewId = (await preview.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("reviewId").GetGuid();

        using var received = await http.PostAsJsonAsync(Api + "receive",
            new { entity = oldEntity, subqueue = "Main", maxMessages = 1 });
        received.EnsureSuccessStatusCode();
        var handle = (await received.Content.ReadFromJsonAsync<JsonElement>())
            .GetProperty("items")[0].GetProperty("handle").GetGuid();

        using (var restored = await http.PostAsJsonAsync(Api + "snapshots/restore",
            new { name = "base", confirmation = "base" }))
        {
            Assert.Equal(HttpStatusCode.NoContent, restored.StatusCode);
        }

        var newEntities = await http.GetFromJsonAsync<JsonElement>(Api + "entities?kind=Queue&search=orders&exactName=true");
        var newEntity = newEntities.GetProperty("items")[0].GetProperty("id");
        Assert.NotEqual(oldInstanceId, newEntity.GetProperty("instanceId").GetString());
        var newVersion = (await http.GetFromJsonAsync<JsonElement>(Api + "entity?kind=Queue&name=orders"))
            .GetProperty("version").GetString();
        Assert.NotEqual(oldVersion, newVersion);

        using (var settle = await http.PostAsJsonAsync(Api + "settle",
            new
            {
                entity = oldEntity,
                subqueue = "Main",
                handles = new[] { handle },
                action = "Complete"
            }))
        {
            settle.EnsureSuccessStatusCode();
            using var outcomes = JsonDocument.Parse(await settle.Content.ReadAsStringAsync());
            Assert.Equal("StaleTarget", outcomes.RootElement[0].GetProperty("outcome").GetString());
        }

        using (var remove = await http.PostAsJsonAsync(Api + "remove",
            new { entity = oldEntity, subqueue = "Main", reviewId, confirmation = "orders" }))
        {
            Assert.Equal(HttpStatusCode.Conflict, remove.StatusCode);
        }

        using (var staleUpdate = await http.PutAsJsonAsync(Api + "entity",
            new
            {
                target = new { kind = "Queue", name = "orders" },
                version = oldVersion,
                settings = new { maxDeliveryCount = 5 }
            }))
        {
            Assert.Equal(HttpStatusCode.Conflict, staleUpdate.StatusCode);
        }

        var counts = await http.GetFromJsonAsync<JsonElement>(Api +
            $"counts?kind=Queue&name=orders&instanceId={newEntity.GetProperty("instanceId").GetString()}");
        Assert.Equal(1, counts.GetProperty("active").GetInt32());
        Assert.Equal(0, counts.GetProperty("locked").GetInt32());

        using var refreshed = await http.PostAsJsonAsync(Api + "receive",
            new { entity = newEntity, subqueue = "Main", maxMessages = 1 });
        refreshed.EnsureSuccessStatusCode();
        var refreshedJson = await refreshed.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("two", refreshedJson.GetProperty("items")[0].GetProperty("message")
            .GetProperty("summary").GetProperty("messageId").GetString());
        var newHandle = refreshedJson.GetProperty("items")[0].GetProperty("handle").GetGuid();
        using var complete = await http.PostAsJsonAsync(Api + "settle",
            new
            {
                entity = newEntity,
                subqueue = "Main",
                handles = new[] { newHandle },
                action = "Complete"
            });
        complete.EnsureSuccessStatusCode();
        using var completed = JsonDocument.Parse(await complete.Content.ReadAsStringAsync());
        Assert.Equal("Succeeded", completed.RootElement[0].GetProperty("outcome").GetString());

        using var delete = new HttpRequestMessage(HttpMethod.Delete, Api + "snapshots")
        {
            Content = JsonContent.Create(new { name = "base" })
        };
        using (var deleted = await http.SendAsync(delete))
        {
            Assert.Equal(HttpStatusCode.NoContent, deleted.StatusCode);
        }

        var listed = await http.GetFromJsonAsync<JsonElement>(Api + "snapshots");
        Assert.Empty(listed.EnumerateArray());
    }

    private static string Connection(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static int FreePort()
    {
        using var listener = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
