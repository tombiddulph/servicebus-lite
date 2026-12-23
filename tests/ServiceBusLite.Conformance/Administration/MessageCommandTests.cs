using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

[Collection("explorer-host")]
public sealed class MessageCommandTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Only_proven_commands_can_publish_or_cancel(bool sqlite)
    {
        var work = Directory.CreateTempSubdirectory("sbl-commands-");
        try
        {
            using var store = new QueueMetadataStore(sqlite ? Path.Combine(work.FullName, "test.db") : null);
            store.SeedQueues(Broker.Configuration.ConfigJsonParser.Parse(
                await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json"))), Assert.Fail);
            using var reservation = new TcpListener(IPAddress.Loopback, 0);
            reservation.Start();
            var port = ((IPEndPoint)reservation.LocalEndpoint).Port;
            using var host = new AmqpHost(port, store);
            var reader = host.CreateManagementReader();
            reservation.Stop();
            host.Start();
            await using var server = await ExplorerHostFixture.StartAsync(reader, store);
            var address = new Uri(server.Endpoint, "/$explorer/api/v1/");
            using var http = new HttpClient { BaseAddress = address };
            var origin = address.GetLeftPart(UriPartial.Authority);
            var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
            var target = new { kind = "Queue", queue.Name, queue.InstanceId };
            var json = JsonSerializer.Serialize(new
            {
                destination = target,
                body = "AP8=",
                applicationProperties = new { order = new { type = "int", value = "102" } }
            });
            Task<HttpResponseMessage> Send(string body, string type = "application/json") =>
                http.PostAsync("send", new StringContent(body, Encoding.UTF8, type));

            Assert.Equal(HttpStatusCode.Forbidden, (await Send(json)).StatusCode);
            http.DefaultRequestHeaders.Add("Origin", origin);
            Assert.Equal(HttpStatusCode.Forbidden, (await Send(json)).StatusCode);
            using var bootstrap = await http.GetAsync("antiforgery");
            Assert.True(bootstrap.Headers.CacheControl?.NoStore);
            var token = (await bootstrap.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("requestToken").GetString();
            using var other = new HttpClient { BaseAddress = address };
            other.DefaultRequestHeaders.Add("Origin", origin);
            other.DefaultRequestHeaders.Add("RequestVerificationToken", token);
            Assert.Equal(HttpStatusCode.Forbidden,
                (await other.PostAsync("send", new StringContent(json, Encoding.UTF8, "application/json"))).StatusCode);
            http.DefaultRequestHeaders.Add("RequestVerificationToken", token);
            http.DefaultRequestHeaders.Remove("Origin");
            http.DefaultRequestHeaders.Add("Origin", "http://localhost:1");
            Assert.Equal(HttpStatusCode.Forbidden, (await Send(json)).StatusCode);
            http.DefaultRequestHeaders.Remove("Origin");
            http.DefaultRequestHeaders.Add("Origin", origin);
            Assert.Equal(HttpStatusCode.UnsupportedMediaType, (await Send(json, "text/plain")).StatusCode);
            Assert.Equal(HttpStatusCode.RequestEntityTooLarge, (await Send(new string(' ', 256 * 1024 + 1))).StatusCode);
            foreach (var invalid in new[] { "null", "{}", """{"destination":null,"body":""}""",
                json.Replace("AP8=", "invalid-marker"), json.Replace("Queue", "Subscription"),
                json.Replace("\"kind\":\"Queue\"", "\"kind\":0"),
                json.Replace("\"body\":", "\"body\":\"\",\"body\":") })
            {
                using var rejected = await Send(invalid);
                Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);
                Assert.DoesNotContain("invalid-marker", await rejected.Content.ReadAsStringAsync());
                Assert.True(rejected.Headers.CacheControl?.NoStore);
            }
            using var stale = await Send(json.Replace(queue.InstanceId.ToString(), Guid.NewGuid().ToString()));
            Assert.Equal(HttpStatusCode.Conflict, stale.StatusCode);
            Assert.Empty((await reader.ListMessagesAsync(new(queue), default)).Items);

            using var scheduled = await http.PostAsJsonAsync("send",
                new { destination = target, body = "AQ==", scheduledFor = DateTimeOffset.UtcNow.AddDays(1) });
            scheduled.EnsureSuccessStatusCode();
            var sequence = (await scheduled.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("sequenceNumber").GetString();
            var key = new { entity = target, subqueue = "Main", sequenceNumber = sequence };
            using var declined = await http.PostAsJsonAsync("cancel-scheduled", new { key, confirm = false });
            Assert.Equal(HttpStatusCode.BadRequest, declined.StatusCode);
            Assert.Equal(1, (await reader.GetCountsAsync(queue, default)).Scheduled);
            using var confirmed = await http.PostAsJsonAsync("cancel-scheduled", new { key, confirm = true });
            Assert.Equal(HttpStatusCode.NoContent, confirmed.StatusCode);
            Assert.Equal(0, (await reader.GetCountsAsync(queue, default)).Scheduled);

            using var sent = await Send(json);
            sent.EnsureSuccessStatusCode();
            await using var sdk = new ServiceBusClient($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
            await using var receiver = sdk.CreateReceiver("orders");
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(message);
            Assert.Equal(new byte[] { 0, 255 }, message.Body.ToArray());
            Assert.Equal(102, message.ApplicationProperties["order"]);
            await receiver.CompleteMessageAsync(message);
            Assert.Empty((await reader.ListMessagesAsync(new(queue), default)).Items);
        }
        finally
        {
            work.Delete(recursive: true);
        }
    }
}
