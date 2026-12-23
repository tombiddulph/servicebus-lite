using System.Net;
using System.Text.Json;
using ServiceBusLite.Administration;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

public sealed class ManagementApiTests
{
    private const string Api = "/$explorer/api/v1/";
    private const string Id = "10000000-0000-0000-0000-000000000001";
    private const string Queue = "kind=Queue&name=orders&instanceId=" + Id;
    private const string Main = Queue + "&subqueue=Main";
    private const long Sequence = 9_007_199_254_740_993;

    [Fact]
    public async Task Reads_preserve_query_identity_and_sequence_precision()
    {
        var reader = new Reader();
        await using var server = await QueueAdministrationServer.StartAsync(reader: reader);
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        var broker = await http.GetFromJsonAsync<JsonElement>("/$ExPlOrEr/API/v1/namespace");
        Assert.True(broker.GetProperty("ready").GetBoolean());

        var page = await http.GetFromJsonAsync<JsonElement>(Api +
            $"entities?kind=subscription&topic=events&topicInstanceId={Id}&limit=1&search=we&continuation=a%2Bb");
        Assert.Equal(new EntityQuery(EntityKind.Subscription, new(EntityKind.Topic, "events", Guid.Parse(Id)),
            "we", "a+b", 1), reader.Entities);
        Assert.Equal("west", page.GetProperty("items")[0].GetProperty("id").GetProperty("name").GetString());
        Assert.Equal("next", page.GetProperty("continuation").GetString());

        var counts = await http.GetFromJsonAsync<MessageCounts>(Api + "counts?" + Queue);
        Assert.Equal(1, counts?.Active);
        Assert.Equal(new EntityId(EntityKind.Queue, "orders", Guid.Parse(Id)), reader.Counted);
        var messages = await http.GetFromJsonAsync<JsonElement>(Api +
            $"messages?{Main}&fromSequence={Sequence}&limit=1&state=aCtIvE");
        Assert.Equal(new MessageQuery(reader.Counted!, Subqueue.Main, DeliveryState.Active, Sequence, 1), reader.Messages);
        Assert.Equal("9007199254740994", messages.GetProperty("nextSequence").GetString());
        var row = messages.GetProperty("items")[0];
        Assert.False(row.TryGetProperty("body", out _));
        Assert.Equal("Active", row.GetProperty("state").GetString());
        Assert.Equal("9007199254740993", row.GetProperty("key").GetProperty("sequenceNumber").GetString());

        var detail = await http.GetFromJsonAsync<JsonElement>(Api + $"message?{Main}&sequenceNumber={Sequence}");
        Assert.Equal(reader.Body, detail.GetProperty("body").GetBytesFromBase64());
        Assert.Equal("Queue", detail.GetProperty("summary").GetProperty("key").GetProperty("entity").GetProperty("kind").GetString());
        using var missing = await http.GetAsync(Api + $"message?{Main}&sequenceNumber={Sequence - 1}");
        await AssertError(missing, HttpStatusCode.NotFound, "NotFound");
    }

    [Fact]
    public async Task Download_uses_exact_key_and_fixed_attachment_metadata_and_bounds_both_encodings()
    {
        var reader = new Reader { Body = new byte[256 * 1024] };
        await using var server = await QueueAdministrationServer.StartAsync(reader: reader);
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        const string query = $"?kind=Subscription&name=west&topic=events&instanceId={Id}&subqueue=DeadLetter&sequenceNumber=1";
        using var response = await http.GetAsync(Api + "body" + query);
        response.EnsureSuccessStatusCode();
        Assert.Equal(new MessageKey(new(EntityKind.Subscription, "west", Guid.Parse(Id), "events"), Subqueue.DeadLetter, 1), reader.Key);
        Assert.True(response.Headers.CacheControl?.NoStore);
        Assert.Equal("nosniff", response.Headers.GetValues("X-Content-Type-Options").Single());
        Assert.Equal("application/octet-stream", response.Content.Headers.ContentType?.MediaType);
        Assert.Equal("attachment", response.Content.Headers.ContentDisposition?.DispositionType);
        Assert.Equal("message.bin", response.Content.Headers.ContentDisposition?.FileName);
        Assert.Equal(reader.Body, await response.Content.ReadAsByteArrayAsync());

        reader.Body = new byte[256 * 1024 + 1];
        foreach (var route in new[] { "body", "message" })
        {
            using var oversized = await http.GetAsync(Api + route + query);
            await AssertError(oversized, HttpStatusCode.RequestEntityTooLarge, "PayloadTooLarge");
        }
    }

    [Fact]
    public async Task Rejects_ambiguous_or_unsupported_queries_before_dispatch()
    {
        var reader = new Reader();
        await using var server = await QueueAdministrationServer.StartAsync(reader: reader);
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        foreach (var path in new[]
        {
            "entities?kind=Queue&topic=events", "entities?kind=Subscription&topic=events", "entities?kind=Topic&limit=101",
            "entities?kind=0", "entities?kind=Queue,Topic", "counts?kind=Queue&name=orders", "counts?" + Queue + "&topic=",
            $"counts?kind=Subscription&name=west&instanceId={Id}", $"messages?kind=Topic&name=events&instanceId={Id}&subqueue=DeadLetter",
            $"messages?{Main}&state=Unknown", $"messages?{Main}&subQueue=DeadLetter", $"messages?{Main}&limit=0",
            $"messages?{Main}&fromSequence=-1", $"message?{Main}&sequenceNumber=0", $"body?{Main}&sequenceNumber=9223372036854775808",
            $"body?{Main}&sequenceNumber=1&limit=10"
        })
        {
            using var response = await http.GetAsync(Api + path);
            await AssertError(response, HttpStatusCode.BadRequest, "InvalidRequest");
        }
        Assert.Null(reader.Entities);
        Assert.Null(reader.Messages);
        Assert.Null(reader.Counted);
        Assert.Null(reader.Key);
    }

    [Fact]
    public async Task Boundary_guards_bootstrap_and_reads_and_disables_both_with_Explorer()
    {
        await using var disabled = await QueueAdministrationServer.StartAsync();
        await using var server = await QueueAdministrationServer.StartAsync(reader: new Reader());
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        foreach (var path in new[] { "namespace", "antiforgery" })
        {
            using var off = await http.GetAsync(new Uri(disabled.Endpoint, Api + path));
            Assert.Equal(HttpStatusCode.NotFound, off.StatusCode);
            using var request = new HttpRequestMessage(HttpMethod.Get, Api + path);
            request.Headers.Add("Origin", "http://foreign.invalid");
            using var denied = await http.SendAsync(request);
            Assert.Equal(HttpStatusCode.Forbidden, denied.StatusCode);
            Assert.False(denied.Headers.Contains("Set-Cookie"));
        }
        using var bootstrap = await http.GetAsync(Api + "antiforgery");
        Assert.True(bootstrap.Headers.CacheControl?.NoStore);
        Assert.True(bootstrap.Headers.Contains("Set-Cookie"));
        var token = await bootstrap.Content.ReadFromJsonAsync<JsonElement>();
        Assert.NotEmpty(token.GetProperty("requestToken").GetString()!);
        using var body = new HttpRequestMessage(HttpMethod.Get, Api + "namespace") { Content = new ByteArrayContent(new byte[262145]) };
        using var rejected = await http.SendAsync(body);
        await AssertError(rejected, HttpStatusCode.RequestEntityTooLarge, "RequestTooLarge");
    }

    [Fact]
    public async Task Reader_failures_have_stable_codes_without_exception_details()
    {
        var reader = new Reader();
        await using var server = await QueueAdministrationServer.StartAsync(reader: reader);
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        foreach (var error in new[] { ManagementError.StaleTarget, ManagementError.Busy, ManagementError.Unavailable })
        {
            reader.Failure = new ManagementException(error, "private storage path");
            using var response = await http.GetAsync(Api + "namespace");
            await AssertError(response, error == ManagementError.StaleTarget ? HttpStatusCode.Conflict : HttpStatusCode.ServiceUnavailable, error.ToString());
        }
        reader.Failure = new IOException("private storage path");
        using var failed = await http.GetAsync(Api + "namespace");
        await AssertError(failed, HttpStatusCode.ServiceUnavailable, "Unavailable");
    }

    [Theory]
    [InlineData(true, HttpStatusCode.OK, """{"ready":true}""")]
    [InlineData(false, HttpStatusCode.ServiceUnavailable, """{"ready":false}""")]
    public async Task Health_keeps_the_ready_wire_shape_and_status(bool ready, HttpStatusCode status, string body)
    {
        await using var server = await QueueAdministrationServer.StartAsync(isReady: () => ready);
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        using var response = await http.GetAsync("/health");
        Assert.Equal(status, response.StatusCode);
        Assert.Equal(body, await response.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Disconnect_cancels_the_reader()
    {
        var reader = new Reader { Pending = new(TaskCreationOptions.RunContinuationsAsynchronously) };
        await using var server = await QueueAdministrationServer.StartAsync(reader: reader);
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        using var client = new CancellationTokenSource();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var request = http.GetAsync(Api + "namespace", client.Token);
        var aborted = await reader.Pending.Task.WaitAsync(timeout.Token);
        client.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Task.Delay(Timeout.Infinite, aborted).WaitAsync(timeout.Token));
        Assert.True(aborted.IsCancellationRequested);
    }

    private static async Task AssertError(HttpResponseMessage response, HttpStatusCode status, string code)
    {
        Assert.Equal(status, response.StatusCode);
        Assert.True(response.Headers.CacheControl?.NoStore);
        Assert.Equal(JsonSerializer.Serialize(new { code }), await response.Content.ReadAsStringAsync());
    }

    private sealed class Reader : IManagementReader
    {
        public EntityQuery? Entities;
        public EntityId? Counted;
        public MessageQuery? Messages;
        public MessageKey? Key;
        public byte[] Body = [0, 255, 1];
        public Exception? Failure;
        public TaskCompletionSource<CancellationToken>? Pending;

        public async Task<BrokerSummary> GetBrokerAsync(CancellationToken ct)
        {
            if (Failure != null)
            {
                throw Failure;
            }

            if (Pending != null)
            {
                Pending.SetResult(ct);
                await Task.Delay(Timeout.Infinite, ct);
            }
            return new(true, "test", "in-memory", DateTimeOffset.UnixEpoch);
        }

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken ct)
        {
            Entities = query;
            return Task.FromResult(new EntityPage([new(new(EntityKind.Subscription, "west", Guid.Parse(Id), "events"),
                true, false, false, true)], "next"));
        }

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken ct)
        {
            Counted = entity;
            return Task.FromResult(new MessageCounts(1, 0, 0, 0, 0, DateTimeOffset.UnixEpoch));
        }

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken ct)
        {
            Messages = query;
            return Task.FromResult(new MessagePage([Summary(new(query.Entity, query.Subqueue, Sequence))], Sequence + 1));
        }

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken ct)
        {
            Key = key;
            if (key.SequenceNumber is not Sequence and not 1)
            {
                throw new ManagementException(ManagementError.NotFound, "gone");
            }

            var properties = new Dictionary<string, PropertyValue>();
            return Task.FromResult(new MessageDetail(Summary(key), Body, properties, properties, properties));
        }

        private static MessageSummary Summary(MessageKey key) =>
            new(key, DeliveryState.Active, DateTimeOffset.UnixEpoch, 0, 128, "unsafe/filename", ContentType: "text/html");
    }
}
