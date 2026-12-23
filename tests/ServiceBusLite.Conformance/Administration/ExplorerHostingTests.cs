using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text.Json;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Explorer.Host;
using Xunit;

namespace ServiceBusLite.Conformance.Administration;

[Collection("explorer-host")]
public sealed class ExplorerHostingTests
{
    private const string Root = "/$explorer/";
    private const string Hub = Root + "_blazor";
    private const string Negotiate = Hub + "/negotiate?negotiateVersion=1";
    private const string Styles = Root + "_content/ServiceBusLite.Explorer/explorer.css";
    private const string Script = Root + "_framework/blazor.web.js";

    [Theory]
    [InlineData("http://localhost:15401", true)]
    [InlineData("http://127.0.0.1:15401", true)]
    [InlineData("http://127.1:15401", false)]
    [InlineData("http://localhost:0", false)]
    [InlineData("http://localhost:15401/", false)]
    [InlineData("http://localhost:15401@bad.invalid", false)]
    [InlineData("http://*:5300", false)]
    [InlineData("https://localhost:15401", false)]
    [InlineData("http://messaging:5300", false)]
    public void Only_literal_loopback_origins_can_be_pinned(string origin, bool valid) =>
        Assert.Equal(valid, ExplorerHosting.ValidOrigin(origin));

    [Fact]
    public async Task Pinned_browser_port_cannot_be_swapped_with_a_sibling_resource()
    {
        using var broker = new AmqpHost(FreePort());
        broker.Start();
        await using var server = await ExplorerHostFixture.StartAsync(
            broker.CreateManagementReader(), hostOptions: new ExplorerHostOptions
            {
                Port = 0,
                MappedPorts = true,
                AdminAlias = "messaging",
                UiOrigin = "http://localhost:15401"
            });
        using var http = new HttpClient { BaseAddress = new($"http://127.0.0.1:{server.Port}") };
        foreach (var host in new[] { "localhost:15401", "localhost:15402", "127.0.0.1:15401", $"messaging:{server.Port}" })
        {
            http.DefaultRequestHeaders.Host = host;
            foreach (var path in new[] { Root, Styles, Negotiate })
            {
                using var request = new HttpRequestMessage(path == Negotiate ? HttpMethod.Post : HttpMethod.Get, path);
                request.Headers.Add("Origin", $"http://{host}");
                request.Headers.Add("X-Forwarded-Host", "localhost:15401");
                using var response = await http.SendAsync(request);
                Assert.Equal(host == "localhost:15401" ? HttpStatusCode.OK : HttpStatusCode.BadRequest, response.StatusCode);
            }
            Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/health")).StatusCode);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Explorer_is_optional_and_never_shadows_Atom(bool enabled)
    {
        using var broker = new AmqpHost(FreePort());
        broker.Start();
        await using var admin = await QueueAdministrationServer.StartAsync(broker.Store, isReady: () => true);
        if (enabled)
        {
            await using var explorer = await ExplorerHostFixture.StartAsync(broker.CreateManagementReader(), broker.Store);
            await AssertExplorerSurfaceAsync(explorer.Endpoint, enabled: true);
        }
        else
        {
            await using var disabled = await ExplorerHostFixture.StartDisabledAsync();
            await AssertExplorerSurfaceAsync(disabled.Endpoint, enabled: false);
        }

        using var http = new HttpClient { BaseAddress = admin.Endpoint };
        var sdk = new ServiceBusAdministrationClient(
            $"Endpoint=sb://127.0.0.1:{admin.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusAdministrationClientOptions { Retry = { MaxRetries = 0 } });
        await sdk.CreateQueueAsync("explorer");
        Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/health")).StatusCode);
        Assert.Equal("application/atom+xml", (await http.GetAsync("/explorer")).Content.Headers.ContentType?.MediaType);
        Assert.Equal(HttpStatusCode.MethodNotAllowed, (await http.PostAsync("/_blazor/negotiate", null)).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/_framework/blazor.web.js")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync(Root + "api/v1/missing")).StatusCode);

        foreach (var header in new[] { "Origin", "Sec-Fetch-Site" })
        {
            using var delete = new HttpRequestMessage(HttpMethod.Delete, "/explorer");
            delete.Headers.Add(header, header == "Origin" ? "http://localhost" : "cross-site");
            Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(delete)).StatusCode);
        }
        using var rebound = new HttpRequestMessage(HttpMethod.Get, "/$Resources/queues");
        rebound.Headers.Host = $"localhost.example.invalid:{admin.Port}";
        Assert.Equal(HttpStatusCode.BadRequest, (await http.SendAsync(rebound)).StatusCode);
        Assert.Equal("explorer", (await sdk.GetQueueAsync("explorer")).Value.Name);
        await sdk.DeleteQueueAsync("explorer");

        static async Task AssertExplorerSurfaceAsync(Uri endpoint, bool enabled)
        {
            using var http = new HttpClient { BaseAddress = endpoint };
            foreach (var path in new[] { Root, Root + "connection", Styles, Script, Hub + "/initializers" })
            {
                using var response = await http.GetAsync(path);
                Assert.Equal(enabled ? HttpStatusCode.OK : HttpStatusCode.NotFound, response.StatusCode);
                if (!enabled)
                {
                    continue;
                }

                Assert.True(response.Headers.CacheControl?.NoStore);
                Assert.Equal("DENY", response.Headers.GetValues("X-Frame-Options").Single());
                Assert.Contains("frame-ancestors 'none'", response.Headers.GetValues("Content-Security-Policy").Single());
                if (path == Root)
                {
                    var html = await response.Content.ReadAsStringAsync();
                    Assert.Contains("<base href=\"/$explorer/\"", html);
                    Assert.Contains("in-memory", html);
                }
            }
            if (!enabled)
            {
                Assert.Equal(HttpStatusCode.NotFound, (await http.PostAsync(Negotiate, null)).StatusCode);
            }
        }
    }

    [Fact]
    public async Task Authority_and_origin_are_checked_before_routing_or_upgrading()
    {
        using var broker = new AmqpHost(FreePort());
        await using var server = await ExplorerHostFixture.StartAsync(broker.CreateManagementReader());
        using var http = new HttpClient { BaseAddress = server.Endpoint };
        var origin = server.Endpoint.GetLeftPart(UriPartial.Authority);
        foreach (var authority in new[] { "localhost:1", $"localhost.:{server.Port}", $"127.1:{server.Port}", $"bad.invalid:{server.Port}" })
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, Styles);
            request.Headers.Host = authority;
            request.Headers.Add("Origin", $"http://{authority}");
            request.Headers.Add("X-Forwarded-Host", server.Endpoint.Authority);
            Assert.Equal(HttpStatusCode.BadRequest, (await http.SendAsync(request)).StatusCode);
        }
        Assert.Equal(HttpStatusCode.BadRequest, (await http.DeleteAsync("/$explorer%2fapi")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await http.GetAsync("/%2524explorer/")).StatusCode);
        using var escaped = new HttpRequestMessage(HttpMethod.Get, "/%24ExPlOrEr/connection");
        escaped.Headers.Add("Origin", "http://bad.invalid");
        Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(escaped)).StatusCode);

        foreach (var invalid in new[] { null, "null", "http://127.0.0.1:1", $"https://{server.Endpoint.Authority}", $"http://localhost:{server.Port}" })
        {
            using var request = new HttpRequestMessage(HttpMethod.Post, Negotiate);
            if (invalid is not null)
            {
                request.Headers.Add("Origin", invalid);
            }

            Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(request)).StatusCode);
        }

        http.DefaultRequestHeaders.Add("Origin", origin);
        using var negotiation = await http.PostAsync(Negotiate, null);
        negotiation.EnsureSuccessStatusCode();
        Assert.True(negotiation.Headers.CacheControl?.NoStore);
        using var payload = JsonDocument.Parse(await negotiation.Content.ReadAsStringAsync());
        var token = payload.RootElement.GetProperty("connectionToken").GetString()!;
        var uri = new Uri($"ws://{server.Endpoint.Authority}{Hub}?id={Uri.EscapeDataString(token)}");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        foreach (var invalid in new[] { null, "http://bad.invalid" })
        {
            using var rejected = new ClientWebSocket();
            rejected.Options.CollectHttpResponseDetails = true;
            if (invalid is not null)
            {
                rejected.Options.SetRequestHeader("Origin", invalid);
            }

            await Assert.ThrowsAsync<WebSocketException>(() => rejected.ConnectAsync(uri, timeout.Token));
            Assert.Equal(HttpStatusCode.Forbidden, rejected.HttpStatusCode);
        }
        using var socket = new ClientWebSocket();
        socket.Options.SetRequestHeader("Origin", origin);
        await socket.ConnectAsync(uri, timeout.Token);
        await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, null, timeout.Token);
        Assert.Equal(WebSocketState.Closed, socket.State);
    }

    private static int FreePort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }
}
