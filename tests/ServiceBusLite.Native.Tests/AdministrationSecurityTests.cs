using System.Net;
using ServiceBusLite.Administration;
using ServiceBusLite.Native.Administration;
using Xunit;

namespace ServiceBusLite.Native.Tests;

[Collection("administration")]
public sealed class AdministrationSecurityTests
{
    private const string QueueXml =
        """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" />""";

    [Fact]
    public async Task Disabled_explorer_routes_return_404_with_security_headers_and_do_not_shadow_atom()
    {
        using var store = new QueueMetadataStore();
        store.TryAdd(new QueueMetadata("explorer", QueueXml));
        await using var server = await NativeAdministrationServer.StartAsync(store, isReady: () => true);
        using var http = AdministrationTestSupport.Client(server);

        foreach (string path in new[]
                 {
                     "/$explorer",
                     "/$explorer/",
                     "/$explorer/api/v1/namespace",
                     "/$explorer/api/v1/entities?kind=Queue",
                     "/$explorer/_blazor/initializers"
                 })
        {
            using var response = await http.GetAsync(path);
            Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
            Assert.True(response.Headers.CacheControl?.NoStore);
            Assert.Equal("nosniff", response.Headers.GetValues("X-Content-Type-Options").Single());
            Assert.Equal("DENY", response.Headers.GetValues("X-Frame-Options").Single());
            Assert.Contains("frame-ancestors 'none'",
                response.Headers.GetValues("Content-Security-Policy").Single(), StringComparison.Ordinal);
        }

        using (var send = await http.PostAsync("/$explorer/api/v1/send", new StringContent("{}")))
        {
            Assert.Equal(HttpStatusCode.NotFound, send.StatusCode);
        }

        using (var atom = await http.GetAsync("/explorer"))
        {
            Assert.Equal(HttpStatusCode.OK, atom.StatusCode);
            Assert.Equal("application/atom+xml", atom.Content.Headers.ContentType?.MediaType);
            Assert.Contains("explorer", await atom.Content.ReadAsStringAsync(), StringComparison.Ordinal);
        }

        Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/health")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/_framework/blazor.web.js")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/api/v1/namespace")).StatusCode);
    }

    [Fact]
    public async Task Authority_origin_and_browser_write_checks_match_the_administration_boundary()
    {
        using var store = new QueueMetadataStore();
        await using var server = await NativeAdministrationServer.StartAsync(store, isReady: () => true);
        using var http = AdministrationTestSupport.Client(server);
        string origin = server.Endpoint.GetLeftPart(UriPartial.Authority);

        foreach (string authority in new[]
                 {
                     "localhost:1",
                     $"localhost.:{server.Port}",
                     $"127.1:{server.Port}",
                     $"bad.invalid:{server.Port}"
                 })
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, "/$Resources/queues");
            request.Headers.Host = authority;
            request.Headers.Add("X-Forwarded-Host", server.Endpoint.Authority);
            using var response = await http.SendAsync(request);
            Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        }

        using (var escaped = new HttpRequestMessage(HttpMethod.Delete, "/$explorer%2fapi"))
        {
            Assert.Equal(HttpStatusCode.BadRequest, (await http.SendAsync(escaped)).StatusCode);
        }

        using (var doubleEncoded = new HttpRequestMessage(HttpMethod.Get, "/%2524explorer/"))
        {
            Assert.Equal(HttpStatusCode.BadRequest, (await http.SendAsync(doubleEncoded)).StatusCode);
        }

        using (var doubleSlash = new HttpRequestMessage(HttpMethod.Get, "/orders//Subscriptions"))
        {
            Assert.Equal(HttpStatusCode.BadRequest, (await http.SendAsync(doubleSlash)).StatusCode);
        }

        using (var sameOriginRead = new HttpRequestMessage(HttpMethod.Get, "/$Resources/queues"))
        {
            sameOriginRead.Headers.Add("Origin", origin);
            Assert.Equal(HttpStatusCode.OK, (await http.SendAsync(sameOriginRead)).StatusCode);
        }

        foreach (string originValue in new[] { "null", "http://127.0.0.1:1", $"https://{server.Endpoint.Authority}" })
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, "/$Resources/queues");
            request.Headers.Add("Origin", originValue);
            Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(request)).StatusCode);
        }

        using (var duplicateOrigin = new HttpRequestMessage(HttpMethod.Get, "/$Resources/queues"))
        {
            duplicateOrigin.Headers.TryAddWithoutValidation("Origin", [origin, origin]);
            Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(duplicateOrigin)).StatusCode);
        }

        using (var headerlessWrite = await AdministrationTestSupport.PutAtomAsync(
            http, "blocked", AdministrationTestSupport.QueueEntry()))
        {
            Assert.Equal(HttpStatusCode.OK, headerlessWrite.StatusCode);
        }

        await http.DeleteAsync("blocked");
        foreach ((string method, string path) in new[]
                 {
                     ("PUT", "/blocked"),
                     ("PUT", "/blocked2"),
                     ("DELETE", "/blocked")
                 })
        {
            using var request = new HttpRequestMessage(new HttpMethod(method), path);
            if (method == "PUT")
            {
                request.Content = new StringContent(AdministrationTestSupport.QueueEntry());
            }

            request.Headers.Add("Origin", origin);
            Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(request)).StatusCode);
        }

        Assert.Null(store.Get("blocked"));
        Assert.Null(store.Get("blocked2"));
        foreach (string header in new[] { "Sec-Fetch-Site", "Sec-Fetch-Mode" })
        {
            using var request = new HttpRequestMessage(HttpMethod.Put, "/blocked")
            {
                Content = new StringContent(AdministrationTestSupport.QueueEntry())
            };
            request.Headers.Add(header, "cross-site");
            Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(request)).StatusCode);
        }

        Assert.Null(store.Get("blocked"));
        using (var sdkWrite = await AdministrationTestSupport.PutAtomAsync(
            http, "sdk-created", AdministrationTestSupport.QueueEntry()))
        {
            Assert.Equal(HttpStatusCode.OK, sdkWrite.StatusCode);
        }

        Assert.NotNull(store.Get("sdk-created"));
    }

    [Fact]
    public async Task Sdk_alias_is_mapped_only_for_non_browser_requests_on_ws_bind()
    {
        using var store = new QueueMetadataStore();
        await using var server = await NativeAdministrationServer.StartAsync(
            store, isReady: () => true, listenOnAllInterfaces: true, adminAlias: "messaging");
        using var http = new HttpClient { BaseAddress = new($"http://127.0.0.1:{server.Port}") };
        string aliasHost = $"messaging:{server.Port}";

        using (var health = new HttpRequestMessage(HttpMethod.Get, "/health"))
        {
            health.Headers.Host = aliasHost;
            using var response = await http.SendAsync(health);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        using (var get = new HttpRequestMessage(HttpMethod.Get, "/$Resources/queues"))
        {
            get.Headers.Host = aliasHost;
            using var response = await http.SendAsync(get);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        using (var put = new HttpRequestMessage(HttpMethod.Put, "/aliased")
        {
            Content = new StringContent(AdministrationTestSupport.QueueEntry())
        })
        {
            put.Headers.Host = aliasHost;
            using var response = await http.SendAsync(put);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        Assert.NotNull(store.Get("aliased"));
        using (var delete = new HttpRequestMessage(HttpMethod.Delete, "/aliased"))
        {
            delete.Headers.Host = aliasHost;
            using var response = await http.SendAsync(delete);
            Assert.Equal(HttpStatusCode.NoContent, response.StatusCode);
        }

        foreach (HttpRequestMessage request in new[]
                 {
                     CreateAliasRequest(HttpMethod.Get, "/$Resources/queues", headers: [("Origin", "http://messaging:1")]),
                     CreateAliasRequest(HttpMethod.Put, "/aliased", headers: [("Sec-Fetch-Site", "same-origin")]),
                     CreateAliasRequest(HttpMethod.Get, "/$explorer/", headers: [])
                 })
        {
            using (request)
            {
                request.Headers.Host = aliasHost;
                Assert.Equal(HttpStatusCode.BadRequest, (await http.SendAsync(request)).StatusCode);
            }
        }

        Assert.Null(store.Get("aliased"));
    }

    [Fact]
    public async Task Mapped_ports_accept_external_authority_and_origin_for_sdk_reads()
    {
        using var store = new QueueMetadataStore();
        await using var server = await NativeAdministrationServer.StartAsync(
            store, isReady: () => true, listenOnAllInterfaces: true);
        using var http = new HttpClient { BaseAddress = new($"http://127.0.0.1:{server.Port}") };
        const string externalHost = "127.0.0.1:15300";
        const string externalOrigin = "http://127.0.0.1:15300";

        using (var get = new HttpRequestMessage(HttpMethod.Get, "/$Resources/queues"))
        {
            get.Headers.Host = externalHost;
            get.Headers.Add("Origin", externalOrigin);
            using var response = await http.SendAsync(get);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        using (var foreignOrigin = new HttpRequestMessage(HttpMethod.Get, "/$Resources/queues"))
        {
            foreignOrigin.Headers.Host = externalHost;
            foreignOrigin.Headers.Add("Origin", externalOrigin.Replace("15300", "15301", StringComparison.Ordinal));
            using var response = await http.SendAsync(foreignOrigin);
            Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        }

        using (var write = new HttpRequestMessage(HttpMethod.Put, "/mapped")
        {
            Content = new StringContent(AdministrationTestSupport.QueueEntry())
        })
        {
            write.Headers.Host = externalHost;
            using var response = await http.SendAsync(write);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        }

        Assert.NotNull(store.Get("mapped"));
    }

    private static HttpRequestMessage CreateAliasRequest(
        HttpMethod method,
        string path,
        (string Name, string Value)[] headers)
    {
        var request = new HttpRequestMessage(method, path);
        if (method == HttpMethod.Put)
        {
            request.Content = new StringContent(AdministrationTestSupport.QueueEntry());
        }

        foreach ((string name, string value) in headers)
        {
            request.Headers.Add(name, value);
        }

        return request;
    }
}
