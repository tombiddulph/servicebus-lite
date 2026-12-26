using System.Net;
using System.Net.Http.Json;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Management.Tests;
using Xunit;

namespace ServiceBusLite.Explorer.Host.Tests;

public sealed class FaultInjectionApiTests
{
    private const string Root = "/$explorer/";
    private const string Api = Root + "api/v1/";
    private static readonly ConditionalWeakTable<LocalManagementServer, string> ServerInstances = [];

    [Fact]
    public async Task Fault_rules_round_trip_through_json_api_with_browser_safety()
    {
        var services = new LocalTestServices();
        await using var server = await StartServerAsync(services);
        await using var host = await StartHostAsync(server);
        using var http = new HttpClient { BaseAddress = host.Endpoint };
        Assert.True(host.Capabilities.HasFlag(LocalManagementCapabilities.FaultInjection));

        string html = await http.GetStringAsync(Root);
        Assert.Contains("href=\"faults\"", html);
        using (var page = await http.GetAsync(Root + "faults"))
        {
            Assert.Equal(HttpStatusCode.OK, page.StatusCode);
            Assert.Contains("Fault injection", await page.Content.ReadAsStringAsync());
        }

        using (var initial = await http.GetAsync(Api + "faults"))
        {
            initial.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await initial.Content.ReadAsStringAsync());
            Assert.True(json.RootElement.GetProperty("enabled").GetBoolean());
            Assert.Equal(0, json.RootElement.GetProperty("rules").GetArrayLength());
        }

        var origin = host.Endpoint.GetLeftPart(UriPartial.Authority);
        using var noProof = new HttpClient { BaseAddress = host.Endpoint };
        noProof.DefaultRequestHeaders.Add("Origin", origin);
        using (var rejected = await noProof.PostAsJsonAsync(Api + "faults", new
        {
            entityPath = "orders",
            operation = "Send",
            type = "ServerBusy"
        }))
        {
            Assert.Equal(HttpStatusCode.Forbidden, rejected.StatusCode);
        }

        var (session, _) = await SessionAsync(host);
        using var sessionClient = session;
        using (var created = await sessionClient.PostAsJsonAsync(Api + "faults", new
        {
            id = "send-busy",
            entityPath = "Orders",
            operation = "Send",
            type = "ServerBusy",
            probability = 0.5,
            maxTriggers = 2
        }))
        {
            Assert.Equal(HttpStatusCode.Created, created.StatusCode);
            using var json = JsonDocument.Parse(await created.Content.ReadAsStringAsync());
            JsonElement rule = Assert.Single(json.RootElement.GetProperty("rules").EnumerateArray());
            Assert.Equal("send-busy", rule.GetProperty("id").GetString());
            Assert.Equal("orders", rule.GetProperty("entityPath").GetString());
            Assert.Equal("Send", rule.GetProperty("operation").GetString());
            Assert.Equal("ServerBusy", rule.GetProperty("type").GetString());
            Assert.Equal(0, rule.GetProperty("triggeredCount").GetInt32());
        }

        using (var activePage = await http.GetAsync(Root + "faults"))
        {
            activePage.EnsureSuccessStatusCode();
            string activeHtml = await activePage.Content.ReadAsStringAsync();
            Assert.Contains("Fault injection is active", activeHtml);
            Assert.Contains("Clear all faults", activeHtml);
            Assert.Contains("send-busy", activeHtml);
        }

        using (var invalid = await sessionClient.PostAsJsonAsync(Api + "faults", new
        {
            operation = "Send",
            type = "Latency",
            delayMilliseconds = 0
        }))
        {
            Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);
        }

        using (var removed = await sessionClient.DeleteAsync(Api + "faults/send-busy"))
        {
            removed.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await removed.Content.ReadAsStringAsync());
            Assert.Equal(0, json.RootElement.GetProperty("rules").GetArrayLength());
        }

        using (var missing = await sessionClient.DeleteAsync(Api + "faults/send-busy"))
        {
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        }

        await sessionClient.PostAsJsonAsync(Api + "faults", new
        {
            entityPath = "*",
            operation = "Any",
            type = "MessageLockLost",
            maxTriggers = 1
        });
        using (var notConfirmedRequest = new HttpRequestMessage(HttpMethod.Delete, Api + "faults")
        {
            Content = new StringContent("""{"confirm":false}""", Encoding.UTF8, "application/json")
        })
        using (var notConfirmed = await sessionClient.SendAsync(notConfirmedRequest))
        {
            Assert.Equal(HttpStatusCode.BadRequest, notConfirmed.StatusCode);
        }

        using (var clear = new HttpRequestMessage(HttpMethod.Delete, Api + "faults")
        {
            Content = new StringContent("""{"confirm":true}""", Encoding.UTF8, "application/json")
        })
        using (var cleared = await sessionClient.SendAsync(clear))
        {
            cleared.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await cleared.Content.ReadAsStringAsync());
            Assert.Equal(0, json.RootElement.GetProperty("rules").GetArrayLength());
        }
    }

    [Fact]
    public async Task Disabled_fault_capability_hides_ui_and_routes_fail_closed()
    {
        await using var server = await StartScopedServerAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Reader = new ManagementExamples()
        });
        Assert.False(server.Capabilities.HasFlag(LocalManagementCapabilities.FaultInjection));
        await using var host = await StartHostAsync(server);
        Assert.False(host.Capabilities.HasFlag(LocalManagementCapabilities.FaultInjection));
        using var http = new HttpClient { BaseAddress = host.Endpoint };
        string html = await http.GetStringAsync(Root);
        Assert.DoesNotContain("href=\"faults\"", html);
        using var get = await http.GetAsync(Api + "faults");
        Assert.Equal(HttpStatusCode.NotFound, get.StatusCode);

        var origin = host.Endpoint.GetLeftPart(UriPartial.Authority);
        using var mutation = new HttpRequestMessage(HttpMethod.Post, Api + "faults")
        {
            Content = JsonContent.Create(new { entityPath = "orders", operation = "Send", type = "ServerBusy" })
        };
        mutation.Headers.Add("Origin", origin);
        using var post = await http.SendAsync(mutation);
        Assert.Contains(post.StatusCode, new[] { HttpStatusCode.NotFound, HttpStatusCode.MethodNotAllowed });
    }

    private static async Task<(HttpClient Client, string Token)> SessionAsync(ExplorerHostServer host)
    {
        var client = new HttpClient { BaseAddress = host.Endpoint };
        client.DefaultRequestHeaders.Add("Origin", host.Endpoint.GetLeftPart(UriPartial.Authority));
        var bootstrap = await client.GetFromJsonAsync<JsonElement>(Api + "antiforgery");
        var token = bootstrap.GetProperty("requestToken").GetString()!;
        client.DefaultRequestHeaders.Add("RequestVerificationToken", token);
        return (client, token);
    }

    private static string NewInstance() => $"fi-{Guid.NewGuid():N}"[..16];

    private static async Task<LocalManagementServer> StartScopedServerAsync(LocalManagementServerOptions options)
    {
        var instance = options.Instance ?? NewInstance();
        var server = await LocalManagementServer.StartAsync(options with { Instance = instance });
        ServerInstances.Add(server, instance);
        return server;
    }

    private static Task<LocalManagementServer> StartServerAsync(LocalTestServices services) =>
        StartScopedServerAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Reader = services,
            MaxConcurrentRequests = 16,
            RequestTimeout = TimeSpan.FromSeconds(10)
        });

    private static Task<ExplorerHostServer> StartHostAsync(LocalManagementServer server) =>
        ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions
            {
                Instance = ServerInstances.TryGetValue(server, out var instance) ? instance : null,
                Capability = server.Capability,
                ConnectTimeout = TimeSpan.FromSeconds(2),
                RequestTimeout = TimeSpan.FromSeconds(10)
            }
        });
}
