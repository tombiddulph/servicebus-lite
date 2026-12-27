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

public sealed class ManualClockApiTests
{
    private const string Root = "/$explorer/";
    private const string Api = Root + "api/v1/";
    private static readonly ConditionalWeakTable<LocalManagementServer, string> ServerInstances = [];

    [Fact]
    public async Task Reconnected_explorer_reads_the_brokers_existing_manual_time()
    {
        var services = new LocalTestServices();
        await using var server = await StartServerAsync(services);
        await using (var first = await StartHostAsync(server))
        {
            using var client = await SessionAsync(first);
            using var response = await client.PostAsJsonAsync(
                Api + "clock/advance",
                new { elapsed = "00:05:00" }
            );
            response.EnsureSuccessStatusCode();
        }

        await using var reconnected = await StartHostAsync(server);
        using var http = new HttpClient { BaseAddress = reconnected.Endpoint };
        using var clock = await http.GetAsync(Api + "clock");
        clock.EnsureSuccessStatusCode();
        using var json = JsonDocument.Parse(await clock.Content.ReadAsStringAsync());
        Assert.Equal(
            ManagementExamples.Now.AddMinutes(5),
            json.RootElement.GetProperty("utcNow").GetDateTimeOffset()
        );
        Assert.Contains("Manual (test mode)", await http.GetStringAsync(Root));
    }

    [Fact]
    public async Task Manual_clock_round_trips_through_explorer_api_with_browser_safety()
    {
        var services = new LocalTestServices();
        await using var server = await StartServerAsync(services);
        await using var host = await StartHostAsync(server);
        using var http = new HttpClient { BaseAddress = host.Endpoint };
        Assert.True(host.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock));

        string html = await http.GetStringAsync(Root);
        Assert.Contains("Clock mode", html);
        Assert.Contains("Manual (test mode)", html);
        Assert.Contains("Manual broker clock", html);
        Assert.Contains("Advance clock", html);

        using (var ns = await http.GetAsync(Api + "namespace"))
        {
            ns.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await ns.Content.ReadAsStringAsync());
            Assert.Equal("Manual", json.RootElement.GetProperty("clockMode").GetString());
            Assert.Equal(ManagementExamples.Now, json.RootElement.GetProperty("brokerUtcNow").GetDateTimeOffset());
        }

        using (var clock = await http.GetAsync(Api + "clock"))
        {
            clock.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await clock.Content.ReadAsStringAsync());
            Assert.Equal("Manual", json.RootElement.GetProperty("mode").GetString());
            Assert.Equal(ManagementExamples.Now, json.RootElement.GetProperty("utcNow").GetDateTimeOffset());
        }

        var origin = host.Endpoint.GetLeftPart(UriPartial.Authority);
        using var noProof = new HttpClient { BaseAddress = host.Endpoint };
        noProof.DefaultRequestHeaders.Add("Origin", origin);
        using (var rejected = await noProof.PostAsJsonAsync(Api + "clock/advance", new { elapsed = "01:00:00" }))
        {
            Assert.Equal(HttpStatusCode.Forbidden, rejected.StatusCode);
        }

        using var sessionClient = await SessionAsync(host);
        foreach (string invalidElapsed in new[] { "00:00:00", "-00:05:00", "366.00:00:00" })
        {
            using var bad = await sessionClient.PostAsJsonAsync(Api + "clock/advance", new { elapsed = invalidElapsed });
            Assert.Equal(HttpStatusCode.BadRequest, bad.StatusCode);
        }

        using (var advanced = await sessionClient.PostAsJsonAsync(Api + "clock/advance", new { elapsed = "1.00:00:00" }))
        {
            advanced.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await advanced.Content.ReadAsStringAsync());
            Assert.Equal("Manual", json.RootElement.GetProperty("mode").GetString());
            Assert.Equal(ManagementExamples.Now.AddDays(1), json.RootElement.GetProperty("utcNow").GetDateTimeOffset());
        }

        using (var updatedNs = await http.GetAsync(Api + "namespace"))
        {
            updatedNs.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await updatedNs.Content.ReadAsStringAsync());
            Assert.Equal(ManagementExamples.Now.AddDays(1),
                json.RootElement.GetProperty("brokerUtcNow").GetDateTimeOffset());
        }
    }

    [Fact]
    public async Task System_clock_mode_hides_manual_control_and_routes_fail_closed()
    {
        await using var server = await StartScopedServerAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Reader = new ManagementExamples()
        });
        Assert.False(server.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock));
        await using var host = await StartHostAsync(server);
        Assert.False(host.Capabilities.HasFlag(LocalManagementCapabilities.ManualClock));
        using var http = new HttpClient { BaseAddress = host.Endpoint };

        string html = await http.GetStringAsync(Root);
        Assert.Contains("Clock mode", html);
        Assert.Contains("System", html);
        Assert.DoesNotContain("Manual broker clock", html);

        using (var ns = await http.GetAsync(Api + "namespace"))
        {
            ns.EnsureSuccessStatusCode();
            using var json = JsonDocument.Parse(await ns.Content.ReadAsStringAsync());
            Assert.Equal("System", json.RootElement.GetProperty("clockMode").GetString());
        }

        using var get = await http.GetAsync(Api + "clock");
        Assert.Equal(HttpStatusCode.NotFound, get.StatusCode);

        var origin = host.Endpoint.GetLeftPart(UriPartial.Authority);
        using var post = new HttpRequestMessage(HttpMethod.Post, Api + "clock/advance")
        {
            Content = new StringContent("""{"elapsed":"00:01:00"}""", Encoding.UTF8, "application/json")
        };
        post.Headers.Add("Origin", origin);
        using var response = await http.SendAsync(post);
        Assert.Contains(response.StatusCode, new[] { HttpStatusCode.NotFound, HttpStatusCode.MethodNotAllowed });
    }

    private static async Task<HttpClient> SessionAsync(ExplorerHostServer host)
    {
        var client = new HttpClient { BaseAddress = host.Endpoint };
        client.DefaultRequestHeaders.Add("Origin", host.Endpoint.GetLeftPart(UriPartial.Authority));
        var bootstrap = await client.GetFromJsonAsync<JsonElement>(Api + "antiforgery");
        var token = bootstrap.GetProperty("requestToken").GetString()!;
        client.DefaultRequestHeaders.Add("RequestVerificationToken", token);
        return client;
    }

    private static string NewInstance() => $"mc-{Guid.NewGuid():N}"[..16];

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
