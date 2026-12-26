using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBusLite.Explorer;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Management.Tests;
using Xunit;

namespace ServiceBusLite.Explorer.Host.Tests;

public sealed class MissingEntitiesExplorerTests
{
    private const string Api = "/$explorer/api/v1/";

    [Fact]
    public async Task Missing_entities_api_returns_bounded_snapshot_and_hides_route_without_activity_capability()
    {
        var instance = "exp-m-" + Guid.NewGuid().ToString("N")[..8];
        var services = new LocalTestServices
        {
            MissingEntities = new MissingEntitiesSnapshot(
            [
                new MissingEntityReport(
                    MissingEntityOperation.AdminLookup,
                    MissingEntityType.Unknown,
                    "sorting-west",
                    ManagementExamples.Now.AddSeconds(-10),
                    ManagementExamples.Now.AddSeconds(-2),
                    Count: 2,
                    Resolved: false),
                new MissingEntityReport(
                    MissingEntityOperation.AmqpReceiverAttach,
                    MissingEntityType.Subscription,
                    "parcels/Subscriptions/west",
                    ManagementExamples.Now.AddSeconds(-5),
                    ManagementExamples.Now.AddSeconds(-5),
                    Count: 1,
                    Resolved: true,
                    ResolvedAtUtc: ManagementExamples.Now)
            ],
            IsTruncated: false,
            Capacity: 128)
        };

        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = services,
            ActivityReader = services
        });
        await using var host = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions
            {
                Instance = instance,
                Capability = server.Capability,
                ConnectTimeout = TimeSpan.FromSeconds(2),
                RequestTimeout = TimeSpan.FromSeconds(10)
            }
        });

        using var http = new HttpClient { BaseAddress = host.Endpoint };
        JsonElement payload = await http.GetFromJsonAsync<JsonElement>(Api + "missing-entities");
        Assert.Equal(128, payload.GetProperty("capacity").GetInt32());
        Assert.False(payload.GetProperty("isTruncated").GetBoolean());
        JsonElement items = payload.GetProperty("items");
        Assert.Equal(2, items.GetArrayLength());
        Assert.Equal("sorting-west", items[0].GetProperty("target").GetString());
        Assert.Equal("AdminLookup", items[0].GetProperty("operation").GetString());
        Assert.Equal(2, items[0].GetProperty("count").GetInt64());
        Assert.False(items[0].GetProperty("resolved").GetBoolean());
        Assert.Equal("parcels/Subscriptions/west", items[1].GetProperty("target").GetString());
        Assert.True(items[1].GetProperty("resolved").GetBoolean());

        // Without Activity capability, the route is not mounted.
        var reducedInstance = "exp-r-" + Guid.NewGuid().ToString("N")[..8];
        await using var reducedServer = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = reducedInstance,
            Reader = new ManagementExamples()
        });
        await using var reducedHost = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
        {
            Port = 0,
            LocalManagement = new LocalManagementClientOptions
            {
                Instance = reducedInstance,
                Capability = reducedServer.Capability,
                ConnectTimeout = TimeSpan.FromSeconds(2),
                RequestTimeout = TimeSpan.FromSeconds(10)
            }
        });
        using var reducedHttp = new HttpClient { BaseAddress = reducedHost.Endpoint };
        using var missingRoute = await reducedHttp.GetAsync(Api + "missing-entities");
        Assert.Equal(HttpStatusCode.NotFound, missingRoute.StatusCode);
    }

    [Fact]
    public async Task ActivityMissingEntities_component_renders_missing_and_resolved_entries()
    {
        var snapshot = new MissingEntitiesSnapshot(
        [
            new MissingEntityReport(
                MissingEntityOperation.AdminLookup,
                MissingEntityType.Unknown,
                "sorting-west",
                ManagementExamples.Now.AddSeconds(-10),
                ManagementExamples.Now.AddSeconds(-2),
                Count: 2,
                Resolved: false),
            new MissingEntityReport(
                MissingEntityOperation.AmqpReceiverAttach,
                MissingEntityType.Subscription,
                "parcels/Subscriptions/west",
                ManagementExamples.Now.AddSeconds(-5),
                ManagementExamples.Now.AddSeconds(-5),
                Count: 1,
                Resolved: true,
                ResolvedAtUtc: ManagementExamples.Now)
        ],
        IsTruncated: true,
        Capacity: 128);

        await using var provider = new ServiceCollection().AddLogging().BuildServiceProvider();
        await using var renderer = new HtmlRenderer(provider, provider.GetRequiredService<ILoggerFactory>());
        await renderer.Dispatcher.InvokeAsync(async () =>
        {
            var component = await renderer.RenderComponentAsync<ActivityMissingEntities>(ParameterView.FromDictionary(
                new Dictionary<string, object?>
                {
                    [nameof(ActivityMissingEntities.Snapshot)] = snapshot
                }));
            string html = component.ToHtmlString();
            Assert.Contains("sorting-west", html, StringComparison.Ordinal);
            Assert.Contains("Admin lookup", html, StringComparison.Ordinal);
            Assert.Contains("parcels/Subscriptions/west", html, StringComparison.Ordinal);
            Assert.Contains("AMQP receiver attach", html, StringComparison.Ordinal);
            Assert.Contains("Resolved", html, StringComparison.Ordinal);
            Assert.Contains("Missing", html, StringComparison.Ordinal);
            Assert.Contains("128 entries", html, StringComparison.Ordinal);
        });
    }
}
