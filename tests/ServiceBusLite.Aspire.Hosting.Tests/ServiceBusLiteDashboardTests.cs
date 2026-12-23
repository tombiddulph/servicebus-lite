using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace ServiceBusLite.Aspire.Hosting.Tests;

public class ServiceBusLiteDashboardTests
{
    [Fact]
    public async Task Explorer_and_health_use_the_browser_port_of_each_AppHost()
    {
        var first = Host().AddServiceBusLite("messaging").WithManagementUi();
        var second = Host().AddServiceBusLite("messaging").WithManagementUi();
        foreach (var (builder, port) in new[] { (first, 32161), (second, 32162) })
        {
            var bus = builder.Resource;
            Assert.Null(bus.HttpEndpoint.EndpointAnnotation.Port);
            Assert.Equal(2, bus.Annotations.OfType<EndpointAnnotation>().Count());
            Assert.Single(bus.Annotations.OfType<HealthCheckAnnotation>());
            Assert.Single(bus.Annotations.OfType<ResourceIconAnnotation>());
            var env = await Resolve(builder, port);
            var origin = $"http://localhost:{port}";
            Assert.Equal("true", env["SERVICEBUSLITE_UI_ENABLED"]);
            Assert.Equal(origin, env["SERVICEBUSLITE_UI_ORIGIN"]);
            Assert.Equal($"{origin}/$explorer/", Link(bus, "Explorer"));
            Assert.Equal($"{origin}/health", Link(bus, "Health"));
            Assert.Empty(bus.Annotations.OfType<OtlpExporterAnnotation>());
            Assert.DoesNotContain(env.Keys, key => key.StartsWith("OTEL_", StringComparison.Ordinal) || key == "SERVICEBUSLITE_OTEL_ENABLED");
        }
    }

    [Fact]
    public async Task A_child_link_does_not_enable_Explorer_or_telemetry()
    {
        var builder = Host().AddServiceBusLite("messaging");
        var queue = builder.AddQueue("orders").WithExplorerLink();
        var env = await Resolve(builder, 32160);
        Assert.NotEqual("true", env.GetValueOrDefault("SERVICEBUSLITE_UI_ENABLED"));
        Assert.False(env.ContainsKey("SERVICEBUSLITE_UI_ORIGIN"));
        Assert.DoesNotContain(env.Keys, key => key.StartsWith("OTEL_", StringComparison.Ordinal) || key == "SERVICEBUSLITE_OTEL_ENABLED");
        Assert.DoesNotContain(builder.Resource.Annotations.OfType<ResourceUrlAnnotation>(), link => link.Url.Contains("$explorer"));
        Assert.Empty(queue.Resource.Annotations.OfType<ResourceUrlAnnotation>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Diagnostics_keeps_credentials_out_of_dashboard_links(bool enabled)
    {
        var host = Host();
        var secret = Guid.NewGuid().ToString("N");
        host.Configuration["AppHost:OtlpApiKey"] = secret;
        var builder = host.AddServiceBusLite("messaging").WithManagementUi().WithDiagnostics().WithManagementUi(enabled);
        var queue = builder.AddQueue("orders").WithExplorerLink();
        var bus = builder.Resource;
        var env = await Resolve(builder, 32163);
        Assert.Equal(enabled ? "true" : "false", env["SERVICEBUSLITE_UI_ENABLED"]);
        Assert.Equal(enabled, env.ContainsKey("SERVICEBUSLITE_UI_ORIGIN"));
        Assert.Equal("http://localhost:32163/health", Link(bus, "Health"));
        Assert.Single(bus.Annotations.OfType<OtlpExporterAnnotation>());
        Assert.Equal("true", env["SERVICEBUSLITE_OTEL_ENABLED"]);
        Assert.Equal("grpc", env["OTEL_EXPORTER_OTLP_PROTOCOL"]);
        Assert.Equal("http://collector.test:4317", env["OTEL_EXPORTER_OTLP_ENDPOINT"]);
        Assert.True(env["OTEL_EXPORTER_OTLP_HEADERS"] == $"x-otlp-api-key={secret}");
        Assert.Single(env.Keys, key => env[key].Contains(secret));
        foreach (IResource resource in new IResource[] { bus, queue.Resource })
        {
            var links = resource.Annotations.OfType<ResourceUrlAnnotation>();
            Assert.Equal(enabled, links.Any(link => link.Url.Contains("$explorer")));
            Assert.DoesNotContain(links, link =>
                link.Url.Contains(secret) || link.Url.Contains("SharedAccessKey") || link.Url.Contains("x-otlp-api-key"));
        }
    }

    [Fact]
    public async Task Only_selected_children_get_links_and_query_values_are_escaped()
    {
        var builder = Host().AddServiceBusLite("messaging");
        var queue = builder.AddQueue("orders#1").WithExplorerLink();
        var topic = builder.AddTopic("events&more").WithExplorerLink();
        var west = topic.AddSubscription("west+east").WithExplorerLink();
        var all = topic.AddSubscription("all");
        builder.WithManagementUi();
        await Resolve(builder, 32164);
        const string path = "http://localhost:32164/$explorer/entities?";
        Assert.Equal(path + "queue=orders%231", Link(queue.Resource, "Explorer"));
        Assert.Equal(path + "topic=events%26more", Link(topic.Resource, "Explorer"));
        Assert.Equal(path + "topic=events%26more&subscription=west%2Beast", Link(west.Resource, "Explorer"));
        Assert.Empty(all.Resource.Annotations.OfType<ResourceUrlAnnotation>());
        Assert.Single(builder.Resource.Annotations.OfType<ResourceUrlAnnotation>(), url => url.DisplayText == "Explorer");
    }

    private static IDistributedApplicationBuilder Host() =>
        DistributedApplication.CreateBuilder(new DistributedApplicationOptions
        {
            DisableDashboard = true,
            Args = ["--ASPIRE_DASHBOARD_OTLP_ENDPOINT_URL=http://collector.test:4317"]
        });

    private static string Link(IResource resource, string label) =>
        Assert.Single(resource.Annotations.OfType<ResourceUrlAnnotation>(), url => url.DisplayText == label).Url;

    private static async Task<IReadOnlyDictionary<string, string>> Resolve(IResourceBuilder<ServiceBusLiteResource> builder, int port)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var host = builder.ApplicationBuilder;
        var bus = builder.Resource;
        var http = bus.HttpEndpoint.EndpointAnnotation;
        http.AllocatedEndpoint = new(http, "localhost", port);
        var network = KnownNetworkIdentifiers.DefaultAspireContainerNetwork;
        http.AllAllocatedEndpoints.AddOrUpdateAllocatedEndpoint(network,
            new(http, bus.Name, 5300, EndpointBindingMode.SingleAddress, null, network));
        foreach (var resource in host.Resources)
        {
            List<ResourceUrlAnnotation> urls = [];
            if (resource == bus)
            {
                urls.Add(new() { Endpoint = bus.HttpEndpoint, Url = bus.HttpEndpoint.Url });
            }

            var context = new ResourceUrlsCallbackContext(host.ExecutionContext, resource, urls, deadline.Token);
            foreach (var callback in resource.Annotations.OfType<ResourceUrlsCallbackAnnotation>())
            {
                await callback.Callback(context);
            }

            foreach (var url in urls)
            {
                resource.Annotations.Add(url);
            }
        }
        var result = await ExecutionConfigurationBuilder.Create(bus)
            .WithEnvironmentVariablesConfig()
            .BuildAsync(new(DistributedApplicationOperation.Run), NullLogger.Instance, deadline.Token);
        Assert.Null(result.Exception);
        return result.EnvironmentVariables.ToDictionary();
    }
}
