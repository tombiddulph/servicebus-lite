using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Xml.Linq;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Eventing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace ServiceBusLite.Aspire.Hosting.Tests;

public class ServiceBusLiteDashboardTests
{
    private static readonly XNamespace AtomNs = "http://www.w3.org/2005/Atom";
    private static readonly XNamespace ServiceBusNs = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    [Fact]
    public void Management_ui_toggles_image_and_local_override_in_either_order()
    {
        var bus = Host().AddServiceBusLite("messaging").WithLocalImage("custom").WithManagementUi().WithManagementUi();
        Assert.True(bus.Resource.TryGetContainerImageName(out var image));
        Assert.Equal("servicebus-lite-explorer:custom", image);
        Assert.Equal("localhost", bus.Resource.ExplorerEndpoint.EndpointAnnotation.TargetHost);
        Assert.Single(bus.Resource.Annotations.OfType<EndpointAnnotation>(), e => e.Name == "explorer");
        bus.WithManagementUi(false);
        Assert.True(bus.Resource.TryGetContainerImageName(out image));
        Assert.Equal("servicebus-lite:custom", image);
        Assert.DoesNotContain(bus.Resource.Annotations.OfType<EndpointAnnotation>(), e => e.Name == "explorer");
        bus.WithManagementUi().WithLocalImage("other");
        Assert.True(bus.Resource.TryGetContainerImageName(out image));
        Assert.Equal("servicebus-lite-explorer:other", image);
        Assert.Equal(ImagePullPolicy.Never, Assert.Single(bus.Resource.Annotations.OfType<ContainerImagePullPolicyAnnotation>()).ImagePullPolicy);
    }

    [Fact]
    public async Task Always_on_dashboard_metadata_and_health_link_present_without_WithManagementUi()
    {
        var builder = Host().AddServiceBusLite("messaging");
        var bus = builder.Resource;
        Assert.Single(bus.Annotations.OfType<ResourceIconAnnotation>(), icon => icon.IconName == "MailMultiple");
        Assert.Single(bus.Annotations, a => a.GetType().Name == "ResourceTypeDisplayNameAnnotation");

        var busWithoutUi = Host().AddServiceBusLite("without-ui");
        var envWithoutUi = await Resolve(busWithoutUi, 32158);
        Assert.Equal("http://localhost:32158/health", Link(busWithoutUi.Resource, "Health"));
        Assert.Equal("false", envWithoutUi["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"]);

        builder.WithManagementUi().WithDiagnostics();
        Assert.Single(bus.Annotations.OfType<ResourceIconAnnotation>());
        Assert.Single(bus.Annotations, a => a.GetType().Name == "ResourceTypeDisplayNameAnnotation");
        await Resolve(builder, 32159);
        Assert.Equal("http://localhost:32159/health", Link(bus, "Health"));
    }

    [Fact]
    public async Task Management_channel_and_health_use_the_browser_port_of_each_AppHost()
    {
        var first = Host().AddServiceBusLite("messaging");
        Assert.True(first.Resource.TryGetContainerImageName(out var headlessImage));
        first.WithManagementUi();
        var second = Host().AddServiceBusLite("messaging").WithManagementUi();
        foreach (var (builder, port) in new[] { (first, 32161), (second, 32162) })
        {
            var bus = builder.Resource;
            Assert.Null(bus.HttpEndpoint.EndpointAnnotation.Port);
            Assert.Equal(3, bus.Annotations.OfType<EndpointAnnotation>().Count());
            Assert.Single(bus.Annotations.OfType<HealthCheckAnnotation>());
            Assert.Single(bus.Annotations.OfType<ResourceIconAnnotation>());
            var env = await Resolve(builder, port);
            Assert.Equal("true", env["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"]);
            Assert.Equal($"http://localhost:{port}/health", Link(bus, "Health"));
            Assert.Equal($"http://localhost:{port + 100}/$explorer/", Link(bus, "Explorer"));
            Assert.Equal($"http://localhost:{port + 100}", env["SERVICEBUSLITE_EXPLORER_ORIGIN"]);
            Assert.True(bus.TryGetContainerImageName(out var image));
            Assert.Equal(headlessImage.Replace("servicebus-lite:", "servicebus-lite-explorer:", StringComparison.Ordinal), image);
            Assert.True(bus.ExplorerEndpoint.EndpointAnnotation.IsProxied);
            Assert.False(bus.ExplorerEndpoint.EndpointAnnotation.IsExternal);
            Assert.Equal(5301, bus.ExplorerEndpoint.TargetPort);
            Assert.DoesNotContain(env.Keys, IsLegacyUiEnvironmentKey);
            Assert.Empty(bus.Annotations.OfType<OtlpExporterAnnotation>());
            Assert.DoesNotContain(env.Keys, key => key.StartsWith("OTEL_", StringComparison.Ordinal) || key == "SERVICEBUSLITE_OTEL_ENABLED");
        }
    }

    [Fact]
    public async Task A_child_link_does_not_enable_the_management_channel_or_telemetry()
    {
        var builder = Host().AddServiceBusLite("messaging");
        var queue = builder.AddQueue("orders").WithExplorerLink();
        var env = await Resolve(builder, 32160);
        Assert.NotEqual("true", env.GetValueOrDefault("SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"));
        Assert.DoesNotContain(env.Keys, IsLegacyUiEnvironmentKey);
        Assert.DoesNotContain(env.Keys, key => key.StartsWith("OTEL_", StringComparison.Ordinal) || key == "SERVICEBUSLITE_OTEL_ENABLED");
        Assert.DoesNotContain(builder.Resource.Annotations.OfType<ResourceUrlAnnotation>(), IsExplorerLink);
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
        Assert.Equal(enabled ? "true" : "false", env["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"]);
        Assert.DoesNotContain(env.Keys, IsLegacyUiEnvironmentKey);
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
            if (resource == bus && enabled)
            {
                Assert.Single(links, IsExplorerLink);
            }
            else
            {
                Assert.DoesNotContain(links, IsExplorerLink);
            }
            Assert.DoesNotContain(links, link =>
                link.Url.Contains(secret) || link.Url.Contains("SharedAccessKey") || link.Url.Contains("x-otlp-api-key"));
        }
    }

    [Fact]
    public async Task Only_the_health_link_is_added_for_a_headless_container_broker()
    {
        var builder = Host().AddServiceBusLite("messaging");
        var queue = builder.AddQueue("orders#1").WithExplorerLink();
        var topic = builder.AddTopic("events&more").WithExplorerLink();
        var west = topic.AddSubscription("west+east").WithExplorerLink();
        var all = topic.AddSubscription("all");
        builder.WithManagementUi();
        await Resolve(builder, 32164);
        Assert.Equal("http://localhost:32164/health", Link(builder.Resource, "Health"));
        Assert.Equal("http://localhost:32264/$explorer/", Link(builder.Resource, "Explorer"));
        Assert.Empty(queue.Resource.Annotations.OfType<ResourceUrlAnnotation>());
        Assert.Empty(topic.Resource.Annotations.OfType<ResourceUrlAnnotation>());
        Assert.Empty(west.Resource.Annotations.OfType<ResourceUrlAnnotation>());
        Assert.Empty(all.Resource.Annotations.OfType<ResourceUrlAnnotation>());
        Assert.Equal("orders#1", queue.Resource.EntityName);
        Assert.Equal("events&more", topic.Resource.EntityName);
        Assert.Equal("west+east", west.Resource.EntityName);
    }

    [Fact]
    public async Task Dashboard_commands_and_ResourceReadyEvent_update_atom_status_and_live_counts()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = cts.Token;

        var port = GetFreeTcpPort();
        using var listener = new HttpListener();
        listener.Prefixes.Add($"http://localhost:{port}/");
        listener.Start();

        var statuses = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["/orders"] = "Active",
            ["/events/Subscriptions/west"] = "Active"
        };
        var sawIfMatch = new List<string>();
        var serverTask = Task.Run(async () =>
        {
            while (!ct.IsCancellationRequested && listener.IsListening)
            {
                HttpListenerContext context;
                try
                {
                    context = await listener.GetContextAsync().WaitAsync(ct);
                }
                catch
                {
                    break;
                }

                var path = context.Request.Url!.AbsolutePath;
                if (context.Request.HttpMethod == "GET" && statuses.TryGetValue(path, out var current))
                {
                    var isQueue = path.Equals("/orders", StringComparison.OrdinalIgnoreCase);
                    var xml = AtomEntryXml(isQueue ? "QueueDescription" : "SubscriptionDescription",
                        isQueue ? "orders" : "west", current, active: 5, deadLetter: 2, scheduled: 1);
                    await WriteResponseAsync(context.Response, 200, xml);
                }
                else if (context.Request.HttpMethod == "PUT" && statuses.ContainsKey(path))
                {
                    var ifMatch = context.Request.Headers["If-Match"];
                    if (!string.IsNullOrEmpty(ifMatch))
                    {
                        sawIfMatch.Add(ifMatch);
                    }

                    using var reader = new StreamReader(context.Request.InputStream, Encoding.UTF8);
                    var body = await reader.ReadToEndAsync(ct);
                    var doc = XDocument.Parse(body);
                    var description = doc.Root!.Element(AtomNs + "content")!.Elements().Single();
                    var updatedStatus = description.Element(ServiceBusNs + "Status")!.Value;
                    statuses[path] = updatedStatus;
                    var isQueue = path.Equals("/orders", StringComparison.OrdinalIgnoreCase);
                    var xml = AtomEntryXml(isQueue ? "QueueDescription" : "SubscriptionDescription",
                        isQueue ? "orders" : "west", updatedStatus, active: 5, deadLetter: 2, scheduled: 1);
                    await WriteResponseAsync(context.Response, 200, xml);
                }
                else
                {
                    context.Response.StatusCode = 404;
                    context.Response.Close();
                }
            }
        }, ct);

        try
        {
            var builder = Host();
            var bus = builder.AddServiceBusLite("messaging");
            var queue = bus.AddQueue("orders").WithDashboardCommands();
            var topic = bus.AddTopic("events");
            var sub = topic.AddSubscription("west").WithDashboardCommands();

            Assert.Equal(["sbl-pause-receives", "sbl-resume"],
                [.. queue.Resource.Annotations.OfType<ResourceCommandAnnotation>().Select(c => c.Name)]);
            Assert.Equal(["sbl-pause-receives", "sbl-resume"],
                [.. sub.Resource.Annotations.OfType<ResourceCommandAnnotation>().Select(c => c.Name)]);

            var http = bus.Resource.HttpEndpoint.EndpointAnnotation;
            http.AllocatedEndpoint = new(http, "localhost", port);

            await using var app = builder.Build();
            var notifications = app.Services.GetRequiredService<ResourceNotificationService>();
            var eventing = app.Services.GetRequiredService<IDistributedApplicationEventing>();

            // Seed initial snapshots so ResourceNotificationService tracks the entities before PublishUpdateAsync.
            foreach (IResource r in new IResource[] { queue.Resource, topic.Resource, sub.Resource })
            {
                await notifications.PublishUpdateAsync(r, s => s with { State = KnownResourceStates.Waiting });
            }

            await eventing.PublishAsync(new ResourceReadyEvent(bus.Resource, app.Services), ct);

            await notifications.WaitForResourceAsync(queue.Resource.Name, e =>
                e.Snapshot.State?.Text == KnownResourceStates.Running &&
                e.Snapshot.Properties.Any(p => p.Name == "ActiveMessages" && Equals(p.Value, 5L)) &&
                e.Snapshot.Properties.Any(p => p.Name == "DeadLetterMessages" && Equals(p.Value, 2L)) &&
                e.Snapshot.Properties.Any(p => p.Name == "ScheduledMessages" && Equals(p.Value, 1L)) &&
                e.Snapshot.Properties.Any(p => p.Name == "Status" && Equals(p.Value, "Active")), ct);

            await notifications.WaitForResourceAsync(sub.Resource.Name, e =>
                e.Snapshot.State?.Text == KnownResourceStates.Running &&
                e.Snapshot.Properties.Any(p => p.Name == "ActiveMessages" && Equals(p.Value, 5L)) &&
                e.Snapshot.Properties.Any(p => p.Name == "Status" && Equals(p.Value, "Active")), ct);

            var pauseResult = await app.ResourceCommands.ExecuteCommandAsync(queue.Resource.Name, "sbl-pause-receives", ct);
            Assert.True(pauseResult.Success, pauseResult.Message);
            Assert.Equal("ReceiveDisabled", statuses["/orders"]);
            Assert.True(notifications.TryGetCurrentState(queue.Resource.Name, out var pausedEvent));
            Assert.Equal("ReceiveDisabled", pausedEvent.Snapshot.Properties.Single(p => p.Name == "Status").Value);

            var resumeResult = await app.ResourceCommands.ExecuteCommandAsync(queue.Resource.Name, "sbl-resume", ct);
            Assert.True(resumeResult.Success, resumeResult.Message);
            Assert.Equal("Active", statuses["/orders"]);

            var subResult = await app.ResourceCommands.ExecuteCommandAsync(sub.Resource.Name, "sbl-pause-receives", ct);
            Assert.True(subResult.Success, subResult.Message);
            Assert.Equal("ReceiveDisabled", statuses["/events/Subscriptions/west"]);
            Assert.Equal(3, sawIfMatch.Count);
            Assert.All(sawIfMatch, header => Assert.Equal("*", header));
        }
        finally
        {
            await cts.CancelAsync();
            listener.Stop();
            await serverTask;
        }
    }

    private static string AtomEntryXml(string elementName, string title, string status, long active, long deadLetter, long scheduled)
    {
        var entry = new XElement(AtomNs + "entry",
            new XElement(AtomNs + "title", title),
            new XElement(AtomNs + "content", new XAttribute("type", "application/xml"),
                new XElement(ServiceBusNs + elementName,
                    new XElement(ServiceBusNs + "Status", status),
                    new XElement(ServiceBusNs + "MessageCount", active + deadLetter),
                    new XElement(ServiceBusNs + "CountDetails",
                        new XElement(ServiceBusNs + "ActiveMessageCount", active),
                        new XElement(ServiceBusNs + "DeadLetterMessageCount", deadLetter),
                        new XElement(ServiceBusNs + "ScheduledMessageCount", scheduled)))));
        return entry.ToString(SaveOptions.DisableFormatting);
    }

    private static async Task WriteResponseAsync(HttpListenerResponse response, int statusCode, string body)
    {
        var bytes = Encoding.UTF8.GetBytes(body);
        response.StatusCode = statusCode;
        response.ContentType = "application/atom+xml;type=entry;charset=utf-8";
        response.ContentLength64 = bytes.Length;
        await response.OutputStream.WriteAsync(bytes);
        response.Close();
    }

    private static int GetFreeTcpPort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }

    private static bool IsExplorerLink(ResourceUrlAnnotation link) =>
        link.Url.Contains("explorer", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(link.DisplayText, "Explorer", StringComparison.Ordinal);

    private static bool IsLegacyUiEnvironmentKey(string key) =>
        key.Contains("_UI_", StringComparison.Ordinal) || key.EndsWith("_UI", StringComparison.Ordinal);

    private static IDistributedApplicationBuilder Host() =>
        DistributedApplication.CreateBuilder(new DistributedApplicationOptions
        {
            DisableDashboard = true,
            Args = ["--ASPIRE_DASHBOARD_OTLP_ENDPOINT_URL=http://collector.test:4317"]
        });

    private static string Link(ServiceBusLiteResource resource, string label) =>
        Assert.Single(resource.Annotations.OfType<ResourceUrlAnnotation>(), url => url.DisplayText == label).Url;

    private static async Task<IReadOnlyDictionary<string, string>> Resolve(IResourceBuilder<ServiceBusLiteResource> builder, int port)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var host = builder.ApplicationBuilder;
        var bus = builder.Resource;
        var http = bus.HttpEndpoint.EndpointAnnotation;
        http.AllocatedEndpoint = new(http, "localhost", port);
        if (bus.Annotations.OfType<EndpointAnnotation>().FirstOrDefault(e => e.Name == "explorer") is { } explorer)
        {
            explorer.AllocatedEndpoint = new(explorer, "localhost", port + 100);
        }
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
