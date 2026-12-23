using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting;

/// <summary>Configures dashboard links and broker telemetry for a local ServiceBus Lite container.</summary>
public static class ServiceBusLiteDashboardExtensions
{
    /// <summary>Enables Explorer on the existing administration listener and links it from the dashboard.</summary>
    /// <param name="builder">The broker resource.</param>
    /// <param name="enabled">Set to false to disable Explorer and hide its links.</param>
    /// <returns>The broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithManagementUi(
        this IResourceBuilder<ServiceBusLiteResource> builder, bool enabled = true)
    {
        Dashboard(builder).ManagementUi = enabled;
        return builder;
    }

    /// <summary>Exports broker traces and metrics to Aspire's OTLP collector.</summary>
    /// <param name="builder">The broker resource.</param>
    /// <returns>The broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithDiagnostics(
        this IResourceBuilder<ServiceBusLiteResource> builder)
    {
        Dashboard(builder);
        return builder.WithOtlpExporter().WithEnvironment("SERVICEBUSLITE_OTEL_ENABLED", "true");
    }

    /// <summary>Links this queue to Explorer when its broker has the management UI enabled.</summary>
    [AspireExport("withQueueExplorerLink")]
    public static IResourceBuilder<ServiceBusLiteQueueResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteQueueResource> builder) =>
        ExplorerLink(builder, builder.Resource.Broker, $"entities?queue={Uri.EscapeDataString(builder.Resource.EntityName)}");

    /// <summary>Links this topic to Explorer when its broker has the management UI enabled.</summary>
    [AspireExport("withTopicExplorerLink")]
    public static IResourceBuilder<ServiceBusLiteTopicResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteTopicResource> builder) =>
        ExplorerLink(builder, builder.Resource.Broker, $"entities?topic={Uri.EscapeDataString(builder.Resource.EntityName)}");

    /// <summary>Links this subscription to Explorer when its broker has the management UI enabled.</summary>
    [AspireExport("withSubscriptionExplorerLink")]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteSubscriptionResource> builder)
    {
        var subscription = builder.Resource;
        return ExplorerLink(builder, subscription.Broker,
            $"entities?topic={Uri.EscapeDataString(subscription.Parent.EntityName)}&subscription={Uri.EscapeDataString(subscription.EntityName)}");
    }

    private static IResourceBuilder<T> ExplorerLink<T>(IResourceBuilder<T> builder, ServiceBusLiteResource bus, string path)
        where T : IResource =>
        builder.WithUrls(context =>
        {
            if (bus.TryGetLastAnnotation<DashboardAnnotation>(out var dashboard) && dashboard.ManagementUi)
            {
                context.Urls.Add(new()
                {
                    Endpoint = bus.HttpEndpoint,
                    Url = $"http://localhost:{bus.HttpEndpoint.Port}/$explorer/{path}",
                    DisplayText = "Explorer",
                    DisplayOrder = 1
                });
            }
        });

    private sealed class DashboardAnnotation : IResourceAnnotation
    {
        public bool ManagementUi { get; set; }
    }

    private static DashboardAnnotation Dashboard(IResourceBuilder<ServiceBusLiteResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var bus = builder.Resource;
        if (bus.TryGetLastAnnotation<DashboardAnnotation>(out var dashboard))
        {
            return dashboard;
        }

        dashboard = new();
        bus.Annotations.Add(dashboard);
        // The broker's own network would resolve this endpoint to the container port.
        var http = bus.GetEndpoint(bus.HttpEndpoint.EndpointName, KnownNetworkIdentifiers.LocalhostNetwork);
        var origin = ReferenceExpression.Create($"http://localhost:{http.Property(EndpointProperty.Port)}");
        ExplorerLink(builder, bus, "")
            .WithResourceTypeDisplayName("ServiceBus Lite")
            .WithIconName("MailMultiple")
            .WithUrlForEndpoint(http, url =>
            {
                url.Url = $"http://localhost:{http.Port}/health";
                url.DisplayText = "Health";
            })
            .WithEnvironment(context =>
            {
                context.EnvironmentVariables["SERVICEBUSLITE_UI_ENABLED"] = dashboard.ManagementUi ? "true" : "false";
                if (dashboard.ManagementUi)
                {
                    context.EnvironmentVariables["SERVICEBUSLITE_UI_ORIGIN"] = origin;
                }
            });
        return dashboard;
    }
}
