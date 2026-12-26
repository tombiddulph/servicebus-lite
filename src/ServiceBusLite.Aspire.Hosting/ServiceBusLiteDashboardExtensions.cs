using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting;

/// <summary>Configures Aspire dashboard metadata, commands, local management, and telemetry for ServiceBus Lite resources.</summary>
public static class ServiceBusLiteDashboardExtensions
{
    /// <summary>
    /// Runs the bundled Explorer image with a local dashboard endpoint.
    /// </summary>
    /// <param name="builder">The broker resource.</param>
    /// <param name="enabled">Set to false to return to the headless image.</param>
    /// <returns>The broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithManagementUi(
        this IResourceBuilder<ServiceBusLiteResource> builder, bool enabled = true)
    {
        var dashboard = EnsureDashboard(builder);
        if (dashboard.LocalManagement == enabled)
        {
            return builder;
        }

        dashboard.LocalManagement = enabled;
        var image = builder.Resource.Annotations.OfType<ContainerImageAnnotation>().Single();
        image.Image = enabled ? image.Image + "-explorer" : image.Image.EndsWith("-explorer", StringComparison.Ordinal) ? image.Image[..^9] : image.Image;
        if (enabled)
        {
            builder.WithHttpEndpoint(targetPort: 5301, name: "explorer", isProxied: true);
            builder.WithEndpoint("explorer", endpoint => endpoint.TargetHost = "localhost");
        }
        else
        {
            var endpoint = builder.Resource.Annotations.OfType<EndpointAnnotation>().Single(e => e.Name == "explorer");
            builder.Resource.Annotations.Remove(endpoint);
        }
        return builder;
    }

    /// <summary>Exports broker traces and metrics to Aspire's OTLP collector.</summary>
    /// <param name="builder">The broker resource.</param>
    /// <returns>The broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithDiagnostics(
        this IResourceBuilder<ServiceBusLiteResource> builder)
    {
        EnsureDashboard(builder);
        return builder.WithOtlpExporter().WithEnvironment("SERVICEBUSLITE_OTEL_ENABLED", "true");
    }

    /// <summary>Enables or disables structured broker operation logs.</summary>
    /// <param name="builder">The broker resource.</param>
    /// <param name="enabled">Whether structured operation logging is enabled.</param>
    /// <returns>The broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithOperationLogs(
        this IResourceBuilder<ServiceBusLiteResource> builder, bool enabled = true)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithEnvironment("SERVICEBUSLITE_OPERATION_LOGS", enabled ? "true" : "false");
    }

    /// <summary>
    /// Retained for source compatibility. No entity-specific Explorer link is added.
    /// </summary>
    /// <param name="builder">The queue resource builder.</param>
    /// <returns>The queue resource builder.</returns>
    [AspireExport("withQueueExplorerLink")]
    public static IResourceBuilder<ServiceBusLiteQueueResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteQueueResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder;
    }

    /// <summary>
    /// Retained for source compatibility. No entity-specific Explorer link is added.
    /// </summary>
    /// <param name="builder">The topic resource builder.</param>
    /// <returns>The topic resource builder.</returns>
    [AspireExport("withTopicExplorerLink")]
    public static IResourceBuilder<ServiceBusLiteTopicResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteTopicResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder;
    }

    /// <summary>
    /// Retained for source compatibility. No entity-specific Explorer link is added.
    /// </summary>
    /// <param name="builder">The subscription resource builder.</param>
    /// <returns>The subscription resource builder.</returns>
    [AspireExport("withSubscriptionExplorerLink")]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteSubscriptionResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder;
    }

    /// <summary>Registers Aspire dashboard commands (<c>Pause Receives</c> and <c>Resume</c>) for a queue.</summary>
    /// <param name="builder">The queue resource builder.</param>
    /// <returns>The queue resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteQueueResource> WithDashboardCommands(
        this IResourceBuilder<ServiceBusLiteQueueResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ServiceBusLiteEntityMonitor.AttachQueueCommands(builder);
        return builder;
    }

    /// <summary>Registers Aspire dashboard commands (<c>Pause Receives</c> and <c>Resume</c>) for a subscription.</summary>
    /// <param name="builder">The subscription resource builder.</param>
    /// <returns>The subscription resource builder.</returns>
    [AspireExport("withSubscriptionDashboardCommands")]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> WithDashboardCommands(
        this IResourceBuilder<ServiceBusLiteSubscriptionResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ServiceBusLiteEntityMonitor.AttachSubscriptionCommands(builder);
        return builder;
    }

    internal static void ConfigureCommonDashboard<T>(
        IResourceBuilder<T> builder,
        IServiceBusLiteBrokerResource broker)
        where T : IServiceBusLiteBrokerResource
    {
        // The broker's own network would resolve this endpoint to the container port.
        var http = broker.GetEndpoint(broker.HttpEndpoint.EndpointName, KnownNetworkIdentifiers.LocalhostNetwork);
        builder
            .WithResourceTypeDisplayName("ServiceBus Lite")
            .WithIconName("MailMultiple")
            .WithUrlForEndpoint(http, url =>
            {
                url.Url = $"http://localhost:{http.Port}/health";
                url.DisplayText = "Health";
            });
    }

    internal static DashboardAnnotation EnsureDashboard(IResourceBuilder<ServiceBusLiteResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var bus = builder.Resource;
        if (bus.TryGetLastAnnotation<DashboardAnnotation>(out var dashboard))
        {
            return dashboard;
        }

        dashboard = new();
        bus.Annotations.Add(dashboard);
        ConfigureCommonDashboard(builder, bus);
        var explorer = bus.GetEndpoint("explorer", KnownNetworkIdentifiers.LocalhostNetwork);
        builder.WithEnvironment(context =>
        {
            context.EnvironmentVariables["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"] =
                dashboard.LocalManagement ? "true" : "false";
            if (dashboard.LocalManagement)
            {
                context.EnvironmentVariables["SERVICEBUSLITE_EXPLORER_ORIGIN"] = $"http://localhost:{explorer.Port}";
            }
        });
        builder.WithUrls(context =>
        {
            if (dashboard.LocalManagement)
            {
                context.Urls.Add(new ResourceUrlAnnotation { DisplayText = "Explorer", Url = $"http://localhost:{explorer.Port}/$explorer/" });
            }
        });
        return dashboard;
    }

    internal sealed class DashboardAnnotation : IResourceAnnotation
    {
        public bool LocalManagement { get; set; }
    }
}
