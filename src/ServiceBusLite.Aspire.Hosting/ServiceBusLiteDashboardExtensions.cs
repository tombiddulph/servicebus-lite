using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting;

/// <summary>Configures the private management channel and broker telemetry for a local ServiceBus Lite container.</summary>
public static class ServiceBusLiteDashboardExtensions
{
    /// <summary>
    /// Opts in to the broker's private local management channel for a separately managed Explorer process.
    /// The channel uses a fixed .NET named pipe scoped to the current OS user and cannot cross a container boundary.
    /// </summary>
    /// <param name="builder">The broker resource.</param>
    /// <param name="enabled">Set to false to disable the private management channel.</param>
    /// <returns>The broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithManagementUi(
        this IResourceBuilder<ServiceBusLiteResource> builder, bool enabled = true)
    {
        Dashboard(builder).LocalManagement = enabled;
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

    /// <summary>
    /// Retained for source compatibility. A headless native broker container has no in-container Explorer and its
    /// private named pipe cannot be reached across container boundaries, so no Explorer link is added.
    /// </summary>
    [AspireExport("withQueueExplorerLink")]
    public static IResourceBuilder<ServiceBusLiteQueueResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteQueueResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder;
    }

    /// <summary>
    /// Retained for source compatibility. A headless native broker container has no in-container Explorer and its
    /// private named pipe cannot be reached across container boundaries, so no Explorer link is added.
    /// </summary>
    [AspireExport("withTopicExplorerLink")]
    public static IResourceBuilder<ServiceBusLiteTopicResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteTopicResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder;
    }

    /// <summary>
    /// Retained for source compatibility. A headless native broker container has no in-container Explorer and its
    /// private named pipe cannot be reached across container boundaries, so no Explorer link is added.
    /// </summary>
    [AspireExport("withSubscriptionExplorerLink")]
    public static IResourceBuilder<ServiceBusLiteSubscriptionResource> WithExplorerLink(
        this IResourceBuilder<ServiceBusLiteSubscriptionResource> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder;
    }

    private sealed class DashboardAnnotation : IResourceAnnotation
    {
        public bool LocalManagement { get; set; }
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
        builder
            .WithResourceTypeDisplayName("ServiceBus Lite")
            .WithIconName("MailMultiple")
            .WithUrlForEndpoint(http, url =>
            {
                url.Url = $"http://localhost:{http.Port}/health";
                url.DisplayText = "Health";
            })
            .WithEnvironment(context =>
            {
                context.EnvironmentVariables["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"] =
                    dashboard.LocalManagement ? "true" : "false";
            });
        return dashboard;
    }
}
