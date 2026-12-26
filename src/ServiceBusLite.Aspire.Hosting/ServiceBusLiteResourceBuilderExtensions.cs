using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting;

/// <summary>Registers a ServiceBus Lite container and its readiness check in an Aspire AppHost.</summary>
public static class ServiceBusLiteResourceBuilderExtensions
{
    private const string DefaultImage = "tombiddulph/servicebus-lite";
    private const string DefaultImageTag = "0.2.0-preview.2";
    private const string DefaultRegistry = "ghcr.io";

    /// <summary>
    /// Adds a run-only headless native broker using the published GHCR container image.
    /// Aspire allocates both host ports and polls /health.
    /// </summary>
    /// <param name="builder">The AppHost builder.</param>
    /// <param name="name">Unique resource name and default messaging connection string name.</param>
    /// <returns>The container builder for configuring the image and referencing the broker.</returns>
    /// <exception cref="InvalidOperationException">The AppHost is outside run mode.</exception>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> AddServiceBusLite(
        this IDistributedApplicationBuilder builder, [ResourceName] string name)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (!builder.ExecutionContext.IsRunMode)
        {
            throw new InvalidOperationException("ServiceBus Lite is for local development only. Register it only in Aspire run mode.");
        }

        var resource = new ServiceBusLiteResource(name);
        var broker = builder.AddResource(resource)
            .WithImage(DefaultImage, DefaultImageTag)
            .WithImageRegistry(DefaultRegistry)
            .WithImagePullPolicy(ImagePullPolicy.Missing)
            .WithEnvironment("SERVICEBUSLITE_CONTAINER_BIND", "true")
            .WithEndpoint(targetPort: 5672, name: resource.AmqpEndpoint.EndpointName)
            .WithHttpEndpoint(targetPort: 5300, name: resource.HttpEndpoint.EndpointName)
            .WithEnvironment("SERVICEBUSLITE_ADMIN_ALIAS", $"{resource.HttpEndpoint.Property(EndpointProperty.Host)}")
            .WithHttpHealthCheck("/health", endpointName: resource.HttpEndpoint.EndpointName);
        ServiceBusLiteDashboardExtensions.EnsureDashboard(broker);
        return broker;
    }

    /// <summary>Configures the broker to use a locally built Docker image without pulling from a registry.</summary>
    /// <param name="builder">The broker resource builder.</param>
    /// <param name="tag">Local Docker image tag. Defaults to <c>local</c>.</param>
    /// <returns>The broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithLocalImage(
        this IResourceBuilder<ServiceBusLiteResource> builder, string tag = "local")
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(tag);
        var dashboard = ServiceBusLiteDashboardExtensions.EnsureDashboard(builder);
        return builder.WithImage(dashboard.LocalManagement ? "servicebus-lite-explorer" : "servicebus-lite", tag)
            .WithImageRegistry(null)
            .WithImagePullPolicy(ImagePullPolicy.Never);
    }
}
