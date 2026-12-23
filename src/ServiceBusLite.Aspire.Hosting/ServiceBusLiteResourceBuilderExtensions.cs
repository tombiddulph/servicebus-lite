using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting;

/// <summary>Registers a ServiceBus Lite container and its readiness check in an Aspire AppHost.</summary>
public static class ServiceBusLiteResourceBuilderExtensions
{
    /// <summary>
    /// Adds a run-only headless native broker using the locally built servicebus-lite:local image.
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
        return builder.AddResource(resource)
            .WithImage("servicebus-lite", "local")
            .WithImagePullPolicy(ImagePullPolicy.Never)
            .WithEnvironment("SERVICEBUSLITE_CONTAINER_BIND", "true")
            .WithEndpoint(targetPort: 5672, name: resource.AmqpEndpoint.EndpointName)
            .WithHttpEndpoint(targetPort: 5300, name: resource.HttpEndpoint.EndpointName)
            .WithEnvironment("SERVICEBUSLITE_ADMIN_ALIAS", $"{resource.HttpEndpoint.Property(EndpointProperty.Host)}")
            .WithHttpHealthCheck("/health", endpointName: resource.HttpEndpoint.EndpointName);
    }
}
