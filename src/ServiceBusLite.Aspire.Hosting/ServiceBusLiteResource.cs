using System.Runtime.CompilerServices;

[assembly: InternalsVisibleTo("ServiceBusLite.Aspire.Hosting.Tests")]

namespace Aspire.Hosting.ApplicationModel;

/// <summary>Common contract for container and .NET tool ServiceBus Lite broker resources.</summary>
public interface IServiceBusLiteBrokerResource : IResourceWithConnectionString, IResourceWithEndpoints, IResourceWithEnvironment
{
    /// <summary>AMQP listener for sending and receiving messages.</summary>
    EndpointReference AmqpEndpoint { get; }

    /// <summary>HTTP listener for administration and readiness.</summary>
    EndpointReference HttpEndpoint { get; }

    /// <summary>The HTTP administration connection string for ServiceBusAdministrationClient.</summary>
    ReferenceExpression AdministrationConnectionStringExpression { get; }
}

/// <summary>A local broker with separate, per-consumer endpoints for the two official Service Bus clients.</summary>
public sealed class ServiceBusLiteResource : ContainerResource, IServiceBusLiteBrokerResource
{
    internal ServiceBusLiteResource(string name) : base(name)
    {
        AmqpEndpoint = new(this, "amqp");
        HttpEndpoint = new(this, "http");
        ExplorerEndpoint = new(this, "explorer");
    }

    /// <summary>AMQP listener for sending and receiving messages.</summary>
    public EndpointReference AmqpEndpoint { get; }

    /// <summary>HTTP listener for administration and readiness.</summary>
    public EndpointReference HttpEndpoint { get; }

    /// <summary>The optional bundled Explorer endpoint.</summary>
    public EndpointReference ExplorerEndpoint { get; }

    /// <summary>The default connection string supplied by WithReference for ServiceBusClient.</summary>
    public ReferenceExpression ConnectionStringExpression => ConnectionString(AmqpEndpoint);

    /// <summary>The HTTP administration connection string for ServiceBusAdministrationClient.</summary>
    public ReferenceExpression AdministrationConnectionStringExpression => ConnectionString(HttpEndpoint);

    /// <summary>Connection properties for consumers that use resource-prefixed environment variables.</summary>
    public IEnumerable<KeyValuePair<string, ReferenceExpression>> GetConnectionProperties() =>
    [
        new("CONNECTION_STRING", ConnectionStringExpression),
        new("ADMIN_CONNECTION_STRING", AdministrationConnectionStringExpression)
    ];

    internal static ReferenceExpression ConnectionString(EndpointReference endpoint) =>
        ReferenceExpression.Create($"Endpoint=sb://{endpoint.Property(EndpointProperty.HostAndPort)};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
}
