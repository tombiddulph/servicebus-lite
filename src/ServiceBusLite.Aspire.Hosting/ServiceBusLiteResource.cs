namespace Aspire.Hosting.ApplicationModel;

/// <summary>A local broker with separate, per-consumer endpoints for the two official Service Bus clients.</summary>
public sealed class ServiceBusLiteResource : ContainerResource, IResourceWithConnectionString
{
    internal ServiceBusLiteResource(string name) : base(name)
    {
        AmqpEndpoint = new(this, "amqp");
        HttpEndpoint = new(this, "http");
    }

    /// <summary>AMQP listener for sending and receiving messages.</summary>
    public EndpointReference AmqpEndpoint { get; }

    /// <summary>HTTP listener for administration and readiness.</summary>
    public EndpointReference HttpEndpoint { get; }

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

    private static ReferenceExpression ConnectionString(EndpointReference endpoint) =>
        ReferenceExpression.Create($"Endpoint=sb://{endpoint.Property(EndpointProperty.HostAndPort)};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
}
