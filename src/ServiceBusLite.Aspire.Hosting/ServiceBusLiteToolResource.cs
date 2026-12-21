namespace Aspire.Hosting.ApplicationModel;

/// <summary>A loopback-only ServiceBus Lite .NET tool managed by the AppHost.</summary>
public sealed class ServiceBusLiteToolResource : ExecutableResource, IResourceWithConnectionString
{
    internal ServiceBusLiteToolResource(string name) : base(name, "dotnet", "")
    {
        AmqpEndpoint = new(this, "amqp");
        HttpEndpoint = new(this, "http");
    }

    /// <summary>AMQP listener for messaging.</summary>
    public EndpointReference AmqpEndpoint { get; }

    /// <summary>HTTP listener for administration and readiness.</summary>
    public EndpointReference HttpEndpoint { get; }

    /// <summary>Default connection string supplied to ServiceBusClient consumers.</summary>
    public ReferenceExpression ConnectionStringExpression => ConnectionString(AmqpEndpoint);

    /// <summary>HTTP connection string for ServiceBusAdministrationClient.</summary>
    public ReferenceExpression AdministrationConnectionStringExpression => ConnectionString(HttpEndpoint);

    /// <summary>Resource-prefixed messaging and administration environment variables.</summary>
    public IEnumerable<KeyValuePair<string, ReferenceExpression>> GetConnectionProperties() =>
    [
        new("CONNECTION_STRING", ConnectionStringExpression),
        new("ADMIN_CONNECTION_STRING", AdministrationConnectionStringExpression)
    ];

    private static ReferenceExpression ConnectionString(EndpointReference endpoint) =>
        ReferenceExpression.Create($"Endpoint=sb://{endpoint.Property(EndpointProperty.HostAndPort)};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
}
