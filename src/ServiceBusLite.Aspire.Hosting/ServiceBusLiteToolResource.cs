namespace Aspire.Hosting.ApplicationModel;

/// <summary>A loopback-only ServiceBus Lite .NET tool managed by the AppHost.</summary>
public sealed class ServiceBusLiteToolResource : ExecutableResource, IServiceBusLiteBrokerResource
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
    public ReferenceExpression ConnectionStringExpression => ServiceBusLiteResource.ConnectionString(AmqpEndpoint);

    /// <summary>HTTP connection string for ServiceBusAdministrationClient.</summary>
    public ReferenceExpression AdministrationConnectionStringExpression => ServiceBusLiteResource.ConnectionString(HttpEndpoint);

    /// <summary>Resource-prefixed messaging and administration environment variables.</summary>
    public IEnumerable<KeyValuePair<string, ReferenceExpression>> GetConnectionProperties() =>
    [
        new("CONNECTION_STRING", ConnectionStringExpression),
        new("ADMIN_CONNECTION_STRING", AdministrationConnectionStringExpression)
    ];
}

/// <summary>Companion Explorer host process paired with a local ServiceBus Lite .NET tool broker.</summary>
public sealed class ServiceBusLiteExplorerResource : ExecutableResource
{
    internal ServiceBusLiteExplorerResource(string name, string command, string workingDirectory)
        : base(name, command, workingDirectory)
    {
        HttpEndpoint = new(this, "http");
    }

    /// <summary>HTTP listener serving the Explorer UI.</summary>
    public EndpointReference HttpEndpoint { get; }
}
