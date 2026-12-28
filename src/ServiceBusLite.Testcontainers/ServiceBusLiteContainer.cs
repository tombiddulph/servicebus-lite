using DotNet.Testcontainers.Containers;

namespace ServiceBusLite.Testcontainers;

/// <summary>A running Service Bus Lite container.</summary>
public sealed class ServiceBusLiteContainer : DockerContainer
{
    /// <summary>Initialises a container.</summary>
    /// <param name="configuration">The container configuration.</param>
    public ServiceBusLiteContainer(ServiceBusLiteConfiguration configuration)
        : base(configuration)
    {
        Configuration = configuration;
    }

    internal ServiceBusLiteConfiguration Configuration { get; }

    /// <summary>Gets the mapped AMQP host port.</summary>
    /// <returns>The host port mapped to container port <see cref="ServiceBusLiteBuilder.AmqpPort" />.</returns>
    /// <exception cref="InvalidOperationException">The container has not been started.</exception>
    public ushort GetAmqpPort() => GetMappedPublicPort(ServiceBusLiteBuilder.AmqpPort);

    /// <summary>Gets the mapped HTTP administration host port.</summary>
    /// <returns>The host port mapped to container port <see cref="ServiceBusLiteBuilder.AdministrationPort" />.</returns>
    /// <exception cref="InvalidOperationException">The container has not been started.</exception>
    public ushort GetAdministrationPort() => GetMappedPublicPort(ServiceBusLiteBuilder.AdministrationPort);

    /// <summary>Gets the AMQP connection string.</summary>
    /// <returns>The development emulator connection string targeting the mapped AMQP port.</returns>
    /// <exception cref="InvalidOperationException">The container has not been started.</exception>
    public string GetConnectionString() => CreateConnectionString(Hostname, GetAmqpPort());

    /// <summary>Gets the HTTP administration connection string.</summary>
    /// <returns>The development emulator connection string targeting the mapped administration port.</returns>
    /// <exception cref="InvalidOperationException">The container has not been started.</exception>
    public string GetAdministrationConnectionString() => CreateConnectionString(Hostname, GetAdministrationPort());

    internal static string CreateConnectionString(string host, ushort port) =>
        $"Endpoint=sb://{FormatHost(host)}:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static string FormatHost(string host) =>
        host.Contains(':', StringComparison.Ordinal) && !host.StartsWith('[') ? $"[{host}]" : host;
}
