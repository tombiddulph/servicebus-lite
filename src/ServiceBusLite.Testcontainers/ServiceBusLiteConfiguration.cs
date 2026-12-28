using Docker.DotNet.Models;
using DotNet.Testcontainers.Configurations;

namespace ServiceBusLite.Testcontainers;

/// <summary>Configuration for a Service Bus Lite container.</summary>
public sealed class ServiceBusLiteConfiguration : ContainerConfiguration
{
    /// <summary>Initialises an empty configuration.</summary>
    public ServiceBusLiteConfiguration()
    {
    }

    /// <summary>Initialises a configuration from a resource configuration.</summary>
    /// <param name="resourceConfiguration">The resource configuration.</param>
    public ServiceBusLiteConfiguration(IResourceConfiguration<CreateContainerParameters> resourceConfiguration)
        : base(resourceConfiguration)
    {
    }

    /// <summary>Initialises a configuration from a container configuration.</summary>
    /// <param name="resourceConfiguration">The container configuration.</param>
    public ServiceBusLiteConfiguration(IContainerConfiguration resourceConfiguration)
        : base(resourceConfiguration)
    {
    }

    /// <summary>Copies a configuration.</summary>
    /// <param name="resourceConfiguration">The configuration to copy.</param>
    public ServiceBusLiteConfiguration(ServiceBusLiteConfiguration resourceConfiguration)
        : this(new ServiceBusLiteConfiguration(), resourceConfiguration)
    {
    }

    /// <summary>Merges two configurations.</summary>
    /// <param name="oldValue">The original configuration.</param>
    /// <param name="newValue">The configuration to merge.</param>
    public ServiceBusLiteConfiguration(ServiceBusLiteConfiguration oldValue, ServiceBusLiteConfiguration newValue)
        : base(oldValue, newValue)
    {
        ConfigBytes = newValue.ConfigBytes ?? oldValue.ConfigBytes;
    }

    internal ServiceBusLiteConfiguration(byte[] configBytes)
    {
        ConfigBytes = configBytes;
    }

    internal byte[]? ConfigBytes { get; }
}
