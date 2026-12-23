using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting;

/// <summary>Opt-in SQLite persistence for ServiceBus Lite.</summary>
public static class ServiceBusLiteDataVolumeExtensions
{
    private const string DataMountPath = "/data";
    private const string MetadataPath = "/data/broker.db";

    /// <summary>Mounts a named data volume, exclusive to one running broker. Defaults to an AppHost-scoped name.</summary>
    /// <param name="builder">The broker resource builder.</param>
    /// <param name="name">Optional Docker volume name. Defaults to an AppHost-scoped generated name.</param>
    /// <returns>The broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithDataVolume(
        this IResourceBuilder<ServiceBusLiteResource> builder, string? name = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        name ??= VolumeNameGenerator.Generate(builder, "data");
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (!char.IsAsciiLetterOrDigit(name[0]) || name.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('_' or '.' or '-')))
        {
            throw new ArgumentException("Expected a Docker volume name.", nameof(name));
        }

        EnsureNoDataMount(builder.Resource);
        foreach (var broker in builder.ApplicationBuilder.Resources.OfType<ServiceBusLiteResource>())
        {
            foreach (var mount in broker.Annotations.OfType<ContainerMountAnnotation>())
            {
                if (mount.Type == ContainerMountType.Volume && mount.Source == name)
                {
                    throw new InvalidOperationException($"Volume '{name}' is already mounted by broker '{broker.Name}'.");
                }
            }
        }

        // The broker takes an exclusive file lock on the configured SQLite path at startup.
        return builder.WithVolume(name, DataMountPath)
            .WithEnvironment("SERVICEBUSLITE_METADATA_PATH", MetadataPath);
    }

    /// <summary>Bind-mounts a host directory at <c>/data</c> for SQLite persistence. Relative paths use the AppHost directory.</summary>
    /// <param name="builder">The broker resource builder.</param>
    /// <param name="source">Host directory path, relative to the AppHost directory or absolute.</param>
    /// <returns>The broker resource builder.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithDataBindMount(
        this IResourceBuilder<ServiceBusLiteResource> builder, string source)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(source);
        EnsureNoDataMount(builder.Resource);

        var fullPath = Path.GetFullPath(source, builder.ApplicationBuilder.AppHostDirectory);
        return builder.WithBindMount(fullPath, DataMountPath, isReadOnly: false)
            .WithEnvironment("SERVICEBUSLITE_METADATA_PATH", MetadataPath);
    }

    private static void EnsureNoDataMount(ServiceBusLiteResource broker)
    {
        foreach (var mount in broker.Annotations.OfType<ContainerMountAnnotation>())
        {
            if (mount.Target == DataMountPath)
            {
                throw new InvalidOperationException($"Broker '{broker.Name}' already has a data mount.");
            }
        }
    }
}
