using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting;

/// <summary>Opt-in SQLite persistence for ServiceBus Lite.</summary>
public static class ServiceBusLiteDataVolumeExtensions
{
    /// <summary>Mounts a named data volume, exclusive to one running broker. Defaults to an AppHost-scoped name.</summary>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteResource> WithDataVolume(
        this IResourceBuilder<ServiceBusLiteResource> builder, string? name = null)
    {
        name ??= VolumeNameGenerator.Generate(builder, "data");
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (!char.IsAsciiLetterOrDigit(name[0]) || name.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('_' or '.' or '-')))
        {
            throw new ArgumentException("Expected a Docker volume name.", nameof(name));
        }

        foreach (var broker in builder.ApplicationBuilder.Resources.OfType<ServiceBusLiteResource>())
        {
            foreach (var mount in broker.Annotations.OfType<ContainerMountAnnotation>())
            {
                if (broker == builder.Resource && mount.Target == "/data")
                {
                    throw new InvalidOperationException($"Broker '{broker.Name}' already has a data mount.");
                }

                if (mount.Type == ContainerMountType.Volume && mount.Source == name)
                {
                    throw new InvalidOperationException($"Volume '{name}' is already mounted by broker '{broker.Name}'.");
                }
            }
        }

        // The image's flock holds the directory lock across exec, including across separate AppHosts.
        return builder.WithVolume(name, "/data")
            .WithEnvironment("SERVICEBUSLITE_METADATA_PATH", "/data/broker.db")
            .WithEntrypoint("flock")
            .WithArgs("--nonblock", "--no-fork", "--verbose", "/data", "dotnet", "ServiceBusLite.dll");
    }
}
