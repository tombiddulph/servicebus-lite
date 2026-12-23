using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.DependencyInjection;

namespace Aspire.Hosting;

/// <summary>Registers the local .NET tool without a container runtime.</summary>
public static class ServiceBusLiteToolResourceBuilderExtensions
{
    private const string Version = "0.1.0-preview.2";

    /// <summary>Runs the pinned ServiceBus Lite tool on dynamic loopback ports using the .NET 11 SDK.</summary>
    /// <param name="builder">The AppHost builder.</param>
    /// <param name="name">Unique resource name and default messaging connection string name.</param>
    /// <param name="packageSource">Trusted local folder containing the packed tool, relative to the AppHost or absolute.</param>
    /// <returns>The executable builder for use with WithReference and WaitFor from host processes.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteToolResource> AddServiceBusLiteTool(
        this IDistributedApplicationBuilder builder, [ResourceName] string name, string packageSource)
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (!builder.ExecutionContext.IsRunMode)
        {
            throw new InvalidOperationException("Register the ServiceBus Lite tool only in Aspire run mode.");
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(packageSource);
        var source = Path.GetFullPath(packageSource, builder.AppHostDirectory);
        var package = Path.Combine(source, $"ServiceBusLite.{Version}.nupkg");
        if (!File.Exists(package))
        {
            throw new FileNotFoundException($"Pack ServiceBusLite {Version} with the .NET 11 SDK into '{source}'.", package);
        }

        var resource = new ServiceBusLiteToolResource(name);
        var tool = builder.AddResource(resource)
            .WithArgs("tool", "exec", "--yes", "--source", source, $"ServiceBusLite@{Version}")
            .WithEnvironment("SERVICEBUSLITE_CONTAINER_BIND", "false")
            .WithEnvironment("SERVICEBUSLITE_METADATA_PATH", "broker.db")
            .WithEnvironment("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH", "false")
            .WithEnvironment("DOTNET_GENERATE_ASPNET_CERTIFICATE", "false")
            .WithEnvironment("DOTNET_CLI_TELEMETRY_OPTOUT", "1")
            .WithEndpoint(name: "amqp", env: "SERVICEBUSLITE_AMQP_PORT", isProxied: false)
            // The administration server checks that the HTTP Host port matches its listener.
            .WithHttpEndpoint(env: "SERVICEBUSLITE_ADMIN_PORT", isProxied: false)
            .WithHttpHealthCheck("/health", endpointName: "http");

        // DCP otherwise returns before the tool releases its SQLite and package files on Windows.
        builder.Configuration["DcpPublisher:WaitForResourceCleanup"] ??= "true";
        builder.Services.AddKeyedSingleton(resource, (_, _) =>
            builder.FileSystemService.TempDirectory.CreateTempSubdirectory("servicebus-lite-"));
        builder.OnBeforeStart((e, ct) =>
        {
            ct.ThrowIfCancellationRequested();
            foreach (var consumer in e.Model.Resources.Where(r => r.IsContainer()))
            {
                if (consumer.Annotations.OfType<ResourceRelationshipAnnotation>()
                    .Any(a => a.Resource == resource && a.Type == "Reference"))
                {
                    throw new InvalidOperationException($"Container '{consumer.Name}' cannot reference loopback-only '{name}'. Use AddServiceBusLite for container clients.");
                }
            }

            var path = e.Services.GetRequiredKeyedService<TempDirectory>(resource).Path;
            File.WriteAllText(Path.Combine(path, "global.json"), """{"sdk":{"version":"11.0.100","rollForward":"latestFeature","allowPrerelease":false}}""");
            tool.WithWorkingDirectory(path)
                .WithEnvironment("DOTNET_CLI_HOME", path)
                .WithEnvironment("NUGET_PACKAGES", Path.Combine(path, "packages"))
                .WithEnvironment("TEMP", path)
                .WithEnvironment("TMP", path)
                .WithEnvironment("TMPDIR", path);
            return Task.CompletedTask;
        });
        return tool;
    }
}
