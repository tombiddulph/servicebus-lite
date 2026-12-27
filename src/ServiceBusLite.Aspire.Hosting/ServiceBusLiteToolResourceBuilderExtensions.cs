using Aspire.Hosting.ApplicationModel;
using Microsoft.Extensions.DependencyInjection;

namespace Aspire.Hosting;

/// <summary>Registers the local .NET tool without a container runtime.</summary>
public static class ServiceBusLiteToolResourceBuilderExtensions
{
    private const string Version = "0.2.0-preview.3";

    /// <summary>Runs the pinned ServiceBus Lite tool on dynamic loopback ports using the .NET 11 SDK.</summary>
    /// <param name="builder">The AppHost builder.</param>
    /// <param name="name">Unique resource name and default messaging connection string name.</param>
    /// <param name="packageSource">Optional trusted local folder containing the packed tool, relative to the AppHost or absolute.</param>
    /// <returns>The executable builder for use with WithReference and WaitFor from host processes.</returns>
    [AspireExport]
    public static IResourceBuilder<ServiceBusLiteToolResource> AddServiceBusLiteTool(
        this IDistributedApplicationBuilder builder,
        [ResourceName] string name,
        string? packageSource = null
    )
    {
        ArgumentNullException.ThrowIfNull(builder);
        if (!builder.ExecutionContext.IsRunMode)
        {
            throw new InvalidOperationException(
                "Register the ServiceBus Lite tool only in Aspire run mode."
            );
        }

        string[] toolArgs;
        if (packageSource is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(packageSource);
            var source = Path.GetFullPath(packageSource, builder.AppHostDirectory);
            var package = Path.Combine(source, $"ServiceBusLite.{Version}.nupkg");
            if (!File.Exists(package))
            {
                throw new FileNotFoundException(
                    $"Pack ServiceBusLite {Version} with the .NET 11 SDK into '{source}'.",
                    package
                );
            }

            toolArgs = ["tool", "exec", "--yes", "--source", source, $"ServiceBusLite@{Version}"];
        }
        else
        {
            toolArgs = ["tool", "exec", "--yes", $"ServiceBusLite@{Version}"];
        }

        var resource = new ServiceBusLiteToolResource(name);
        var tool = builder
            .AddResource(resource)
            .WithArgs(toolArgs)
            .WithEnvironment("SERVICEBUSLITE_CONTAINER_BIND", "false")
            .WithEnvironment("SERVICEBUSLITE_METADATA_PATH", "broker.db")
            .WithEnvironment("DOTNET_ADD_GLOBAL_TOOLS_TO_PATH", "false")
            .WithEnvironment("DOTNET_GENERATE_ASPNET_CERTIFICATE", "false")
            .WithEnvironment("DOTNET_CLI_TELEMETRY_OPTOUT", "1")
            .WithEndpoint(name: "amqp", env: "SERVICEBUSLITE_AMQP_PORT", isProxied: false)
            // The administration server checks that the HTTP Host port matches its listener.
            .WithHttpEndpoint(env: "SERVICEBUSLITE_ADMIN_PORT", isProxied: false)
            .WithHttpHealthCheck("/health", endpointName: "http");

        ServiceBusLiteDashboardExtensions.ConfigureCommonDashboard(tool, resource);

        // DCP otherwise returns before the tool releases its SQLite and package files on Windows.
        builder.Configuration["DcpPublisher:WaitForResourceCleanup"] ??= "true";
        builder.Services.AddKeyedSingleton(resource, (_, _) =>
            builder.FileSystemService.TempDirectory.CreateTempSubdirectory("servicebus-lite-")
        );
        builder.OnBeforeStart(
            (e, ct) =>
            {
                ct.ThrowIfCancellationRequested();
                foreach (var consumer in e.Model.Resources.Where(r => r.IsContainer()))
                {
                    if (
                        consumer
                            .Annotations.OfType<ResourceRelationshipAnnotation>()
                            .Any(a => a.Resource == resource && a.Type == "Reference")
                    )
                    {
                        throw new InvalidOperationException(
                            $"Container '{consumer.Name}' cannot reference loopback-only '{name}'. Use AddServiceBusLite for container clients."
                        );
                    }
                }

                var path = e.Services.GetRequiredKeyedService<TempDirectory>(resource).Path;
                File.WriteAllText(
                    Path.Combine(path, "global.json"),
                    """{"sdk":{"version":"11.0.100","rollForward":"latestFeature","allowPrerelease":false}}"""
                );
                if (
                    ServiceBusLiteTopologyExtensions.TrySerializeConfiguration(
                        resource,
                        out var configJson
                    )
                )
                {
                    File.WriteAllText(
                        Path.Combine(path, ServiceBusLiteTopologyExtensions.ToolConfigFileName),
                        configJson
                    );
                }

                ApplyToolEnvironment(tool, path);
                return Task.CompletedTask;
            }
        );
        return tool;
    }

    // Isolates the CLI home, package cache and working directory inside the per-run temp
    // directory while leaving the process temp root alone on Unix.
    //
    // On macOS and Linux, NamedPipeServerStream binds a Unix domain socket at
    // "<TMPDIR>/CoreFxPipe_<pipeName>". The per-run directory is deep enough to exceed
    // sockaddr_un.sun_path (104 bytes on macOS) and differs from the TMPDIR that the Explorer
    // and other host clients inherit, so redirecting it either fails bind() or hides the local
    // management pipe. Windows named pipes live in the kernel namespace, so TEMP can stay
    // inside the cleaned-up run directory there.
    internal static void ApplyToolEnvironment(
        IResourceBuilder<ServiceBusLiteToolResource> tool,
        string path
    )
    {
        tool.WithWorkingDirectory(path)
            .WithEnvironment("DOTNET_CLI_HOME", path)
            .WithEnvironment("NUGET_PACKAGES", Path.Combine(path, "packages"));

        if (OperatingSystem.IsWindows())
        {
            tool.WithEnvironment("TEMP", path)
                .WithEnvironment("TMP", path)
                .WithEnvironment("TMPDIR", path);
        }
    }

    /// <summary>Exports broker traces and metrics to Aspire's OTLP collector.</summary>
    /// <param name="builder">The tool broker resource builder.</param>
    /// <returns>The tool broker resource builder.</returns>
    [AspireExport("withToolDiagnostics")]
    public static IResourceBuilder<ServiceBusLiteToolResource> WithDiagnostics(
        this IResourceBuilder<ServiceBusLiteToolResource> builder
    )
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithOtlpExporter().WithEnvironment("SERVICEBUSLITE_OTEL_ENABLED", "true");
    }

    /// <summary>Enables or disables structured broker operation logs.</summary>
    /// <param name="builder">The tool broker resource builder.</param>
    /// <param name="enabled">Whether structured operation logging is enabled.</param>
    /// <returns>The tool broker resource builder.</returns>
    [AspireExport("withToolOperationLogs")]
    public static IResourceBuilder<ServiceBusLiteToolResource> WithOperationLogs(
        this IResourceBuilder<ServiceBusLiteToolResource> builder,
        bool enabled = true
    )
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithEnvironment("SERVICEBUSLITE_OPERATION_LOGS", enabled ? "true" : "false");
    }

    /// <summary>Configures a persistent SQLite metadata file path. Relative paths use the AppHost directory.</summary>
    /// <param name="builder">The tool broker resource builder.</param>
    /// <param name="databasePath">SQLite database file path, relative to the AppHost directory or absolute.</param>
    /// <returns>The tool broker resource builder.</returns>
    [AspireExport("withToolDataPath")]
    public static IResourceBuilder<ServiceBusLiteToolResource> WithDataPath(
        this IResourceBuilder<ServiceBusLiteToolResource> builder,
        string databasePath
    )
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        var fullPath = Path.GetFullPath(databasePath, builder.ApplicationBuilder.AppHostDirectory);
        return builder.WithEnvironment("SERVICEBUSLITE_METADATA_PATH", fullPath);
    }

    /// <summary>Supplies an existing Config.json file to the tool broker. Relative paths use the AppHost directory.</summary>
    /// <param name="builder">The tool broker resource builder.</param>
    /// <param name="path">Configuration file path, relative to the AppHost directory or absolute.</param>
    /// <returns>The tool broker resource builder.</returns>
    [AspireExport("withToolConfigFile")]
    public static IResourceBuilder<ServiceBusLiteToolResource> WithConfigFile(
        this IResourceBuilder<ServiceBusLiteToolResource> builder,
        string path
    ) => ServiceBusLiteTopologyExtensions.ConfigureToolConfigFile(builder, path);

    /// <summary>
    /// Configures the private local management channel and optionally launches a companion Explorer host process.
    /// </summary>
    /// <param name="builder">The tool broker resource builder.</param>
    /// <param name="enabled">Set to false to disable the local management channel.</param>
    /// <param name="explorerHostProjectOrExecutable">
    /// Optional path (relative to the AppHost directory or absolute) to a ServiceBusLite.Explorer.Host <c>.csproj</c>,
    /// <c>.dll</c>, or executable to launch alongside the tool broker.
    /// </param>
    /// <returns>The tool broker resource builder.</returns>
    [AspireExport("withToolManagementUi")]
    public static IResourceBuilder<ServiceBusLiteToolResource> WithManagementUi(
        this IResourceBuilder<ServiceBusLiteToolResource> builder,
        bool enabled = true,
        string? explorerHostProjectOrExecutable = null
    )
    {
        ArgumentNullException.ThrowIfNull(builder);
        var dashboard = EnsureToolDashboard(builder);
        dashboard.LocalManagement = enabled;

        if (enabled && !string.IsNullOrWhiteSpace(explorerHostProjectOrExecutable))
        {
            if (dashboard.Explorer is not null)
            {
                throw new InvalidOperationException(
                    $"Broker '{builder.Resource.Name}' already has an Explorer resource registered."
                );
            }

            var fullPath = Path.GetFullPath(
                explorerHostProjectOrExecutable,
                builder.ApplicationBuilder.AppHostDirectory
            );
            string command;
            string[] args;
            if (fullPath.EndsWith(".csproj", StringComparison.OrdinalIgnoreCase))
            {
                command = "dotnet";
                args = ["run", "--no-launch-profile", "--project", fullPath];
            }
            else if (fullPath.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
            {
                command = "dotnet";
                args = [fullPath];
            }
            else
            {
                command = fullPath;
                args = [];
            }

            var explorerResource = new ServiceBusLiteExplorerResource(
                $"{builder.Resource.Name}-explorer",
                command,
                builder.ApplicationBuilder.AppHostDirectory
            );
            var explorer = builder.ApplicationBuilder.AddResource(explorerResource);
            if (args.Length > 0)
            {
                explorer.WithArgs(args);
            }

            var explorerHttp = explorerResource.HttpEndpoint;
            explorer
                .WithParentRelationship(builder)
                .WaitFor(builder)
                .WithHttpEndpoint(env: "SERVICEBUSLITE_EXPLORER_PORT", isProxied: false)
                .WithHttpHealthCheck("/health")
                .WithEnvironment("SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE", dashboard.InstanceId)
                .WithEnvironment("SERVICEBUSLITE_EXPLORER_WAIT_FOR_MANAGEMENT", "true")
                .WithEnvironment(
                    "SERVICEBUSLITE_EXPLORER_ORIGIN",
                    $"http://localhost:{explorerHttp.Property(EndpointProperty.Port)}"
                )
                .WithUrlForEndpoint(explorerHttp, url =>
                {
                    url.Url = $"http://localhost:{explorerHttp.Port}/$explorer/";
                    url.DisplayText = "Explorer";
                });

            builder.WithUrls(context =>
            {
                if (explorerHttp.IsAllocated)
                {
                    context.Urls.Add(
                        new ResourceUrlAnnotation
                        {
                            Endpoint = explorerHttp,
                            Url = $"http://localhost:{explorerHttp.Port}/$explorer/",
                            DisplayText = "Explorer",
                        }
                    );
                }
            });

            dashboard.Explorer = explorerResource;
        }

        return builder;
    }

    private static ToolDashboardAnnotation EnsureToolDashboard(
        IResourceBuilder<ServiceBusLiteToolResource> builder
    )
    {
        var tool = builder.Resource;
        if (tool.TryGetLastAnnotation<ToolDashboardAnnotation>(out var existing))
        {
            return existing;
        }

        var instanceId = $"sbl-{Guid.NewGuid():N}"[..24];
        var dashboard = new ToolDashboardAnnotation(instanceId);
        tool.Annotations.Add(dashboard);

        builder.WithEnvironment(context =>
        {
            context.EnvironmentVariables["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"] =
                dashboard.LocalManagement ? "true" : "false";
            if (dashboard.LocalManagement)
            {
                context.EnvironmentVariables["SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE"] =
                    dashboard.InstanceId;
            }
            else
            {
                context.EnvironmentVariables.Remove("SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE");
            }
        });

        return dashboard;
    }

    private sealed class ToolDashboardAnnotation(string instanceId) : IResourceAnnotation
    {
        public string InstanceId => instanceId;
        public bool LocalManagement { get; set; }
        public ServiceBusLiteExplorerResource? Explorer { get; set; }
    }
}
