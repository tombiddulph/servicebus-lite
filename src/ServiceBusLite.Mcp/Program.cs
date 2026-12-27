using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Mcp;

internal static class Program
{
    private const string ServerName = "ServiceBusLite.Mcp";

    public static async Task<int> Main(string[] args)
    {
        if (args.Length > 0 && args[0] == "--apphost")
        {
            if ((args.Length != 4 && args.Length != 6) || args[2] != "--resource" ||
                (args.Length == 6 && args[4] != "--instance") ||
                Environment.GetEnvironmentVariable(LocalManagementChannel.InstanceEnvironmentVariable) is not null)
            {
                return Fail("Use --apphost <directory> --resource <name> [--instance <instance>] without an instance environment variable.");
            }
            try
            {
                if (!Path.IsPathFullyQualified(args[1]) || !Directory.Exists(args[1]))
                {
                    return Fail("The AppHost directory must be an existing absolute path.");
                }
                var identity = AspireManagementIdentity.Create(args[1], args[3]);
                var requested = args.Length == 6 ? args[5] : null;
                var instance = await AspireManagementDiscovery.ResolveAsync(identity, requested).ConfigureAwait(false);
                Environment.SetEnvironmentVariable(LocalManagementChannel.InstanceEnvironmentVariable, instance);
                Environment.SetEnvironmentVariable(AspireManagementIdentity.IdentityEnvironmentVariable, identity);
                Environment.SetEnvironmentVariable("SERVICEBUSLITE_MCP_DISCOVERY_INSTANCE", requested);
                args = [];
            }
            catch (LocalChannelException ex)
            {
                return Fail(ex.Message);
            }
            catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException)
            {
                return Fail("The requested AppHost/resource registration is missing, stale, or does not match a live broker.");
            }
        }
        else
        {
            Environment.SetEnvironmentVariable(AspireManagementIdentity.IdentityEnvironmentVariable, null);
        }
        if (!TrySelectInstance(args,
            Environment.GetEnvironmentVariable(LocalManagementChannel.InstanceEnvironmentVariable),
            out var selected, out var selectionError))
        {
            return Fail(selectionError);
        }
        if (selected is not null)
        {
            Environment.SetEnvironmentVariable(LocalManagementChannel.InstanceEnvironmentVariable, selected);
        }

        if (!TryValidateInstanceAtStartup(out var instanceError))
        {
            return Fail(instanceError);
        }

        try
        {
            // RunAsync disposes the host and its services asynchronously on exit.
            await BuildHost().RunAsync().ConfigureAwait(false);
            return 0;
        }
        catch (OperationCanceledException)
        {
            return 0;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return Fail("The MCP host could not run.");
        }
    }

    internal static bool TrySelectInstance(string[] args, string? configured, out string? selected, out string error)
    {
        selected = configured;
        error = "";
        if (args.Length == 0)
        {
            return true;
        }
        if (args.Length != 2 || args[0] != "--instance")
        {
            error = "Usage: servicebus-lite-mcp [--instance <management-instance>].";
            return false;
        }
        try
        {
            LocalManagementChannel.ValidateInstance(args[1]);
        }
        catch (ArgumentException)
        {
            error = "The management instance must contain 1-24 ASCII letters, digits, or internal hyphens.";
            return false;
        }
        if (configured is not null && !string.Equals(configured, args[1], StringComparison.Ordinal))
        {
            error = $"--instance conflicts with {LocalManagementChannel.InstanceEnvironmentVariable}.";
            return false;
        }
        selected = args[1];
        return true;
    }

    internal static IHost BuildHost()
    {
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
        {
            Args = [],
            ApplicationName = typeof(Program).Assembly.GetName().Name,
            ContentRootPath = AppContext.BaseDirectory
        });
        // Stdout carries MCP protocol frames only. Keep framework diagnostics off both streams.
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton<ManagementConnection>();
        builder.Services.AddMcpServer(options =>
            {
                options.ServerInfo = new Implementation
                {
                    Name = ServerName,
                    Version = ServerVersion()
                };
                options.ServerInstructions =
                    "Read-only diagnostics for a local ServiceBusLite broker. Use synthetic data only.";
            })
            .WithStdioServerTransport()
            .WithTools<NamespaceTools>()
            .WithTools<DiagnosticTools>();
        return builder.Build();
    }

    private static bool TryValidateInstanceAtStartup(out string error)
    {
        error = "";
        var instance = Environment.GetEnvironmentVariable(LocalManagementChannel.InstanceEnvironmentVariable);
        if (instance is null)
        {
            return true;
        }

        try
        {
            LocalManagementChannel.ValidateInstance(instance);
            return true;
        }
        catch (ArgumentException)
        {
            error = $"Set {LocalManagementChannel.InstanceEnvironmentVariable} to 1-24 ASCII letters, " +
                "digits, or internal hyphens, or unset it.";
            return false;
        }
    }

    private static string ServerVersion() =>
        typeof(Program).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?
            .InformationalVersion.Split('+')[0] ?? "unknown";

    private static int Fail(string message)
    {
        Console.Error.WriteLine($"ServiceBusLite.Mcp: {message}");
        return 1;
    }
}
