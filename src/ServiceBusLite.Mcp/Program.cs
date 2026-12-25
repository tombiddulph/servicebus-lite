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
