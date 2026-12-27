using System.Globalization;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management.Local;

int port;
string? certificatePath;
string? managementInstance;
try
{
    port = ReadPort("SERVICEBUSLITE_EXPLORER_PORT", 5301);
    certificatePath = Environment.GetEnvironmentVariable("SERVICEBUSLITE_EXPLORER_HTTPS_PEM")
        ?? Environment.GetEnvironmentVariable("SERVICEBUSLITE_ADMIN_HTTPS_PEM");
    managementInstance = Environment.GetEnvironmentVariable(
        LocalManagementChannel.InstanceEnvironmentVariable
    );
    if (managementInstance is not null)
    {
        try
        {
            LocalManagementChannel.ValidateInstance(managementInstance);
        }
        catch (ArgumentException ex)
        {
            throw new InvalidOperationException(
                $"Set {LocalManagementChannel.InstanceEnvironmentVariable} to 1-24 ASCII letters, digits, or internal hyphens, or unset it.",
                ex
            );
        }
    }
}
catch (InvalidOperationException ex)
{
    return Fail(ex.Message);
}

var uiOrigin = Environment.GetEnvironmentVariable("SERVICEBUSLITE_EXPLORER_ORIGIN")
    ?? Environment.GetEnvironmentVariable("SERVICEBUSLITE_UI_ORIGIN");
var scheme = certificatePath is null ? "http" : "https";
if (uiOrigin is not null && !ExplorerHosting.ValidOrigin(uiOrigin, scheme))
{
    return Fail(
        $"Set SERVICEBUSLITE_EXPLORER_ORIGIN to {scheme}://localhost:<port> or {scheme}://127.0.0.1:<port>."
    );
}

try
{
    var containerBind = string.Equals(
        Environment.GetEnvironmentVariable("SERVICEBUSLITE_EXPLORER_CONTAINER_BIND"),
        "true",
        StringComparison.OrdinalIgnoreCase
    );
    var options = new ExplorerHostOptions
    {
        Port = port,
        MappedPorts = containerBind,
        HttpsCertificatePath = certificatePath,
        UiOrigin = uiOrigin,
        ManagementStartupTimeout =
            containerBind
            || string.Equals(
                Environment.GetEnvironmentVariable("SERVICEBUSLITE_EXPLORER_WAIT_FOR_MANAGEMENT"),
                "true",
                StringComparison.OrdinalIgnoreCase
            )
                ? TimeSpan.FromSeconds(30)
                : TimeSpan.Zero,
        LocalManagement = managementInstance is null
            ? null
            : new LocalManagementClientOptions { Instance = managementInstance },
    };
    using var startupCancellation = new CancellationTokenSource();
    ConsoleCancelEventHandler cancelStartup = (_, eventArgs) =>
    {
        eventArgs.Cancel = true;
        startupCancellation.Cancel();
    };
    Console.CancelKeyPress += cancelStartup;
    using var terminate = OperatingSystem.IsWindows()
        ? null
        : PosixSignalRegistration.Create(PosixSignal.SIGTERM, context =>
        {
            context.Cancel = true;
            startupCancellation.Cancel();
        });
    ExplorerHostServer host;
    try
    {
        host = await ExplorerHostServer.StartAsync(options, startupCancellation.Token);
    }
    finally
    {
        Console.CancelKeyPress -= cancelStartup;
        terminate?.Dispose();
    }
    await using var ownedHost = host;
    Console.WriteLine(
        $"Explorer ready on {host.Endpoint.GetLeftPart(UriPartial.Authority)}/$explorer/. "
            + $"Local management capabilities: {host.Capabilities}. Use synthetic data only."
    );
    Console.Out.Flush();
    await host.WaitForShutdownAsync();
    return 0;
}
catch (OperationCanceledException)
{
    return 0;
}
catch (InvalidOperationException ex)
{
    return Fail(ex.Message);
}
catch (Exception ex) when (ex.GetBaseException() is SocketException)
{
    return Fail(
        $"Cannot bind Explorer on 127.0.0.1:{port}. Check that SERVICEBUSLITE_EXPLORER_PORT is available."
    );
}
catch (IOException ex)
{
    return Fail($"Cannot start Explorer: {ex.Message}");
}

static int ReadPort(string name, int fallback)
{
    var raw = Environment.GetEnvironmentVariable(name);
    if (raw is null)
    {
        return fallback;
    }

    if (
        !ushort.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out var port)
        || port == 0
    )
    {
        throw new InvalidOperationException($"{name} must be an integer from 1 to 65535.");
    }

    return port;
}

static int Fail(string message)
{
    Console.Error.WriteLine($"ServiceBusLite.Explorer.Host: {message}");
    return 1;
}
