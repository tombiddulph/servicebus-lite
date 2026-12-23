using System.Globalization;
using System.Net.Sockets;
using ServiceBusLite.Explorer.Host;

int port;
string? certificatePath;
try
{
    port = ReadPort("SERVICEBUSLITE_EXPLORER_PORT", 5301);
    certificatePath = Environment.GetEnvironmentVariable("SERVICEBUSLITE_EXPLORER_HTTPS_PEM")
        ?? Environment.GetEnvironmentVariable("SERVICEBUSLITE_ADMIN_HTTPS_PEM");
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
    return Fail($"Set SERVICEBUSLITE_EXPLORER_ORIGIN to {scheme}://localhost:<port> or {scheme}://127.0.0.1:<port>.");
}

try
{
    await using var host = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
    {
        Port = port,
        HttpsCertificatePath = certificatePath,
        UiOrigin = uiOrigin
    });
    Console.WriteLine($"Explorer ready on {host.Endpoint.GetLeftPart(UriPartial.Authority)}/$explorer/. " +
        $"Local management capabilities: {host.Capabilities}. Use synthetic data only.");
    Console.Out.Flush();
    await host.WaitForShutdownAsync();
    return 0;
}
catch (InvalidOperationException ex)
{
    return Fail(ex.Message);
}
catch (Exception ex) when (ex.GetBaseException() is SocketException)
{
    return Fail($"Cannot bind Explorer on 127.0.0.1:{port}. Check that SERVICEBUSLITE_EXPLORER_PORT is available.");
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

    if (!ushort.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out var port) || port == 0)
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
