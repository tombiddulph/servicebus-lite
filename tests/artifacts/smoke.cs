#:property PublishAot=false
#:package Azure.Messaging.ServiceBus@7.21.0
#:package Microsoft.Playwright@1.66.1

using System.Diagnostics;
using System.Globalization;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Playwright;
using static Microsoft.Playwright.Assertions;

if (args.Length != 3)
{
    Console.Error.WriteLine("Usage: smoke.dll <container-admin> <container-amqp> <version>");
    return 2;
}

var containerAdmin = args[0];
var containerAmqp = args[1];
var version = args[2];
var extension = OperatingSystem.IsWindows() ? ".exe" : "";
var assets = File.ReadAllLines("assets");

Check(File.Exists("published/ServiceBusLite.Native.dll"), "Published Native broker is missing.");
Check(FileVersionInfo.GetVersionInfo("published/ServiceBusLite.Native.dll").ProductVersion?.Split('+')[0] == version,
    "Published version does not match the tool.");
Check(File.Exists("explorer-host" + Path.DirectorySeparatorChar + "ServiceBusLite.Explorer.Host.dll"),
    "Published Explorer host is missing.");
Check(File.Exists("explorer-host" + Path.DirectorySeparatorChar + "wwwroot" + Path.DirectorySeparatorChar +
    "_framework" + Path.DirectorySeparatorChar + "blazor.web.js"), "Published Explorer web assets are missing.");
Check(File.Exists("explorer-host" + Path.DirectorySeparatorChar + "wwwroot" + Path.DirectorySeparatorChar +
    "_content" + Path.DirectorySeparatorChar + "ServiceBusLite.Explorer" + Path.DirectorySeparatorChar + "json-editor.js"),
    "Published offline JSON editor is missing.");
foreach (var forbidden in new[] { "ServiceBusLite.Native.dll", "ServiceBusLite.Broker.dll", "Microsoft.Azure.Amqp.dll", "Amqp.Net.dll" })
{
    Check(!File.Exists(Path.Combine("explorer-host", forbidden)), $"Explorer host bundled broker assembly {forbidden}.");
}

using (var package = ZipFile.OpenRead($"feed/ServiceBusLite.{version}.nupkg"))
{
    var names = package.Entries.Select(entry => entry.FullName).ToHashSet(StringComparer.Ordinal);
    foreach (var required in new[]
    {
        "tools/net11.0/any/ServiceBusLite.Tool.dll",
        "tools/net11.0/any/ServiceBusLite.Tool.runtimeconfig.json",
        "tools/net11.0/any/ServiceBusLite.Native.dll",
        "tools/net11.0/any/ServiceBusLite.Broker.dll",
        "tools/net11.0/any/ServiceBusLite.Management.dll",
        "tools/net11.0/any/DotnetToolSettings.xml",
    })
    {
        Check(names.Contains(required), $"Tool package missing {required}.");
    }
    Check(package.Entries.All(entry => !entry.Name.EndsWith(".db", StringComparison.Ordinal) &&
        !entry.Name.EndsWith(".sqlite", StringComparison.Ordinal) &&
        entry.Name is not ("Config.json" or ".env" or "secrets.json")), "Unwanted runtime data in tool package.");
    Check(!names.Any(name => name.EndsWith("/ServiceBusLite.dll", StringComparison.OrdinalIgnoreCase) ||
        name.EndsWith("/Amqp.Net.dll", StringComparison.OrdinalIgnoreCase) ||
        name.Contains("ServiceBusLite.Explorer", StringComparison.OrdinalIgnoreCase) ||
        name.Contains("/wwwroot/", StringComparison.OrdinalIgnoreCase) ||
        name.EndsWith(".staticwebassets.endpoints.json", StringComparison.OrdinalIgnoreCase)),
        "Tool package contains legacy broker or Explorer payload.");
    using var dependencies = package.GetEntry("tools/net11.0/any/ServiceBusLite.Tool.deps.json")!.Open();
    using var document = JsonDocument.Parse(dependencies);
    foreach (var library in document.RootElement.GetProperty("libraries").EnumerateObject())
    {
        if (library.Value.GetProperty("type").GetString() == "package")
        {
            Check(!library.Name.Split('/')[1].Contains('-'), $"Prerelease dependency: {library.Name}.");
        }
    }
}

using var playwright = await Playwright.CreateAsync();
await using var browser = await playwright.Chromium.LaunchAsync(new()
{
    // Chromium bypasses the proxy for loopback. Deny external redirects and background traffic too.
    Args = ["--proxy-server=http://127.0.0.1:0"],
    ExecutablePath = Environment.GetEnvironmentVariable("PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH")
});

await VerifyBroker("container", containerAdmin, containerAmqp);
await LaunchBroker("published", "published/ServiceBusLite.Native" + extension, localManagement: false, verifyExplorer: false);
await LaunchBroker("tool", "tool/servicebus-lite" + extension, localManagement: true, verifyExplorer: true);
await CheckHeadlessUiRejected("published", "published/ServiceBusLite.Native" + extension);
Console.WriteLine($"Artifact host: {RuntimeInformation.RuntimeIdentifier}, .NET {Environment.Version}, Chromium {browser.Version}");

async Task LaunchBroker(string name, string executable, bool localManagement, bool verifyExplorer)
{
    using var httpPort = new TcpListener(IPAddress.Loopback, 0);
    using var amqpPort = new TcpListener(IPAddress.Loopback, 0);
    httpPort.Start();
    amqpPort.Start();
    var admin = (IPEndPoint)httpPort.LocalEndpoint;
    var messaging = (IPEndPoint)amqpPort.LocalEndpoint;
    var workingDirectory = Directory.CreateDirectory($"{name}-data").FullName;
    var start = new ProcessStartInfo(Path.GetFullPath(executable))
    {
        RedirectStandardOutput = true,
        RedirectStandardError = true,
        WorkingDirectory = workingDirectory
    };
    foreach (var key in start.Environment.Keys.Where(k => k.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase)).ToArray())
    {
        start.Environment.Remove(key);
    }

    start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = admin.Port.ToString(CultureInfo.InvariantCulture);
    start.Environment["SERVICEBUSLITE_AMQP_PORT"] = messaging.Port.ToString(CultureInfo.InvariantCulture);
    start.Environment["SERVICEBUSLITE_METADATA_PATH"] = "broker.db";
    start.Environment["SERVICEBUSLITE_UI_ENABLED"] = "false";
    if (localManagement)
    {
        start.Environment["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"] = "true";
    }

    httpPort.Stop();
    amqpPort.Stop();
    using var broker = Process.Start(start)!;
    try
    {
        broker.BeginOutputReadLine();
        broker.BeginErrorReadLine();
        Process? explorer = null;
        try
        {
            await VerifyBroker(name, admin.ToString(), messaging.ToString(), broker);
            Check(File.Exists(Path.Combine(workingDirectory, "broker.db")), "Missing separate SQLite storage.");
            if (verifyExplorer)
            {
                var started = StartExplorerHost();
                explorer = started.Process;
                await VerifyExplorer(started.Process, started.Port);
            }
        }
        finally
        {
            if (explorer is not null)
            {
                if (!explorer.HasExited)
                {
                    explorer.Kill(entireProcessTree: true);
                }

                await explorer.WaitForExitAsync();
                explorer.Dispose();
            }
        }
    }
    finally
    {
        if (!broker.HasExited)
        {
            broker.Kill(entireProcessTree: true);
        }

        await broker.WaitForExitAsync();
    }
}

(Process Process, int Port) StartExplorerHost()
{
    using var portListener = new TcpListener(IPAddress.Loopback, 0);
    portListener.Start();
    var port = ((IPEndPoint)portListener.LocalEndpoint).Port;
    portListener.Stop();
    var appHost = "explorer-host/ServiceBusLite.Explorer.Host" + extension;
    var useDotnet = Environment.GetEnvironmentVariable("SERVICEBUSLITE_ARTIFACT_EXPLORER_DOTNET") == "true"
        || !File.Exists(appHost);
    var start = new ProcessStartInfo(useDotnet ? "dotnet" : Path.GetFullPath(appHost))
    {
        RedirectStandardOutput = true,
        RedirectStandardError = true,
        WorkingDirectory = Directory.CreateDirectory("explorer-host-data").FullName
    };
    if (useDotnet)
    {
        start.ArgumentList.Add(Path.GetFullPath("explorer-host/ServiceBusLite.Explorer.Host.dll"));
    }

    foreach (var key in start.Environment.Keys.Where(k => k.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase)).ToArray())
    {
        start.Environment.Remove(key);
    }

    start.Environment["SERVICEBUSLITE_EXPLORER_PORT"] = port.ToString(CultureInfo.InvariantCulture);
    var process = Process.Start(start)!;
    process.BeginOutputReadLine();
    process.BeginErrorReadLine();
    return (process, port);
}

async Task CheckHeadlessUiRejected(string name, string executable)
{
    using var httpPort = new TcpListener(IPAddress.Loopback, 0);
    using var amqpPort = new TcpListener(IPAddress.Loopback, 0);
    httpPort.Start();
    amqpPort.Start();
    var admin = (IPEndPoint)httpPort.LocalEndpoint;
    var messaging = (IPEndPoint)amqpPort.LocalEndpoint;
    var start = new ProcessStartInfo(Path.GetFullPath(executable))
    {
        RedirectStandardOutput = true,
        RedirectStandardError = true,
        WorkingDirectory = Directory.CreateDirectory($"{name}-ui-rejected-data").FullName
    };
    foreach (var key in start.Environment.Keys.Where(k => k.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase)).ToArray())
    {
        start.Environment.Remove(key);
    }

    start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = admin.Port.ToString(CultureInfo.InvariantCulture);
    start.Environment["SERVICEBUSLITE_AMQP_PORT"] = messaging.Port.ToString(CultureInfo.InvariantCulture);
    start.Environment["SERVICEBUSLITE_UI_ENABLED"] = "true";
    httpPort.Stop();
    amqpPort.Stop();
    using var process = Process.Start(start)!;
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
    var output = process.StandardOutput.ReadToEndAsync(timeout.Token);
    var error = process.StandardError.ReadToEndAsync(timeout.Token);
    await process.WaitForExitAsync(timeout.Token);
    Check(process.ExitCode != 0, $"{name} accepted in-process Explorer.");
    var text = (await output) + (await error);
    Check(text.Contains("headless broker", StringComparison.OrdinalIgnoreCase) ||
        text.Contains("Run Explorer separately", StringComparison.OrdinalIgnoreCase),
        $"{name} did not report headless Explorer rejection: {text}");
}

async Task VerifyBroker(string name, string admin, string amqp, Process? broker = null)
{
    // Only these fixed stage labels can be forwarded to CI on failure.
    void Stage(string phase) => Console.WriteLine($"Probe: {name} {phase}");
    Stage("startup");
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
    var token = timeout.Token;
    using var http = new HttpClient { BaseAddress = new Uri($"http://{admin}/"), Timeout = TimeSpan.FromSeconds(10) };
    while (true)
    {
        Check(broker?.HasExited != true, $"{name} exited during startup.");
        try
        {
            if (await http.GetStringAsync("health", token) == """{"ready":true}""")
            {
                break;
            }
        }
        catch (HttpRequestException) { }
        await Task.Delay(150, token);
    }
    Stage("disabled");
    foreach (var path in new[]
    {
        "$explorer/", "$explorer", "$explorer/api/v1/namespace", "$explorer/_framework/blazor.web.js",
        "_framework/blazor.web.js", "metrics"
    })
    {
        using var response = await http.GetAsync(path, token);
        Check(response.StatusCode == HttpStatusCode.NotFound, $"{name} exposed {path} on the headless broker.");
    }
    Stage("administration");
    var sdk = new ServiceBusAdministrationClient(Connection(admin));
    Check((await sdk.QueueExistsAsync("orders", token)).Value, "SDK administration failed.");
    Check(!string.IsNullOrWhiteSpace((await sdk.GetNamespacePropertiesAsync(token)).Value.Name), "Missing namespace.");
    var before = (await sdk.GetQueueRuntimePropertiesAsync("orders", token)).Value.ActiveMessageCount;
    await using var client = new ServiceBusClient(Connection(amqp));
    await using var sender = client.CreateSender("orders");
    await using var receiver = client.CreateReceiver("orders");
    Stage("send");
    await sender.SendMessageAsync(new ServiceBusMessage("offline"), token);
    Check((await sdk.GetQueueRuntimePropertiesAsync("orders", token)).Value.ActiveMessageCount == before + 1,
        "SDK queue depth did not reflect the send.");
    Stage("peek");
    Check((await receiver.PeekMessageAsync(cancellationToken: token))?.Body.ToString() == "offline", "SDK peek failed.");
}

async Task VerifyExplorer(Process process, int port)
{
    void Stage(string phase) => Console.WriteLine($"Probe: explorer {phase}");
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
    var token = timeout.Token;
    var root = $"http://127.0.0.1:{port}/$explorer/";
    using var http = new HttpClient { BaseAddress = new Uri(root), Timeout = TimeSpan.FromSeconds(10) };
    while (true)
    {
        Check(!process.HasExited, "Explorer host exited during startup.");
        try
        {
            if (await http.GetStringAsync("/health", token) == """{"ready":true}""")
            {
                break;
            }
        }
        catch (HttpRequestException) { }
        await Task.Delay(150, token);
    }
    Stage("assets");
    using var info = JsonDocument.Parse(await http.GetStringAsync("api/v1/namespace", token));
    Check(info.RootElement.GetProperty("version").GetString() == version, "Unexpected Explorer broker version.");
    foreach (var asset in assets)
    {
        using var response = await http.GetAsync("_content/ServiceBusLite.Explorer/" + asset, token);
        var mime = asset.EndsWith(".css", StringComparison.Ordinal) ? "text/css" : "javascript";
        Check(response.IsSuccessStatusCode && response.Content.Headers.ContentType?.MediaType?.Contains(mime) == true
            && (await response.Content.ReadAsByteArrayAsync(token)).Length > 0, $"Missing or invalid {asset}.");
    }

    Stage("browser");
    await using var context = await browser.NewContextAsync(new() { ServiceWorkers = ServiceWorkerPolicy.Block });
    var page = await context.NewPageAsync();
    var failed = false;
    await context.RouteAsync("**/*", route =>
    {
        if (route.Request.Url.StartsWith(root, StringComparison.Ordinal))
        {
            return route.ContinueAsync();
        }

        failed = true;
        return route.AbortAsync();
    });
    var hub = $"ws://127.0.0.1:{port}/$explorer/_blazor";
    await context.RouteWebSocketAsync(url => new Uri(url).GetLeftPart(UriPartial.Path) != hub, _ => failed = true);
    var connected = false;
    page.WebSocket += (_, socket) => connected = new Uri(socket.Url).GetLeftPart(UriPartial.Path) == hub;
    page.PageError += (_, _) => failed = true;
    page.RequestFailed += (_, request) =>
    {
        if (request.ResourceType is "stylesheet" or "script")
        {
            failed = true;
        }
    };
    page.Response += (_, response) =>
    {
        if (response.Status >= 400)
        {
            failed = true;
        }
    };
    for (var i = 0; i < 2; i++)
    {
        connected = false;
        Stage(i == 0 ? "navigate" : "reload");
        if (i == 0)
        {
            await page.GotoAsync(root + "entities?queue=orders");
        }
        else
        {
            await page.ReloadAsync();
        }

        Stage("interactive");
        await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Skip to content" })).ToBeEnabledAsync();
        await Expect(page.GetByRole(AriaRole.Button, new() { Name = "Commands and entities" })).ToBeEnabledAsync();
        await Expect(page.GetByLabel("Switch to Queue: orders")).ToBeVisibleAsync();
        await Expect(page.GetByRole(AriaRole.Heading, new() { Name = "orders", Exact = true })).ToBeVisibleAsync();
        Stage("inspect");
        await page.GetByRole(AriaRole.Button, new() { Name = "Inspect 1", Exact = true }).ClickAsync();
        await Expect(page.GetByLabel("Message body")).ToHaveValueAsync("offline");
        var split = page.GetByRole(AriaRole.Separator, new() { Name = "Inspector height" });
        await Expect(split).ToBeVisibleAsync();
        if (i == 1)
        {
            Stage("compose");
            await page.GetByRole(AriaRole.Button, new() { Name = "Send message", Exact = true }).ClickAsync();
            await page.GetByLabel("Body format").SelectOptionAsync("JSON");
            await Expect(page.GetByRole(AriaRole.Textbox, new() { Name = "JSON body" })).ToBeVisibleAsync();
            await page.GetByRole(AriaRole.Tab, new() { Name = "Properties", Exact = true }).ClickAsync();
            await Expect(page.GetByLabel("Subject", new() { Exact = true })).ToBeVisibleAsync();
        }
        Stage("offline");
        Check(await page.EvaluateAsync<bool>("""
            () => [...document.styleSheets].some(s => s.href?.includes('/explorer.') && s.cssRules.length)
               && ['/blazor.web.', '/explorer.'].every(name => [...document.scripts].some(s => s.src.includes(name)))
            """) && connected && !failed, "Missing Explorer assets or hub, script error or off-origin request.");
    }
}

return 0;

static string Connection(string address) =>
    $"Endpoint=sb://{address};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

static void Check(bool condition, string error)
{
    if (!condition)
    {
        throw new InvalidOperationException(error);
    }
}
