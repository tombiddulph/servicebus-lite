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

var enabled = bool.Parse(args[0]);
var extension = OperatingSystem.IsWindows() ? ".exe" : "";
var assets = File.ReadAllLines("assets");
var version = args[3];
Check(FileVersionInfo.GetVersionInfo("published/ServiceBusLite.dll").ProductVersion?.Split('+')[0] == version,
    "Published version does not match the tool.");
using var package = ZipFile.OpenRead($"feed/ServiceBusLite.{version}.nupkg");
Check(package.Entries.All(e => !e.Name.EndsWith(".db", StringComparison.Ordinal) && !e.Name.EndsWith(".sqlite", StringComparison.Ordinal) &&
    e.Name is not ("Config.json" or ".env" or "secrets.json")), "Unwanted runtime data in tool package.");
using var dependencies = package.GetEntry("tools/net11.0/any/ServiceBusLite.deps.json")!.Open();
using var document = JsonDocument.Parse(dependencies);
foreach (var library in document.RootElement.GetProperty("libraries").EnumerateObject())
{
    if (library.Value.GetProperty("type").GetString() == "package")
    {
        Check(!library.Name.Split('/')[1].Contains('-'), $"Prerelease dependency: {library.Name}.");
    }
}

using var playwright = enabled ? await Playwright.CreateAsync() : null;
await using var browser = enabled ? await playwright!.Chromium.LaunchAsync(new()
{
    // Chromium bypasses the proxy for loopback. Deny external redirects and background traffic too.
    Args = ["--proxy-server=http://127.0.0.1:0"],
    ExecutablePath = Environment.GetEnvironmentVariable("PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH")
}) : null;
await Verify("container", args[1], args[2]);
await Launch("published", "published/ServiceBusLite");
await Launch("tool", $"tool-{args[0]}/servicebus-lite");
if (enabled)
{
    Console.WriteLine($"Artifact host: {RuntimeInformation.RuntimeIdentifier}, .NET {Environment.Version}, Chromium {browser!.Version}");
}

async Task Launch(string name, string executable)
{
    using var http = new TcpListener(IPAddress.Loopback, 0);
    using var amqp = new TcpListener(IPAddress.Loopback, 0);
    http.Start();
    amqp.Start();
    var admin = (IPEndPoint)http.LocalEndpoint;
    var messaging = (IPEndPoint)amqp.LocalEndpoint;
    var start = new ProcessStartInfo(Path.GetFullPath(executable + extension))
    {
        RedirectStandardOutput = true,
        WorkingDirectory = Directory.CreateDirectory($"{name}-{enabled}-data").FullName
    };
    foreach (var key in start.Environment.Keys.Where(k => k.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase)).ToArray())
    {
        start.Environment.Remove(key);
    }

    start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = admin.Port.ToString(CultureInfo.InvariantCulture);
    start.Environment["SERVICEBUSLITE_AMQP_PORT"] = messaging.Port.ToString(CultureInfo.InvariantCulture);
    start.Environment["SERVICEBUSLITE_METADATA_PATH"] = "broker.db";
    start.Environment["SERVICEBUSLITE_UI_ENABLED"] = args[0];
    http.Stop();
    amqp.Stop();
    using var broker = Process.Start(start)!;
    try
    {
        broker.BeginOutputReadLine();
        await Verify(name, admin.ToString(), messaging.ToString(), broker);
        Check(File.Exists(Path.Combine(start.WorkingDirectory, "broker.db")), "Missing separate SQLite storage.");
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

async Task Verify(string name, string admin, string amqp, Process? broker = null)
{
    // Only these fixed stage labels can be forwarded to CI on failure.
    void Stage(string phase) => Console.WriteLine($"Probe: {name} {phase}");
    Stage("startup");
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
    var token = timeout.Token;
    var root = $"http://{admin}/$explorer/";
    using var http = new HttpClient { BaseAddress = new Uri(root) };
    while (true)
    {
        Check(broker?.HasExited != true, $"{name} exited during startup.");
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
    Stage("administration");
    var sdk = new ServiceBusAdministrationClient(Connection(admin));
    Check((await sdk.QueueExistsAsync("orders", token)).Value, "SDK administration failed.");
    await using var client = new ServiceBusClient(Connection(amqp));
    await using var sender = client.CreateSender("orders");
    await using var receiver = client.CreateReceiver("orders");
    Stage("send");
    await sender.SendMessageAsync(new ServiceBusMessage("offline"), token);
    Stage("peek");
    Check((await receiver.PeekMessageAsync(cancellationToken: token))?.Body.ToString() == "offline", "SDK peek failed.");
    const string entity = "entities?queue=orders";
    if (!enabled)
    {
        Stage("disabled");
        foreach (var path in new[] { "", entity, "_framework/blazor.web.js", "_blazor", "api/v1/namespace" })
        {
            using var response = await http.GetAsync(path, token);
            Check(response.StatusCode == HttpStatusCode.NotFound, $"Disabled Explorer exposed /$explorer/{path}.");
        }
        return;
    }

    Stage("assets");
    using var info = JsonDocument.Parse(await http.GetStringAsync("api/v1/namespace", token));
    Check(info.RootElement.GetProperty("version").GetString() == version, $"Unexpected {name} broker version.");
    foreach (var asset in assets)
    {
        using var response = await http.GetAsync("_content/ServiceBusLite.Explorer/" + asset, token);
        var mime = asset.EndsWith(".css", StringComparison.Ordinal) ? "text/css" : "javascript";
        Check(response.IsSuccessStatusCode && response.Content.Headers.ContentType?.MediaType?.Contains(mime) == true
            && (await response.Content.ReadAsByteArrayAsync(token)).Length > 0, $"Missing or invalid {asset}.");
    }

    Stage("browser");
    await using var context = await browser!.NewContextAsync(new() { ServiceWorkers = ServiceWorkerPolicy.Block });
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
    var hub = $"ws://{admin}/$explorer/_blazor";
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
            await page.GotoAsync(root + entity);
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

static string Connection(string address) =>
    $"Endpoint=sb://{address};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

static void Check(bool condition, string error)
{
    if (!condition)
    {
        throw new InvalidOperationException(error);
    }
}
