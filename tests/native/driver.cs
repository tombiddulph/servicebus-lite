#:property PublishAot=false

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text.Json;

const int fixturePortInUse = 48;

if (args is ["--fixture", var behavior])
{
    return await FixtureAsync(behavior);
}

if (args is ["--self-test"])
{
    foreach (var scenario in new[] { "ready", "crash", "silent", "ignore-term", "probe-error" })
    {
        var expected = scenario switch
        {
            "crash" => "early exit",
            "silent" => "readiness timeout",
            "ignore-term" => "shutdown timeout",
            "probe-error" => "client failed",
            _ => null
        };
        try
        {
            // The parent must release the port before HttpListener can bind it.
            // Only retry a confirmed fixture bind collision, with fresh ports.
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    await RunAsync(Environment.ProcessPath!, "--foundation", [], scenario);
                    break;
                }
                catch (FixturePortInUseException) when (attempt < 3)
                {
                    Console.WriteLine($"Fixture {scenario}: port in use, selecting fresh ports.");
                }
            }
            if (expected is not null)
            {
                throw new InvalidOperationException($"Fixture {scenario} unexpectedly succeeded.");
            }
        }
        catch (InvalidOperationException ex) when (expected is not null && ex.Message == expected)
        {
            // Only the exact failure under test counts.
        }
        Console.WriteLine($"PASS {scenario}");
    }
    return 0;
}

if (args.Length < 2 || args[0] is not ("--foundation" or "--listener" or "--managed-baseline" or "--broker") ||
    (args.Length > 2 && (args[2] != "--" || args.Length < 4)))
{
    Console.Error.WriteLine("Usage: driver.cs --self-test | (--foundation|--listener|--broker|--managed-baseline) EXE [-- COMMAND ... {port}]");
    return 2;
}

await RunAsync(Path.GetFullPath(args[1]), args[0], args.Length > 2 ? args[3..] : [], null);
return 0;

static async Task RunAsync(string executable, string mode, string[] probe, string? fixture)
{
    var sandbox = Directory.CreateTempSubdirectory("sbl-native-");
    try
    {
        using var admin = new TcpListener(IPAddress.Loopback, 0);
        using var amqp = new TcpListener(IPAddress.Loopback, 0);
        admin.Start();
        amqp.Start();
        var adminPort = ((IPEndPoint)admin.LocalEndpoint).Port;
        var amqpPort = ((IPEndPoint)amqp.LocalEndpoint).Port;
        var start = new ProcessStartInfo(executable)
        {
            WorkingDirectory = sandbox.FullName, UseShellExecute = false,
            RedirectStandardError = true, RedirectStandardOutput = true
        };
        start.Environment.Clear();
        foreach (var key in new[] { "PATH", "DOTNET_ROOT", "LANG", "LD_LIBRARY_PATH", "SystemRoot" })
        {
            if (Environment.GetEnvironmentVariable(key) is { } value)
            {
                start.Environment[key] = value;
            }
        }
        start.Environment["HOME"] = start.Environment["TMPDIR"] = sandbox.FullName;
        start.Environment["TEMP"] = start.Environment["TMP"] = sandbox.FullName;
        start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = adminPort.ToString(CultureInfo.InvariantCulture);
        start.Environment["SERVICEBUSLITE_AMQP_PORT"] = amqpPort.ToString(CultureInfo.InvariantCulture);
        start.Environment["SERVICEBUSLITE_METADATA_PATH"] = Path.Combine(sandbox.FullName, "broker.db");
        if (fixture is not null)
        {
            if (Path.GetFileNameWithoutExtension(executable) == "dotnet")
            {
                start.ArgumentList.Add(typeof(Program).Assembly.Location);
            }
            start.ArgumentList.Add("--fixture");
            start.ArgumentList.Add(fixture);
        }
        else if (mode is not ("--managed-baseline" or "--broker"))
        {
            start.ArgumentList.Add(mode + "-smoke");
        }

        using var http = new HttpClient(new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false })
        {
            BaseAddress = new Uri($"http://127.0.0.1:{adminPort}/"),
            Timeout = TimeSpan.FromSeconds(2), MaxResponseContentBufferSize = 4096
        };
        admin.Stop();
        amqp.Stop();
        using (var broker = Start(start))
        {
            try
            {
                await ReadyAsync(http, broker, mode, fixture);
                if (fixture == "probe-error")
                {
                    throw new InvalidOperationException("client failed");
                }
                if (mode is "--managed-baseline" or "--broker" && probe.Length > 0)
                {
                    using var content = new StringContent("""
                        <entry xmlns="http://www.w3.org/2005/Atom"><content><QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/></content></entry>
                        """);
                    using var response = await http.PutAsync("native-smoke", content);
                    response.EnsureSuccessStatusCode();
                }
                if (probe.Length > 0)
                {
                    var client = new ProcessStartInfo(probe[0]);
                    foreach (var arg in probe.Skip(1))
                    {
                        client.ArgumentList.Add(arg.Replace("{port}", amqpPort.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal));
                    }
                    using var child = Process.Start(client)!;
                    try
                    {
                        await child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(90));
                        if (child.ExitCode != 0)
                        {
                            throw new InvalidOperationException($"Client exited {child.ExitCode}.");
                        }
                    }
                    finally { await ReapAsync(child); }
                }
                if (broker.HasExited)
                {
                    throw new InvalidOperationException($"{fixture ?? "Broker"} exited after readiness (code {broker.ExitCode}).");
                }
                try
                {
                    if (!OperatingSystem.IsWindows() && !broker.HasExited)
                    {
                        using var signal = Process.Start("kill", ["-TERM", broker.Id.ToString(CultureInfo.InvariantCulture)])!;
                        await signal.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(3));
                        await broker.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(fixture == "ignore-term" ? 1 : 10));
                    }
                }
                catch (TimeoutException ex) { throw new InvalidOperationException("shutdown timeout", ex); }
            }
            finally { await ReapAsync(broker); }
            // Windows has no SIGTERM. ReapAsync terminates the console process after the probe.
            if (!OperatingSystem.IsWindows() && broker.ExitCode != 0)
            {
                throw new InvalidOperationException($"Broker exited {broker.ExitCode}.");
            }
        }
        start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = "99999";
        using var invalid = Start(start);
        try
        {
            await invalid.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
            if (invalid.ExitCode != 1)
            {
                throw new InvalidOperationException($"Expected invalid port exit 1, got {invalid.ExitCode}.");
            }
        }
        finally { await ReapAsync(invalid); }
        Console.WriteLine(OperatingSystem.IsWindows() ? "PASS readiness, process cleanup and invalid port rejection"
            : "PASS readiness, graceful shutdown and invalid port rejection");
    }
    finally { sandbox.Delete(recursive: true); }
}

static Process Start(ProcessStartInfo start)
{
    var child = Process.Start(start)!;
    // Drain without retaining credentials or unbounded diagnostic output.
    _ = child.StandardOutput.BaseStream.CopyToAsync(Stream.Null);
    _ = child.StandardError.BaseStream.CopyToAsync(Stream.Null);
    return child;
}

static async Task ReapAsync(Process child)
{
    if (child.HasExited) { return; }
    child.Kill(entireProcessTree: true);
    await child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
}

static async Task ReadyAsync(HttpClient http, Process broker, string mode, string? fixture)
{
    var seconds = fixture == "silent" ? 2 : 15;
    var timer = Stopwatch.StartNew();
    while (timer.Elapsed < TimeSpan.FromSeconds(seconds))
    {
        if (broker.HasExited)
        {
            if (fixture == "crash" && broker.ExitCode == 3) { throw new InvalidOperationException("early exit"); }
            if (fixture is not null && broker.ExitCode == fixturePortInUse)
            {
                throw new FixturePortInUseException(fixture);
            }
            throw new InvalidOperationException($"{fixture ?? "Broker"} exited before readiness (code {broker.ExitCode}).");
        }
        try
        {
            using var response = await http.GetAsync("health");
            if (response.StatusCode == HttpStatusCode.OK)
            {
                using var body = JsonDocument.Parse(await response.Content.ReadAsByteArrayAsync());
                if (mode is "--managed-baseline" or "--broker" ? body.RootElement.GetProperty("ready").GetBoolean()
                    : body.RootElement.GetProperty("status").GetString() == mode[2..])
                {
                    return;
                }
                throw new InvalidOperationException("Unexpected readiness status.");
            }
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException) { }
        await Task.Delay(50);
    }
    throw new InvalidOperationException("readiness timeout");
}

static async Task<int> FixtureAsync(string behavior)
{
    if (!ushort.TryParse(Environment.GetEnvironmentVariable("SERVICEBUSLITE_ADMIN_PORT"), out var port)) { return 1; }
    if (behavior == "crash") { return 3; }
    var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    using var signal = PosixSignalRegistration.Create(PosixSignal.SIGTERM, context =>
    {
        context.Cancel = true;
        if (behavior != "ignore-term") { stopped.TrySetResult(); }
    });
    using var listener = new HttpListener();
    if (behavior != "silent")
    {
        listener.Prefixes.Add($"http://127.0.0.1:{port}/");
        try { listener.Start(); }
        catch (HttpListenerException ex) when (
            ex.NativeErrorCode == new SocketException((int)SocketError.AddressAlreadyInUse).NativeErrorCode)
        {
            return fixturePortInUse;
        }
        var request = await listener.GetContextAsync();
        request.Response.Close("""{"status":"foundation"}"""u8.ToArray(), false);
    }
    await stopped.Task;
    return 0;
}

internal sealed class FixturePortInUseException(string scenario)
    : Exception($"Fixture {scenario} could not bind its loopback port.");
