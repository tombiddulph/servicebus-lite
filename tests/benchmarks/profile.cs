#:property PublishAot=false
#:package Azure.Messaging.ServiceBus@7.21.0

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;

if (!OperatingSystem.IsLinux() || args.Length is < 3 or > 4 ||
    args[1] is not ("memory" or "sqlite") || !int.TryParse(args[2], out var seconds) || seconds is < 10 or > 600)
{
    Console.Error.WriteLine("Linux: profile.cs BROKER memory|sqlite SECONDS [MANAGED_PROFILER_DIR|NATIVE_CPU.prof]");
    return 2;
}

var storage = args[1];
var start = new ProcessStartInfo(Path.GetFullPath(args[0])) { UseShellExecute = false };
start.Environment.Clear();
foreach (var key in new[] { "PATH", "DOTNET_ROOT", "LANG", "SSL_CERT_FILE", "SSL_CERT_DIR" })
{
    start.Environment[key] = Environment.GetEnvironmentVariable(key);
}
if (args.Length == 4 && args[3].EndsWith(".prof", StringComparison.Ordinal))
{
    var output = Path.GetFullPath(args[3]);
    var profiler = Environment.GetEnvironmentVariable("SBL_LIBPROFILER");
    if (string.IsNullOrEmpty(profiler) || !Path.IsPathFullyQualified(profiler) || !File.Exists(profiler))
    {
        throw new ArgumentException("Set SBL_LIBPROFILER to the absolute path of gperftools libprofiler.so.");
    }
    using (File.Open(output, FileMode.CreateNew, FileAccess.Write, FileShare.None))
    {
        File.SetUnixFileMode(output, UnixFileMode.UserRead | UnixFileMode.UserWrite);
    }
    start.Environment["LD_PRELOAD"] = profiler;
    start.Environment["LD_LIBRARY_PATH"] = Environment.GetEnvironmentVariable("LD_LIBRARY_PATH");
    start.Environment["CPUPROFILE"] = output;
}
else if (args.Length == 4)
{
    var dir = Path.GetFullPath(args[3]);
    var library = Path.Combine(dir, "Pyroscope.Profiler.Native.so");
    var wrapper = Directory.GetFiles(dir, "Pyroscope.Linux.ApiWrapper.*.so").Single();
    if (!File.Exists(library) || !File.Exists(start.FileName + ".runtimeconfig.json"))
    {
        throw new ArgumentException("Provide the extracted profiler directory and a framework-dependent .NET apphost.");
    }
    if (!Uri.TryCreate(Environment.GetEnvironmentVariable("PYROSCOPE_SERVER_ADDRESS"), UriKind.Absolute, out var endpoint)
        || !(endpoint.Scheme == "https" || (endpoint.Scheme == "http" && endpoint.IsLoopback))
        || endpoint.UserInfo != "" || endpoint.PathAndQuery != "/" || endpoint.Fragment != "")
    {
        throw new ArgumentException("Set PYROSCOPE_SERVER_ADDRESS to an HTTPS origin or loopback HTTP origin.");
    }
    start.Environment["PYROSCOPE_APPLICATION_NAME"] = $"servicebus-lite-managed-{storage}";
    start.Environment["PYROSCOPE_SERVER_ADDRESS"] = endpoint.GetLeftPart(UriPartial.Authority);
    start.Environment["PYROSCOPE_PROFILING_ENABLED"] = "1";
    start.Environment["PYROSCOPE_PROFILING_CPU_ENABLED"] = "1";
    start.Environment["PYROSCOPE_PROFILING_ALLOCATION_ENABLED"] = "1";
    start.Environment["PYROSCOPE_PROFILING_LOCK_ENABLED"] = "1";
    start.Environment["PYROSCOPE_LOG_STDERR"] = "1";
    start.Environment["CORECLR_ENABLE_PROFILING"] = "1";
    start.Environment["CORECLR_PROFILER"] = "{BD1A650D-AC5D-4896-B64F-D6FA25D6B26A}";
    start.Environment["CORECLR_PROFILER_PATH"] = library;
    start.Environment["LD_PRELOAD"] = wrapper;
    start.Environment["LD_LIBRARY_PATH"] = dir;
}

using var admin = new TcpListener(IPAddress.Loopback, 0);
using var amqp = new TcpListener(IPAddress.Loopback, 0);
admin.Start();
amqp.Start();
var httpPort = ((IPEndPoint)admin.LocalEndpoint).Port;
var port = ((IPEndPoint)amqp.LocalEndpoint).Port;
start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = httpPort.ToString(CultureInfo.InvariantCulture);
start.Environment["SERVICEBUSLITE_AMQP_PORT"] = port.ToString(CultureInfo.InvariantCulture);
start.Environment["SERVICEBUSLITE_UI_ENABLED"] = "false";
var temp = Directory.CreateTempSubdirectory("sbl-profile-");
start.WorkingDirectory = temp.FullName;
start.Environment["HOME"] = start.Environment["TMPDIR"] = temp.FullName;
if (storage == "sqlite")
{
    start.Environment["SERVICEBUSLITE_METADATA_PATH"] = Path.Combine(temp.FullName, "queue.db");
}
using var broker = new Process { StartInfo = start };
admin.Stop();
amqp.Stop();
try
{
    broker.Start();
    try
    {
        Console.WriteLine($"Broker PID={broker.Id} storage={storage} start={DateTimeOffset.UtcNow:O}");
        using var http = new HttpClient(new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false });
        using var ready = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        while (true)
        {
            if (broker.HasExited)
            {
                throw new InvalidOperationException($"Broker exited {broker.ExitCode}.");
            }
            try
            {
                using var response = await http.GetAsync($"http://127.0.0.1:{httpPort}/health", ready.Token);
                if (response.IsSuccessStatusCode)
                {
                    break;
                }
            }
            catch (HttpRequestException) { }
            await Task.Delay(100, ready.Token);
        }
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        var payload = new byte[256];
        for (var i = 0; i < 200; i++)
        {
            await PairAsync();
        }
        var durations = new List<long>(seconds * 10000);
        var cpu = broker.TotalProcessorTime;
        var timer = Stopwatch.StartNew();
        while (timer.Elapsed.TotalSeconds < seconds)
        {
            var before = Stopwatch.GetTimestamp();
            await PairAsync();
            durations.Add(Stopwatch.GetTimestamp() - before);
        }
        timer.Stop();
        var used = broker.TotalProcessorTime - cpu;
        durations.Sort();
        var count = durations.Count;
        double Percentile(double fraction) =>
            durations[(int)Math.Ceiling(count * fraction) - 1] * 1000d / Stopwatch.Frequency;
        Console.WriteLine($"Completed={count} pairs/s={count / timer.Elapsed.TotalSeconds:F1} " +
            $"broker CPU ms/pair={used.TotalMilliseconds / count:F3} " +
            $"p95_ms={Percentile(.95):F3} p99_ms={Percentile(.99):F3} end={DateTimeOffset.UtcNow:O}");

        async Task PairAsync()
        {
            var item = new ServiceBusMessage(payload) { MessageId = Guid.NewGuid().ToString("N") };
            await sender.SendMessageAsync(item);
            var received = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
            if (received?.MessageId != item.MessageId)
            {
                throw new InvalidOperationException("Missing or unexpected delivery.");
            }
            await receiver.CompleteMessageAsync(received);
        }
    }
    finally
    {
        await StopAsync(broker);
    }
    if (start.Environment.TryGetValue("CPUPROFILE", out var profile) && profile is not null && new FileInfo(profile).Length == 0)
    {
        throw new InvalidOperationException("The CPU profiler produced no data.");
    }
    return broker.ExitCode;
}
finally
{
    temp.Delete(true);
}

static async Task StopAsync(Process broker)
{
    if (broker.HasExited)
    {
        return;
    }
    try
    {
        using var signal = Process.Start("kill", ["-TERM", broker.Id.ToString(CultureInfo.InvariantCulture)])!;
        await signal.WaitForExitAsync();
        await broker.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(15));
    }
    finally
    {
        if (!broker.HasExited)
        {
            broker.Kill(true);
            await broker.WaitForExitAsync();
        }
    }
}
