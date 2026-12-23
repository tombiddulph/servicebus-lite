#:package Azure.Messaging.ServiceBus@7.21.0
#:property PublishAot=false
#:property Nullable=enable

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

return await BenchmarkApplication.RunAsync(args);

internal static class BenchmarkApplication
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true
    };

    public static async Task<int> RunAsync(string[] args)
    {
        BenchmarkOptions? options;
        try
        {
            options = BenchmarkOptions.Parse(args);
        }
        catch (ArgumentException ex)
        {
            Console.Error.WriteLine($"Benchmark: {ex.Message}");
            return 2;
        }
        if (options is null)
        {
            return 0;
        }

        try
        {
            if (options.Target == "docker")
            {
                await DockerRequirements.CheckImageAsync(options.Image!, CancellationToken.None);
            }

            var workRoot = Directory.CreateTempSubdirectory("sbl-bench-").FullName;
            try
            {
                MakeDirectoryWorldReadable(workRoot);
                var configPath = Path.Combine(workRoot, "Config-100.json");
                await File.WriteAllTextAsync(configPath, CreateHundredEntityConfiguration());
                MakeFileWorldReadable(configPath);

                using var shutdown = new CancellationTokenSource();
                ConsoleCancelEventHandler cancel = (_, e) =>
                {
                    e.Cancel = true;
                    shutdown.Cancel();
                };
                Console.CancelKeyPress += cancel;
                try
                {
                    using var runner = new BenchmarkRunner(options, workRoot, configPath);
                    var report = await runner.RunAsync(shutdown.Token);
                    var json = JsonSerializer.Serialize(report, JsonOptions);
                    if (!string.IsNullOrWhiteSpace(options.Output))
                    {
                        var output = Path.GetFullPath(options.Output);
                        var directory = Path.GetDirectoryName(output);
                        if (!string.IsNullOrEmpty(directory))
                        {
                            Directory.CreateDirectory(directory);
                        }

                        await File.WriteAllTextAsync(output, json + Environment.NewLine, shutdown.Token);
                    }
                    PrintReport(report, options.Output);
                    return 0;
                }
                finally
                {
                    Console.CancelKeyPress -= cancel;
                }
            }
            finally
            {
                DeleteDirectoryWithRetries(workRoot);
            }
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"Benchmark failed: {ex.Message}");
            if (ex.InnerException is not null)
            {
                Console.Error.WriteLine($"Inner: {ex.InnerException.Message}");
            }

            return 1;
        }
    }

    private static string CreateHundredEntityConfiguration()
    {
        var queues = new List<object>
        {
            new Dictionary<string, object?>
            {
                ["Name"] = "orders",
                ["Properties"] = new Dictionary<string, object?> { ["MaxDeliveryCount"] = 3 }
            }
        };
        for (var i = 1; i < 100; i++)
        {
            queues.Add(new Dictionary<string, object?>
            {
                ["Name"] = $"bench-{i:D3}",
                ["Properties"] = new Dictionary<string, object?> { ["MaxDeliveryCount"] = 3 }
            });
        }

        var config = new Dictionary<string, object?>
        {
            ["UserConfig"] = new Dictionary<string, object?>
            {
                ["Namespaces"] = new[]
                {
                    new Dictionary<string, object?>
                    {
                        ["Name"] = "sbemulatorns",
                        ["Queues"] = queues
                    }
                }
            }
        };
        return JsonSerializer.Serialize(config, JsonOptions);
    }

    private static void MakeDirectoryWorldReadable(string path)
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        File.SetUnixFileMode(path,
            UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute |
            UnixFileMode.GroupRead | UnixFileMode.GroupExecute |
            UnixFileMode.OtherRead | UnixFileMode.OtherExecute);
    }

    private static void MakeFileWorldReadable(string path)
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        File.SetUnixFileMode(path,
            UnixFileMode.UserRead | UnixFileMode.UserWrite |
            UnixFileMode.GroupRead | UnixFileMode.OtherRead);
    }

    private static void DeleteDirectoryWithRetries(string path)
    {
        if (!Directory.Exists(path))
        {
            return;
        }

        for (var retry = 0; ; retry++)
        {
            try
            {
                Directory.Delete(path, recursive: true);
                return;
            }
            catch (IOException) when (retry < 3)
            {
                Thread.Sleep(500 << retry);
            }
            catch (UnauthorizedAccessException) when (retry < 3)
            {
                Thread.Sleep(500 << retry);
            }
        }
    }

    private static void PrintReport(BenchmarkReport report, string? output)
    {
        Console.WriteLine($"Benchmark target={report.Options.Target} ui={report.Options.Ui} samples={report.Options.Samples} idleMs={report.Options.IdleMs} timeoutSeconds={report.Options.TimeoutSeconds}");
        Console.WriteLine($"Environment: {report.Environment.Os}; arch={report.Environment.OsArchitecture}; processArch={report.Environment.ProcessArchitecture}; {report.Environment.Framework}; runtime={report.Environment.RuntimeVersion}; sdk={report.Environment.DotnetSdkVersion ?? "unavailable"}; logicalCpus={report.Environment.ProcessorCount}; cpu={report.Environment.CpuModel ?? "unknown"}");
        if (report.Environment.GitRevision is not null)
        {
            Console.WriteLine($"Source revision: {report.Environment.GitRevision}");
        }

        if (report.Artifact.Image is not null)
        {
            Console.WriteLine($"Image: {report.Artifact.Image} id={report.Artifact.ImageId} platform={report.Artifact.ImageOs}/{report.Artifact.ImageArchitecture} digests={string.Join(",", report.Artifact.ImageRepoDigests ?? [])}");
        }

        if (report.Artifact.BrokerPath is not null)
        {
            Console.WriteLine($"Broker: {report.Artifact.BrokerPath} bytes={report.Artifact.BrokerBytes}");
        }

        if (report.Environment.DockerServerVersion is not null)
        {
            Console.WriteLine($"Docker server: {report.Environment.DockerServerVersion}");
        }

        foreach (var item in report.Cases)
        {
            Console.WriteLine();
            Console.WriteLine($"Case {item.Name}: storage={item.Storage} entities={item.EntityCount} config={item.Config} ui={item.Ui} samples={item.Samples.Count}");
            if (item.Setup is not null)
            {
                PrintSample("  setup", item.Setup);
            }

            foreach (var sample in item.Samples)
            {
                PrintSample($"  sample {sample.Index}", sample);
            }

            var s = item.Summary;
            Console.WriteLine(
                $"  summary: health_ms median={Fmt(s.HealthMs?.Median)} p95={Fmt(s.HealthMs?.P95)} max={Fmt(s.HealthMs?.Max)};" +
                $" first_amqp_ms median={Fmt(s.FirstAmqpMs?.Median)} p95={Fmt(s.FirstAmqpMs?.P95)} max={Fmt(s.FirstAmqpMs?.Max)};" +
                $" process_rss_mib idle={FmtMib(s.IdleProcessRssBytes?.Median)} peak={FmtMib(s.PeakProcessRssBytes?.Median)};" +
                $" container_mib idle={FmtMib(s.IdleContainerMemoryBytes?.Median)} peak={FmtMib(s.PeakContainerMemoryBytes?.Median)};" +
                $" cpu_s median={Fmt(s.CpuSeconds?.Median)} teardown_ms median={Fmt(s.TeardownMs?.Median)};" +
                $" sqlite_bytes={item.DatabaseFootprintBytes?.ToString(CultureInfo.InvariantCulture) ?? "n/a"}");
        }

        if (!string.IsNullOrWhiteSpace(output))
        {
            Console.WriteLine($"\nJSON written to {Path.GetFullPath(output)}");
        }
    }

    private static void PrintSample(string label, RunSample sample)
    {
        Console.WriteLine(
            $"{label}: health_ms={Fmt(sample.HealthMs)} first_amqp_ms={Fmt(sample.FirstAmqpMs)}" +
            $" create_ms={Fmt(sample.CreateMs)} launch_call_ms={Fmt(sample.LaunchCallMs)}" +
            $" rss_mib={FmtMib((double?)sample.ProcessRssBytes)} peak_rss_mib={FmtMib((double?)sample.ProcessPeakRssBytes)}" +
            $" container_mib={FmtMib((double?)sample.ContainerMemoryBytes)} peak_container_mib={FmtMib((double?)sample.ContainerPeakMemoryBytes)}" +
            $" cpu_s={Fmt(sample.CpuSeconds)} teardown_ms={Fmt(sample.TeardownMs)}" +
            $" forced={sample.ForcedStop} exit={sample.ExitCode?.ToString(CultureInfo.InvariantCulture) ?? "n/a"}");
    }

    private static string Fmt(double? value) =>
        value is null ? "n/a" : value.Value.ToString("0.0", CultureInfo.InvariantCulture);

    private static string FmtMib(double? bytes) =>
        bytes is null ? "n/a" : (bytes.Value / 1048576.0).ToString("0.00", CultureInfo.InvariantCulture);
}

internal sealed record BenchmarkOptions(
    string Target,
    string? Broker,
    string? Image,
    IReadOnlyList<string> Cases,
    int Samples,
    int IdleMs,
    int TimeoutSeconds,
    int PollMs,
    bool Ui,
    string? Output)
{
    public const string UsageText = """
        Usage:
          dotnet run --file tests/benchmarks/startup.cs -c Release -- [options]

        Opt-in benchmark for broker startup and working set. It only launches local processes or
        containers from a supplied local image, maps dynamic loopback ports, and cleans up only
        the resources it creates. It never pulls images or accepts third-party license terms.

        Targets:
          --target native|tool|docker    Default: native. Native/tool need --broker; docker needs --image.
          --broker <path>                Published executable, installed-tool executable, or .dll for dotnet.
          --image <local-image>          Existing local image (checked with docker image inspect; --pull=never).

        Cases (comma-separated; aliases: sqlite=sqlite-reopen, entities=entities-memory):
          memory                        In-memory, one default queue (orders).
          sqlite-reopen                 One queue, fresh SQLite setup recorded separately, then N reopens.
          entities-memory               100-queue config in memory.
          entities-sqlite-reopen       100-queue config, fresh SQLite setup separately, then N reopens.

        Measurement options:
          --cases <list>                Default: memory,sqlite-reopen,entities-memory,entities-sqlite-reopen
          --samples <count>             Measured launches per case. Default: 5. Range: 1-100.
          --idle-ms <ms>                Settle before idle memory/CPU sample. Default: 1000.
          --timeout-seconds <seconds>   Per-launch readiness timeout. Default: 60.
          --poll-ms <ms>                Health poll interval. Default: 10.
          --ui on|off                   SERVICEBUSLITE_UI_ENABLED. Default: off.
          --output <path>               Write the full JSON report to this path.
          --help                        Show this help.

        Examples:
          dotnet run --file tests/benchmarks/startup.cs -c Release -- --target native --broker src/ServiceBusLite.Native/bin/Release/net11.0/linux-x64/publish/ServiceBusLite.Native --samples 5 --output /tmp/sbl-native.json
          dotnet run --file tests/benchmarks/startup.cs -c Release -- --target tool --broker "/path/to/local tools/servicebus-lite" --samples 5
          dotnet run --file tests/benchmarks/startup.cs -c Release -- --target docker --image servicebus-lite:0.1.0-preview.2 --samples 5
        """;

    public static BenchmarkOptions? Parse(string[] args)
    {
        if (args.Any(argument => argument is "--help" or "-h" or "/?"))
        {
            Console.WriteLine(UsageText);
            return null;
        }

        string target = "native";
        string? broker = null;
        string? image = null;
        string? casesValue = "memory,sqlite-reopen,entities-memory,entities-sqlite-reopen";
        var samples = 5;
        var idleMs = 1000;
        var timeoutSeconds = 60;
        var pollMs = 10;
        var ui = false;
        string? output = null;

        for (var i = 0; i < args.Length; i++)
        {
            var argument = args[i];
            string name;
            string? inlineValue = null;
            if (argument.StartsWith("--", StringComparison.Ordinal))
            {
                var equals = argument.IndexOf('=');
                if (equals >= 0)
                {
                    name = argument[..equals];
                    inlineValue = argument[(equals + 1)..];
                }
                else
                {
                    name = argument;
                }
            }
            else
            {
                throw new ArgumentException($"Unexpected argument '{argument}'. Use --help.");
            }

            string NextValue()
            {
                if (inlineValue is not null)
                {
                    return inlineValue;
                }

                if (i + 1 >= args.Length)
                {
                    throw new ArgumentException($"{name} requires a value.");
                }

                return args[++i];
            }

            switch (name)
            {
                case "--target":
                    target = NextValue().Trim().ToLowerInvariant();
                    if (target is not ("native" or "tool" or "docker"))
                    {
                        throw new ArgumentException("--target must be native, tool or docker.");
                    }

                    break;
                case "--broker":
                    broker = NextValue();
                    break;
                case "--image":
                    image = NextValue();
                    break;
                case "--cases":
                    casesValue = NextValue();
                    break;
                case "--samples":
                    samples = ParseInt(name, NextValue(), 1, 100);
                    break;
                case "--idle-ms":
                    idleMs = ParseInt(name, NextValue(), 0, 600000);
                    break;
                case "--timeout-seconds":
                    timeoutSeconds = ParseInt(name, NextValue(), 1, 600);
                    break;
                case "--poll-ms":
                    pollMs = ParseInt(name, NextValue(), 1, 5000);
                    break;
                case "--ui":
                    ui = ParseBool(name, NextValue());
                    break;
                case "--output":
                    output = NextValue();
                    break;
                default:
                    throw new ArgumentException($"Unknown option '{name}'. Use --help.");
            }
        }

        if (target is "native" or "tool")
        {
            if (string.IsNullOrWhiteSpace(broker))
            {
                if (target == "native")
                {
                    var repoRoot = FindRepositoryRoot();
                    var executable = OperatingSystem.IsWindows() ? "ServiceBusLite.Native.exe" : "ServiceBusLite.Native";
                    var candidate = repoRoot is null ? null : Path.Combine(repoRoot, "src", "ServiceBusLite.Native", "bin", "Release", "net11.0",
                        System.Runtime.InteropServices.RuntimeInformation.RuntimeIdentifier, "publish", executable);
                    if (candidate is not null && File.Exists(candidate))
                    {
                        broker = candidate;
                    }
                }
                if (string.IsNullOrWhiteSpace(broker))
                {
                    throw new ArgumentException("--broker is required for native/tool targets. Publish or install the broker first.");
                }
            }
            broker = Path.GetFullPath(broker);
            if (!File.Exists(broker))
            {
                throw new ArgumentException($"Broker not found: {broker}");
            }

            if (target == "tool" && !broker.EndsWith(".dll", StringComparison.OrdinalIgnoreCase) &&
                !OperatingSystem.IsWindows() && !IsExecutable(broker))
            {
                throw new ArgumentException($"Installed tool is not executable: {broker}");
            }
        }
        else
        {
            if (string.IsNullOrWhiteSpace(image))
            {
                throw new ArgumentException("--image is required for docker target.");
            }

            image = image.Trim();
        }

        if (string.IsNullOrWhiteSpace(casesValue))
        {
            throw new ArgumentException("--cases must contain at least one case.");
        }

        var cases = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var raw in casesValue.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var normalized = raw.ToLowerInvariant() switch
            {
                "memory" => "memory",
                "sqlite" or "sqlite-reopen" => "sqlite-reopen",
                "entities" or "entities-memory" => "entities-memory",
                "entities-sqlite" or "entities-sqlite-reopen" => "entities-sqlite-reopen",
                _ => throw new ArgumentException($"Unknown case '{raw}'. Use --help.")
            };
            if (seen.Add(normalized))
            {
                cases.Add(normalized);
            }
        }

        return new BenchmarkOptions(target, broker, image, cases, samples, idleMs, timeoutSeconds, pollMs, ui, output);
    }

    private static int ParseInt(string name, string value, int min, int max)
    {
        if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) || parsed < min || parsed > max)
        {
            throw new ArgumentException($"{name} must be an integer from {min} to {max}.");
        }

        return parsed;
    }

    private static bool ParseBool(string name, string value)
    {
        return value.Trim().ToLowerInvariant() switch
        {
            "on" or "true" or "1" or "yes" => true,
            "off" or "false" or "0" or "no" => false,
            _ => throw new ArgumentException($"{name} must be on or off.")
        };
    }

    private static bool IsExecutable(string path)
    {
        if (!OperatingSystem.IsLinux() && !OperatingSystem.IsMacOS())
        {
            return true;
        }

        try
        {
            return (File.GetUnixFileMode(path) & (UnixFileMode.UserExecute | UnixFileMode.GroupExecute | UnixFileMode.OtherExecute)) != 0;
        }
        catch
        {
            return false;
        }
    }

    private static string? FindRepositoryRoot()
    {
        var directory = new DirectoryInfo(Directory.GetCurrentDirectory());
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "ServiceBusLite.slnx")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }
        return null;
    }
}

internal sealed record CaseSpec(string Name, string Storage, int EntityCount, bool UseHundredEntities, bool Initialize)
{
    public static CaseSpec Resolve(string name) => name switch
    {
        "memory" => new CaseSpec(name, "memory", 1, false, false),
        "sqlite-reopen" => new CaseSpec(name, "sqlite", 1, false, true),
        "entities-memory" => new CaseSpec(name, "memory", 100, true, false),
        "entities-sqlite-reopen" => new CaseSpec(name, "sqlite", 100, true, true),
        _ => throw new ArgumentException($"Unknown case '{name}'.")
    };
}

internal sealed class BenchmarkRunner : IDisposable
{
    private readonly BenchmarkOptions _options;
    private readonly string _workRoot;
    private readonly string _configPath;
    private readonly string _runId = Guid.NewGuid().ToString("N")[..12];
    private readonly HttpClient _http;
    private DockerImageInfo? _imageInfo;

    public BenchmarkRunner(BenchmarkOptions options, string workRoot, string configPath)
    {
        _options = options;
        _workRoot = workRoot;
        _configPath = configPath;
        _http = new HttpClient(new SocketsHttpHandler
        {
            ConnectTimeout = TimeSpan.FromMilliseconds(500),
            PooledConnectionLifetime = TimeSpan.FromMinutes(1)
        })
        {
            Timeout = TimeSpan.FromSeconds(2)
        };
    }

    public void Dispose() => _http.Dispose();

    public async Task<BenchmarkReport> RunAsync(CancellationToken cancellationToken)
    {
        var environment = await HostEnvironment.CollectAsync(_options.Target, cancellationToken);
        var artifact = new ArtifactInfo
        {
            Target = _options.Target,
            BrokerPath = _options.Broker,
            Image = _options.Image
        };
        if (_options.Target is "native" or "tool" && _options.Broker is not null)
        {
            var file = new FileInfo(_options.Broker);
            artifact.BrokerBytes = file.Length;
            artifact.BrokerLastWriteUtc = file.LastWriteTimeUtc.ToString("O", CultureInfo.InvariantCulture);
        }
        if (_options.Target == "docker")
        {
            _imageInfo = await DockerRequirements.InspectImageAsync(_options.Image!, cancellationToken);
            artifact.ImageId = _imageInfo.Id;
            artifact.ImageRepoDigests = _imageInfo.RepoDigests;
            artifact.ImageOs = _imageInfo.Os;
            artifact.ImageArchitecture = _imageInfo.Architecture;
            artifact.ImageCreated = _imageInfo.Created;
            artifact.ImageLabels = _imageInfo.Config?.Labels ?? _imageInfo.Labels;
        }

        var report = new BenchmarkReport
        {
            Schema = 1,
            GeneratedAt = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
            Environment = environment,
            Options = new ReportOptions
            {
                Target = _options.Target,
                Broker = _options.Broker,
                Image = _options.Image,
                Cases = _options.Cases,
                Samples = _options.Samples,
                IdleMs = _options.IdleMs,
                TimeoutSeconds = _options.TimeoutSeconds,
                PollMs = _options.PollMs,
                Ui = _options.Ui
            },
            Artifact = artifact
        };

        foreach (var caseName in _options.Cases)
        {
            var spec = CaseSpec.Resolve(caseName);
            report.Cases.Add(await RunCaseAsync(spec, cancellationToken));
        }
        return report;
    }

    private async Task<CaseReport> RunCaseAsync(CaseSpec spec, CancellationToken cancellationToken)
    {
        var caseDirectory = Path.Combine(_workRoot, "cases", spec.Name);
        Directory.CreateDirectory(caseDirectory);
        MakeTraversable(caseDirectory);
        var databasePath = spec.Storage == "sqlite" ? Path.Combine(caseDirectory, "broker.db") : null;
        string? volumeName = null;
        var volumeCreated = false;

        if (_options.Target == "docker" && spec.Storage == "sqlite")
        {
            volumeName = $"sbl-bench-{_runId}-{spec.Name}";
            await DockerRequirements.RunDockerAsync(["volume", "create", volumeName], cancellationToken);
            volumeCreated = true;
        }

        try
        {
            RunSample? setup = null;
            if (spec.Initialize)
            {
                setup = await RunSampleAsync(spec, caseDirectory, databasePath, volumeName, isSetup: true, index: 0, cancellationToken);
            }

            var samples = new List<RunSample>();
            for (var index = 1; index <= _options.Samples; index++)
            {
                samples.Add(await RunSampleAsync(spec, caseDirectory, databasePath, volumeName, isSetup: false, index, cancellationToken));
            }

            long? databaseFootprint = null;
            if (spec.Storage == "sqlite")
            {
                if (_options.Target != "docker" && databasePath is not null)
                {
                    databaseFootprint = SumSqliteFiles(databasePath);
                }
                else
                {
                    databaseFootprint = samples.LastOrDefault()?.SqliteBytes ?? setup?.SqliteBytes;
                }
            }

            return new CaseReport
            {
                Name = spec.Name,
                Storage = spec.Storage,
                EntityCount = spec.EntityCount,
                Config = spec.UseHundredEntities ? "generated-100-queues" : "default-orders",
                Ui = _options.Ui,
                Setup = setup,
                Samples = samples,
                Summary = CaseSummary.From(samples),
                DatabaseFootprintBytes = databaseFootprint
            };
        }
        finally
        {
            if (volumeCreated)
            {
                await DockerRequirements.RemoveVolumeAsync(volumeName!, CancellationToken.None);
            }
        }
    }

    private async Task<RunSample> RunSampleAsync(
        CaseSpec spec,
        string caseDirectory,
        string? databasePath,
        string? volumeName,
        bool isSetup,
        int index,
        CancellationToken cancellationToken)
    {
        BrokerHandle? handle = null;
        try
        {
            handle = _options.Target == "docker"
                ? await LaunchDockerAsync(spec, databasePath, volumeName, cancellationToken)
                : LaunchProcess(spec, caseDirectory, databasePath);

            var healthMs = await WaitForHealthAsync(handle, cancellationToken);
            var firstAmqpMs = await FirstAmqpAsync(handle.AmqpPort, handle.LaunchTimestamp, cancellationToken);
            var postHealthAmqpMs = firstAmqpMs - healthMs;

            if (_options.IdleMs > 0)
            {
                await Task.Delay(_options.IdleMs, cancellationToken);
            }

            var metrics = await handle.ReadMetricsAsync(databasePath, spec.Storage == "sqlite", cancellationToken);
            if (spec.EntityCount == 100)
            {
                await VerifyHundredEntitiesAsync(handle.AdminPort, cancellationToken);
            }

            var stop = await handle.StopAsync(cancellationToken);
            return new RunSample
            {
                Phase = isSetup ? "setup" : "sample",
                Index = index,
                CreateMs = handle.CreateMs,
                LaunchCallMs = handle.LaunchCallMs,
                HealthMs = healthMs,
                FirstAmqpMs = firstAmqpMs,
                PostHealthAmqpMs = postHealthAmqpMs,
                IdleMs = _options.IdleMs,
                ProcessRssBytes = metrics.ProcessRssBytes,
                ProcessPeakRssBytes = metrics.ProcessPeakRssBytes,
                ProcessPssBytes = metrics.ProcessPssBytes,
                ProcessVirtualBytes = metrics.ProcessVirtualBytes,
                ProcessThreads = metrics.ProcessThreads,
                ContainerMemoryBytes = metrics.ContainerMemoryBytes,
                ContainerPeakMemoryBytes = metrics.ContainerPeakMemoryBytes,
                ContainerAnonBytes = metrics.ContainerAnonBytes,
                ContainerFileBytes = metrics.ContainerFileBytes,
                ManagedHeapBytes = null,
                CpuSeconds = metrics.CpuSeconds,
                CpuUserSeconds = metrics.CpuUserSeconds,
                CpuSystemSeconds = metrics.CpuSystemSeconds,
                SqliteBytes = metrics.SqliteBytes,
                ProcessStopMs = stop.ProcessStopMs,
                ForcedStop = stop.ForcedStop,
                ExitCode = stop.ExitCode,
                CleanupMs = stop.CleanupMs,
                TeardownMs = stop.TeardownMs
            };
        }
        finally
        {
            if (handle is not null)
            {
                await handle.CleanupAsync();
            }
        }
    }

    private ProcessBrokerHandle LaunchProcess(CaseSpec spec, string caseDirectory, string? databasePath)
    {
        using var ports = PortReservation.Create();
        var startInfo = new ProcessStartInfo
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
            WorkingDirectory = caseDirectory
        };
        if (_options.Broker!.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
        {
            startInfo.FileName = "dotnet";
            startInfo.ArgumentList.Add(_options.Broker);
        }
        else
        {
            startInfo.FileName = _options.Broker;
        }

        foreach (var key in startInfo.Environment.Keys
                     .Where(key => key.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase))
                     .ToArray())
        {
            startInfo.Environment.Remove(key);
        }

        startInfo.Environment["SERVICEBUSLITE_AMQP_PORT"] = ports.AmqpPort.ToString(CultureInfo.InvariantCulture);
        startInfo.Environment["SERVICEBUSLITE_ADMIN_PORT"] = ports.AdminPort.ToString(CultureInfo.InvariantCulture);
        startInfo.Environment["SERVICEBUSLITE_UI_ENABLED"] = _options.Ui ? "true" : "false";
        startInfo.Environment["DOTNET_NOLOGO"] = "1";
        if (spec.UseHundredEntities)
        {
            startInfo.Environment["SERVICEBUSLITE_CONFIG_PATH"] = _configPath;
        }

        if (databasePath is not null)
        {
            startInfo.Environment["SERVICEBUSLITE_METADATA_PATH"] = databasePath;
        }

        ports.Release();
        return new ProcessBrokerHandle(ports.AmqpPort, ports.AdminPort, startInfo);
    }

    private async Task<DockerBrokerHandle> LaunchDockerAsync(
        CaseSpec spec,
        string? databasePath,
        string? volumeName,
        CancellationToken cancellationToken)
    {
        using var ports = PortReservation.Create();
        var rawContainerName = $"sbl-bench-{_runId}-{spec.Name}-{Guid.NewGuid():N}";
        var containerName = rawContainerName.Length <= 64 ? rawContainerName : rawContainerName[..64];
        var createArguments = new List<string>
        {
            "create",
            "--pull=never",
            "--ulimit", "core=0",
            "--name", containerName,
            "--label", $"servicebus-lite.benchmark.owner={_runId}",
            "--label", $"servicebus-lite.benchmark.case={spec.Name}",
            "-p", $"127.0.0.1:{ports.AdminPort}:5300",
            "-p", $"127.0.0.1:{ports.AmqpPort}:5672",
            "-e", "SERVICEBUSLITE_CONTAINER_BIND=true",
            "-e", $"SERVICEBUSLITE_UI_ENABLED={(_options.Ui ? "true" : "false")}"
        };
        if (spec.UseHundredEntities)
        {
            createArguments.Add("-e");
            createArguments.Add("SERVICEBUSLITE_CONFIG_PATH=/app/Config.json");
            createArguments.Add("-v");
            createArguments.Add($"{_configPath}:/app/Config.json:ro");
        }
        if (spec.Storage == "sqlite")
        {
            if (volumeName is null)
            {
                throw new InvalidOperationException("Docker SQLite case is missing an owned volume.");
            }

            createArguments.Add("-e");
            createArguments.Add("SERVICEBUSLITE_METADATA_PATH=/data/broker.db");
            createArguments.Add("-v");
            createArguments.Add($"{volumeName}:/data");
        }
        createArguments.Add(_options.Image!);

        var createWatch = Stopwatch.StartNew();
        var createOutput = await DockerRequirements.RunDockerAsync(createArguments, cancellationToken);
        var createMs = createWatch.Elapsed.TotalMilliseconds;
        var containerId = createOutput.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries).FirstOrDefault()?.Trim();
        if (string.IsNullOrEmpty(containerId))
        {
            throw new InvalidOperationException("docker create did not return a container id.");
        }

        var handle = new DockerBrokerHandle(containerId, containerName, ports.AmqpPort, ports.AdminPort, createMs);
        try
        {
            ports.Release();
            await handle.StartAsync(cancellationToken);
            return handle;
        }
        catch
        {
            await handle.CleanupAsync();
            throw;
        }
    }

    private async Task<double> WaitForHealthAsync(BrokerHandle handle, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(_options.TimeoutSeconds));
        var token = timeout.Token;
        var healthUrl = $"http://127.0.0.1:{handle.AdminPort}/health";

        try
        {
            while (true)
            {
                token.ThrowIfCancellationRequested();
                if (handle.HasExited)
                {
                    throw new InvalidOperationException($"Broker exited before health. {await handle.DescribeFailureAsync()}");
                }

                try
                {
                    using var response = await _http.GetAsync(healthUrl, HttpCompletionOption.ResponseHeadersRead, token);
                    if (response.StatusCode == HttpStatusCode.OK)
                    {
                        var body = (await response.Content.ReadAsStringAsync(token)).Trim();
                        if (body == "{\"ready\":true}")
                        {
                            return Stopwatch.GetElapsedTime(handle.LaunchTimestamp).TotalMilliseconds;
                        }
                    }
                }
                catch (HttpRequestException) { }
                catch (IOException) { }
                catch (TaskCanceledException) when (!token.IsCancellationRequested) { }

                await Task.Delay(_options.PollMs, token);
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Timed out after {_options.TimeoutSeconds}s waiting for {healthUrl}. {await handle.DescribeFailureAsync()}");
        }
    }

    private static async Task<double> FirstAmqpAsync(int amqpPort, long launchTimestamp, CancellationToken cancellationToken)
    {
        var options = new ServiceBusClientOptions();
        options.RetryOptions.MaxRetries = 0;
        options.RetryOptions.TryTimeout = TimeSpan.FromSeconds(5);
        await using var client = new ServiceBusClient(ConnectionString(amqpPort), options);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        const string body = "synthetic-benchmark";
        await sender.SendMessageAsync(new ServiceBusMessage(body) { MessageId = "startup-probe" }, cancellationToken);
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), cancellationToken);
        if (message is null || message.Body.ToString() != body)
        {
            throw new InvalidOperationException("First AMQP operation did not return the synthetic startup message.");
        }

        await receiver.CompleteMessageAsync(message, cancellationToken);
        return Stopwatch.GetElapsedTime(launchTimestamp).TotalMilliseconds;
    }

    private static async Task VerifyHundredEntitiesAsync(int adminPort, CancellationToken cancellationToken)
    {
        var options = new ServiceBusAdministrationClientOptions();
        options.Retry.MaxRetries = 0;
        options.Retry.NetworkTimeout = TimeSpan.FromSeconds(5);
        var admin = new ServiceBusAdministrationClient(ConnectionString(adminPort), options);
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        await foreach (var queue in admin.GetQueuesAsync(cancellationToken))
        {
            names.Add(queue.Name);
        }

        if (names.Count != 100 || !names.Contains("orders") || !names.Contains("bench-001") || !names.Contains("bench-099"))
        {
            throw new InvalidOperationException($"Expected 100 configured queues, observed {names.Count}.");
        }
    }

    private static string ConnectionString(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private static void MakeTraversable(string path)
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }

        File.SetUnixFileMode(path,
            UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute |
            UnixFileMode.GroupRead | UnixFileMode.GroupExecute |
            UnixFileMode.OtherRead | UnixFileMode.OtherExecute);
    }

    internal static long? SumSqliteFiles(string databasePath)
    {
        long total = 0;
        var found = false;
        foreach (var path in new[] { databasePath, databasePath + "-wal", databasePath + "-shm" })
        {
            try
            {
                var file = new FileInfo(path);
                if (!file.Exists)
                {
                    continue;
                }

                total += file.Length;
                found = true;
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
        }
        return found ? total : null;
    }
}

internal abstract class BrokerHandle
{
    public int AmqpPort { get; protected set; }
    public int AdminPort { get; protected set; }
    public long LaunchTimestamp { get; protected set; }
    public double? CreateMs { get; protected set; }
    public double LaunchCallMs { get; protected set; }
    public virtual bool HasExited => false;

    public abstract Task<BrokerMetrics> ReadMetricsAsync(string? databasePath, bool sqlite, CancellationToken cancellationToken);
    public abstract Task<StopInfo> StopAsync(CancellationToken cancellationToken);
    public abstract Task CleanupAsync();
    public abstract Task<string> DescribeFailureAsync();
}

internal sealed class ProcessBrokerHandle : BrokerHandle
{
    private readonly Process _process;
    private readonly Task<string> _stdout;
    private readonly Task<string> _stderr;
    private StopInfo? _stopInfo;
    private bool _stopped;
    private bool _disposed;

    public ProcessBrokerHandle(int amqpPort, int adminPort, ProcessStartInfo startInfo)
    {
        AmqpPort = amqpPort;
        AdminPort = adminPort;
        LaunchTimestamp = Stopwatch.GetTimestamp();
        var watch = Stopwatch.StartNew();
        _process = Process.Start(startInfo) ?? throw new InvalidOperationException($"Could not start {startInfo.FileName}.");
        LaunchCallMs = watch.Elapsed.TotalMilliseconds;
        _stdout = _process.StandardOutput.ReadToEndAsync();
        _stderr = _process.StandardError.ReadToEndAsync();
    }

    public override bool HasExited
    {
        get
        {
            try { return _process.HasExited; }
            catch { return true; }
        }
    }

    public override async Task<BrokerMetrics> ReadMetricsAsync(string? databasePath, bool sqlite, CancellationToken cancellationToken)
    {
        var pid = _process.Id;
        var status = await ReadProcStatusAsync(pid, cancellationToken);
        var (user, system, total) = ReadProcessCpu(_process);
        long? sqliteBytes = sqlite && databasePath is not null ? BenchmarkRunner.SumSqliteFiles(databasePath) : null;
        return new BrokerMetrics
        {
            ProcessRssBytes = status.RssBytes,
            ProcessPeakRssBytes = status.PeakRssBytes,
            ProcessPssBytes = await TryReadPssAsync(pid, cancellationToken),
            ProcessVirtualBytes = status.VirtualBytes,
            ProcessThreads = status.Threads,
            ProcessCpuSeconds = total,
            ProcessCpuUserSeconds = user,
            ProcessCpuSystemSeconds = system,
            CpuSeconds = total,
            CpuUserSeconds = user,
            CpuSystemSeconds = system,
            SqliteBytes = sqliteBytes
        };
    }

    public override async Task<StopInfo> StopAsync(CancellationToken cancellationToken)
    {
        if (_stopped)
        {
            return _stopInfo!;
        }

        _stopped = true;
        var watch = Stopwatch.StartNew();
        var forced = false;

        if (!HasExited)
        {
            if (OperatingSystem.IsWindows())
            {
                try { _process.Kill(entireProcessTree: true); forced = true; }
                catch (InvalidOperationException) { }
            }
            else
            {
                _ = NativeMethods.Kill(_process.Id, 15);
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeout.CancelAfter(TimeSpan.FromSeconds(10));
                try
                {
                    await _process.WaitForExitAsync(timeout.Token);
                }
                catch (OperationCanceledException)
                {
                    forced = true;
                    try { _process.Kill(entireProcessTree: true); } catch (InvalidOperationException) { }
                    await _process.WaitForExitAsync(CancellationToken.None);
                }
            }
        }

        if (!HasExited)
        {
            try { await _process.WaitForExitAsync(CancellationToken.None); } catch { }
        }
        var stopMs = watch.Elapsed.TotalMilliseconds;
        int? exitCode = null;
        try
        {
            if (_process.HasExited)
            {
                exitCode = _process.ExitCode;
            }
        }
        catch (InvalidOperationException) { }

        await Task.WhenAny(Task.WhenAll(_stdout, _stderr), Task.Delay(250, CancellationToken.None));
        _stopInfo = new StopInfo
        {
            ProcessStopMs = stopMs,
            ForcedStop = forced,
            ExitCode = exitCode,
            CleanupMs = 0,
            TeardownMs = stopMs
        };
        return _stopInfo;
    }

    public override async Task CleanupAsync()
    {
        if (_disposed)
        {
            return;
        }

        try
        {
            if (!HasExited)
            {
                try { _process.Kill(entireProcessTree: true); } catch (InvalidOperationException) { }
                try { await _process.WaitForExitAsync(CancellationToken.None); } catch { }
            }
        }
        finally
        {
            _disposed = true;
            _process.Dispose();
        }
    }

    public override async Task<string> DescribeFailureAsync()
    {
        var output = _stdout.IsCompletedSuccessfully ? await _stdout : "";
        var error = _stderr.IsCompletedSuccessfully ? await _stderr : "";
        string? exit = null;
        try
        {
            if (_process.HasExited)
            {
                exit = _process.ExitCode.ToString(CultureInfo.InvariantCulture);
            }
        }
        catch { }
        return $"exit={exit ?? "running"}; stdout={Truncate(output)}; stderr={Truncate(error)}";
    }

    private static string Truncate(string value)
    {
        value = value.Trim();
        return value.Length <= 1500 ? value : value[..1500] + "...";
    }

    private static (double? User, double? System, double? Total) ReadProcessCpu(Process process)
    {
        try
        {
            process.Refresh();
            var user = process.UserProcessorTime.TotalSeconds;
            var system = process.PrivilegedProcessorTime.TotalSeconds;
            var total = process.TotalProcessorTime.TotalSeconds;
            return (user, system, total);
        }
        catch
        {
            return (null, null, null);
        }
    }

    private static async Task<ProcStatus> ReadProcStatusAsync(int pid, CancellationToken cancellationToken)
    {
        var path = $"/proc/{pid}/status";
        if (OperatingSystem.IsWindows() || !File.Exists(path))
        {
            return default;
        }

        try
        {
            var text = await File.ReadAllTextAsync(path, cancellationToken);
            long? rss = null, peak = null, virt = null;
            int? threads = null;
            foreach (var line in text.Split('\n', StringSplitOptions.RemoveEmptyEntries))
            {
                if (line.StartsWith("VmRSS:", StringComparison.Ordinal))
                {
                    rss = ParseKilobytes(line);
                }
                else if (line.StartsWith("VmHWM:", StringComparison.Ordinal))
                {
                    peak = ParseKilobytes(line);
                }
                else if (line.StartsWith("VmSize:", StringComparison.Ordinal))
                {
                    virt = ParseKilobytes(line);
                }
                else if (line.StartsWith("Threads:", StringComparison.Ordinal))
                {
                    var parts = line.Split(':', 2, StringSplitOptions.TrimEntries);
                    if (parts.Length == 2 && int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var parsed))
                    {
                        threads = parsed;
                    }
                }
            }
            return new ProcStatus(rss, peak, virt, threads);
        }
        catch (IOException) { return default; }
        catch (UnauthorizedAccessException) { return default; }
    }

    private static long? ParseKilobytes(string line)
    {
        var parts = line.Split(':', 2, StringSplitOptions.TrimEntries);
        if (parts.Length != 2)
        {
            return null;
        }

        var number = parts[1].Split(' ', StringSplitOptions.RemoveEmptyEntries)[0];
        return long.TryParse(number, NumberStyles.None, CultureInfo.InvariantCulture, out var value)
            ? value * 1024
            : null;
    }

    private static async Task<long?> TryReadPssAsync(int pid, CancellationToken cancellationToken)
    {
        var path = $"/proc/{pid}/smaps_rollup";
        if (OperatingSystem.IsWindows() || !File.Exists(path))
        {
            return null;
        }

        try
        {
            var text = await File.ReadAllTextAsync(path, cancellationToken);
            foreach (var line in text.Split('\n', StringSplitOptions.RemoveEmptyEntries))
            {
                if (line.StartsWith("Pss:", StringComparison.Ordinal))
                {
                    return ParseKilobytes(line);
                }
            }
        }
        catch (IOException) { }
        catch (UnauthorizedAccessException) { }
        return null;
    }
}

internal sealed class DockerBrokerHandle : BrokerHandle
{
    private readonly string _containerId;
    private readonly string _containerName;
    private readonly double _createMs;
    private StopInfo? _stopInfo;
    private bool _stopped;
    private bool _removed;

    public DockerBrokerHandle(string containerId, string containerName, int amqpPort, int adminPort, double createMs)
    {
        _containerId = containerId;
        _containerName = containerName;
        AmqpPort = amqpPort;
        AdminPort = adminPort;
        CreateMs = createMs;
        _createMs = createMs;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        LaunchTimestamp = Stopwatch.GetTimestamp();
        var watch = Stopwatch.StartNew();
        await DockerRequirements.RunDockerAsync(["start", _containerId], cancellationToken);
        LaunchCallMs = watch.Elapsed.TotalMilliseconds;
        CreateMs = _createMs;
    }

    public override async Task<BrokerMetrics> ReadMetricsAsync(string? databasePath, bool sqlite, CancellationToken cancellationToken)
    {
        var statusText = await DockerRequirements.TryExecAsync(_containerId, ["cat", "/proc/1/status"], cancellationToken);
        var status = ParseStatus(statusText);
        var currentMemory = ParseLong(await DockerRequirements.TryExecAsync(_containerId, ["cat", "/sys/fs/cgroup/memory.current"], cancellationToken));
        var peakMemory = ParseLong(await DockerRequirements.TryExecAsync(_containerId, ["cat", "/sys/fs/cgroup/memory.peak"], cancellationToken));
        var memoryStat = await DockerRequirements.TryExecAsync(_containerId, ["cat", "/sys/fs/cgroup/memory.stat"], cancellationToken);
        var (anon, file, _) = ParseMemoryStat(memoryStat);
        var cpuStat = await DockerRequirements.TryExecAsync(_containerId, ["cat", "/sys/fs/cgroup/cpu.stat"], cancellationToken);
        var (cpuSeconds, cpuUser, cpuSystem) = ParseCpuStat(cpuStat);
        if (currentMemory is null)
        {
            var stats = await DockerRequirements.TryDockerAsync(["stats", "--no-stream", "--format", "{{.MemUsage}}", _containerId], cancellationToken);
            currentMemory = ParseHumanBytes(stats?.Split('/', 2)[0].Trim());
        }

        long? sqliteBytes = null;
        if (sqlite)
        {
            const string script = "for f in /data/broker.db /data/broker.db-wal /data/broker.db-shm; do [ -f \"$f\" ] && stat -c %s \"$f\"; done";
            var bytesText = await DockerRequirements.TryExecAsync(_containerId, ["sh", "-ec", script], cancellationToken);
            if (bytesText is not null)
            {
                long sum = 0;
                var found = false;
                foreach (var line in bytesText.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries))
                {
                    if (long.TryParse(line.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var value))
                    {
                        sum += value;
                        found = true;
                    }
                }
                if (found)
                {
                    sqliteBytes = sum;
                }
            }
        }

        return new BrokerMetrics
        {
            ProcessRssBytes = status.RssBytes,
            ProcessPeakRssBytes = status.PeakRssBytes,
            ProcessPssBytes = null,
            ProcessVirtualBytes = status.VirtualBytes,
            ProcessThreads = status.Threads,
            ContainerMemoryBytes = currentMemory,
            ContainerPeakMemoryBytes = peakMemory,
            ContainerAnonBytes = anon,
            ContainerFileBytes = file,
            CpuSeconds = cpuSeconds,
            CpuUserSeconds = cpuUser,
            CpuSystemSeconds = cpuSystem,
            SqliteBytes = sqliteBytes
        };
    }

    public override async Task<StopInfo> StopAsync(CancellationToken cancellationToken)
    {
        if (_stopped)
        {
            return _stopInfo!;
        }

        _stopped = true;
        var stopWatch = Stopwatch.StartNew();
        var stop = await DockerRequirements.RunDockerAllowFailureAsync(["stop", "--time", "10", _containerId], cancellationToken, 15000);
        var stopMs = stopWatch.Elapsed.TotalMilliseconds;
        var forced = stop.ExitCode != 0 || stopMs >= 9900;
        if (stop.ExitCode != 0)
        {
            forced = true;
            await DockerRequirements.RunDockerAllowFailureAsync(["kill", _containerId], CancellationToken.None, 10000);
        }

        int? exitCode = null;
        var inspect = await DockerRequirements.TryDockerAsync(["inspect", "-f", "{{.State.ExitCode}}", _containerId], CancellationToken.None);
        if (inspect is not null && int.TryParse(inspect.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
        {
            exitCode = parsed;
        }

        if (exitCode == 137)
        {
            forced = true;
        }

        var cleanupWatch = Stopwatch.StartNew();
        await DockerRequirements.RunDockerAllowFailureAsync(["rm", "-f", _containerId], CancellationToken.None, 15000);
        var cleanupMs = cleanupWatch.Elapsed.TotalMilliseconds;
        _removed = true;
        _stopInfo = new StopInfo
        {
            ProcessStopMs = stopMs,
            ForcedStop = forced,
            ExitCode = exitCode,
            CleanupMs = cleanupMs,
            TeardownMs = stopMs + cleanupMs
        };
        return _stopInfo;
    }

    public override async Task CleanupAsync()
    {
        if (_removed)
        {
            return;
        }

        _removed = true;
        await DockerRequirements.RunDockerAllowFailureAsync(["rm", "-f", _containerId], CancellationToken.None, 15000);
    }

    public override async Task<string> DescribeFailureAsync()
    {
        var logs = await DockerRequirements.TryDockerAsync(["logs", "--tail", "40", _containerId], CancellationToken.None, 5000);
        var status = await DockerRequirements.TryDockerAsync(["inspect", "-f", "{{.State.Status}} exit={{.State.ExitCode}}", _containerId], CancellationToken.None, 5000);
        var text = string.IsNullOrWhiteSpace(logs) ? "" : logs.Trim();
        if (text.Length > 1500)
        {
            text = text[..1500] + "...";
        }

        return $"container={_containerName} state={status?.Trim() ?? "unknown"}; logs={text}";
    }

    private static long? ParseLong(string? value)
    {
        if (value is null)
        {
            return null;
        }

        return long.TryParse(value.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) ? parsed : null;
    }

    private static (long? Anon, long? File, long? Slab) ParseMemoryStat(string? text)
    {
        if (text is null)
        {
            return (null, null, null);
        }

        long? anon = null, file = null, slab = null;
        foreach (var line in text.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            var parts = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
            if (parts.Length != 2 || !long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var value))
            {
                continue;
            }

            if (parts[0] == "anon")
            {
                anon = value;
            }
            else if (parts[0] == "file")
            {
                file = value;
            }
            else if (parts[0] == "slab")
            {
                slab = value;
            }
        }
        return (anon, file, slab);
    }

    private static (double? Total, double? User, double? System) ParseCpuStat(string? text)
    {
        if (text is null)
        {
            return (null, null, null);
        }

        double? total = null, user = null, system = null;
        foreach (var line in text.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            var parts = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
            if (parts.Length != 2 || !long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var micros))
            {
                continue;
            }

            if (parts[0] == "usage_usec")
            {
                total = micros / 1_000_000.0;
            }
            else if (parts[0] == "user_usec")
            {
                user = micros / 1_000_000.0;
            }
            else if (parts[0] == "system_usec")
            {
                system = micros / 1_000_000.0;
            }
        }
        return (total, user, system);
    }

    private static long? ParseHumanBytes(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return null;
        }

        var tokens = text.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (tokens.Length < 2 || !double.TryParse(tokens[0], NumberStyles.Float, CultureInfo.InvariantCulture, out var value))
        {
            return null;
        }

        var multiplier = tokens[1] switch
        {
            "B" => 1d,
            "kB" or "KB" => 1000d,
            "KiB" => 1024d,
            "MB" => 1_000_000d,
            "MiB" => 1048576d,
            "GB" => 1_000_000_000d,
            "GiB" => 1073741824d,
            _ => 0d
        };
        return multiplier == 0 ? null : (long)(value * multiplier);
    }

    private static ProcStatus ParseStatus(string? text)
    {
        if (text is null)
        {
            return default;
        }

        long? rss = null, peak = null, virt = null;
        int? threads = null;
        foreach (var line in text.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            if (line.StartsWith("VmRSS:", StringComparison.Ordinal))
            {
                rss = ParseKilobytes(line);
            }
            else if (line.StartsWith("VmHWM:", StringComparison.Ordinal))
            {
                peak = ParseKilobytes(line);
            }
            else if (line.StartsWith("VmSize:", StringComparison.Ordinal))
            {
                virt = ParseKilobytes(line);
            }
            else if (line.StartsWith("Threads:", StringComparison.Ordinal))
            {
                var parts = line.Split(':', 2, StringSplitOptions.TrimEntries);
                if (parts.Length == 2 && int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var parsed))
                {
                    threads = parsed;
                }
            }
        }
        return new ProcStatus(rss, peak, virt, threads);
    }

    private static long? ParseKilobytes(string line)
    {
        var parts = line.Split(':', 2, StringSplitOptions.TrimEntries);
        if (parts.Length != 2)
        {
            return null;
        }

        var number = parts[1].Split(' ', StringSplitOptions.RemoveEmptyEntries)[0];
        return long.TryParse(number, NumberStyles.None, CultureInfo.InvariantCulture, out var value)
            ? value * 1024
            : null;
    }
}

internal readonly record struct ProcStatus(long? RssBytes, long? PeakRssBytes, long? VirtualBytes, int? Threads);

internal sealed class BrokerMetrics
{
    public long? ProcessRssBytes { get; init; }
    public long? ProcessPeakRssBytes { get; init; }
    public long? ProcessPssBytes { get; init; }
    public long? ProcessVirtualBytes { get; init; }
    public int? ProcessThreads { get; init; }
    public long? ContainerMemoryBytes { get; init; }
    public long? ContainerPeakMemoryBytes { get; init; }
    public long? ContainerAnonBytes { get; init; }
    public long? ContainerFileBytes { get; init; }
    public double? ProcessCpuSeconds { get; init; }
    public double? ProcessCpuUserSeconds { get; init; }
    public double? ProcessCpuSystemSeconds { get; init; }
    public double? CpuSeconds { get; init; }
    public double? CpuUserSeconds { get; init; }
    public double? CpuSystemSeconds { get; init; }
    public long? SqliteBytes { get; init; }
}

internal sealed class StopInfo
{
    public double ProcessStopMs { get; init; }
    public bool ForcedStop { get; init; }
    public int? ExitCode { get; init; }
    public double CleanupMs { get; init; }
    public double TeardownMs { get; init; }
}

internal sealed class PortReservation : IDisposable
{
    private readonly TcpListener _amqp;
    private readonly TcpListener _admin;
    private bool _released;

    private PortReservation(TcpListener amqp, TcpListener admin)
    {
        _amqp = amqp;
        _admin = admin;
        AmqpPort = ((IPEndPoint)amqp.LocalEndpoint).Port;
        AdminPort = ((IPEndPoint)admin.LocalEndpoint).Port;
    }

    public int AmqpPort { get; }
    public int AdminPort { get; }

    public static PortReservation Create()
    {
        while (true)
        {
            var amqp = new TcpListener(IPAddress.Loopback, 0);
            var admin = new TcpListener(IPAddress.Loopback, 0);
            try
            {
                amqp.Start();
                admin.Start();
                var reservation = new PortReservation(amqp, admin);
                if (reservation.AmqpPort != reservation.AdminPort && reservation.AmqpPort > 0 && reservation.AdminPort > 0)
                {
                    return reservation;
                }
            }
            catch
            {
                amqp.Stop();
                admin.Stop();
                throw;
            }
            amqp.Stop();
            admin.Stop();
        }
    }

    public void Release()
    {
        if (_released)
        {
            return;
        }

        _released = true;
        try { _amqp.Stop(); } catch { }
        try { _admin.Stop(); } catch { }
    }

    public void Dispose() => Release();
}

internal static class DockerRequirements
{
    private static readonly JsonSerializerOptions ImageJsonOptions = new() { PropertyNameCaseInsensitive = true };

    public static async Task CheckImageAsync(string image, CancellationToken cancellationToken)
    {
        var result = await RunDockerAllowFailureAsync(["image", "inspect", "--format", "{{.Id}}", image], cancellationToken, 15000);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException($"Local Docker image '{image}' was not found. Build or load it locally first; this benchmark never pulls images.");
        }
    }

    public static async Task<DockerImageInfo> InspectImageAsync(string image, CancellationToken cancellationToken)
    {
        var shape = await RunDockerAsync(["image", "inspect", "--format", "{{json .}}", image], cancellationToken);
        var info = JsonSerializer.Deserialize<DockerImageInfo>(shape, ImageJsonOptions)
                   ?? throw new InvalidOperationException($"Could not read metadata for image '{image}'.");
        info.RepoDigests ??= [];
        info.Labels ??= [];
        return info;
    }

    public static Task<string> RunDockerAsync(IEnumerable<string> arguments, CancellationToken cancellationToken) =>
        RunDockerAsync(arguments, 120000, cancellationToken);

    private static async Task<string> RunDockerAsync(IEnumerable<string> arguments, int timeoutMs, CancellationToken cancellationToken)
    {
        var result = await RunDockerAllowFailureAsync(arguments, cancellationToken, timeoutMs);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException($"docker {arguments.FirstOrDefault()} failed ({result.ExitCode}): {Trim(result.Stderr + result.Stdout)}");
        }

        return result.Stdout;
    }

    public static async Task<CommandResult> RunDockerAllowFailureAsync(IEnumerable<string> arguments, CancellationToken cancellationToken, int timeoutMs = 120000)
    {
        var list = arguments.ToList();
        var startInfo = new ProcessStartInfo("docker")
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true
        };
        foreach (var argument in list)
        {
            startInfo.ArgumentList.Add(argument);
        }

        Process process;
        try
        {
            process = Process.Start(startInfo) ?? throw new InvalidOperationException("Could not start docker.");
        }
        catch (System.ComponentModel.Win32Exception ex)
        {
            throw new InvalidOperationException("Docker CLI was not found.", ex);
        }

        using (process)
        {
            var stdoutTask = process.StandardOutput.ReadToEndAsync();
            var stderrTask = process.StandardError.ReadToEndAsync();
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(timeoutMs);
            try
            {
                await process.WaitForExitAsync(timeout.Token);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                try { process.Kill(entireProcessTree: true); } catch { }
                await process.WaitForExitAsync(CancellationToken.None);
                return new CommandResult(-1, await stdoutTask, await stderrTask + " (timeout)");
            }
            catch (OperationCanceledException)
            {
                try { process.Kill(entireProcessTree: true); } catch { }
                await process.WaitForExitAsync(CancellationToken.None);
                throw;
            }
            return new CommandResult(process.ExitCode, await stdoutTask, await stderrTask);
        }
    }

    public static async Task<string?> TryDockerAsync(IEnumerable<string> arguments, CancellationToken cancellationToken, int timeoutMs = 5000)
    {
        var result = await RunDockerAllowFailureAsync(arguments, cancellationToken, timeoutMs);
        return result.ExitCode == 0 ? result.Stdout : null;
    }

    public static async Task<string?> TryExecAsync(string containerId, IEnumerable<string> command, CancellationToken cancellationToken)
    {
        var arguments = new List<string> { "exec", containerId };
        arguments.AddRange(command);
        return await TryDockerAsync(arguments, cancellationToken, 5000);
    }

    public static async Task RemoveVolumeAsync(string volumeName, CancellationToken cancellationToken)
    {
        var result = await RunDockerAllowFailureAsync(["volume", "rm", volumeName], cancellationToken, 15000);
        if (result.ExitCode != 0 && !(result.Stderr + result.Stdout).Contains("no such volume", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"Could not remove owned Docker volume '{volumeName}': {Trim(result.Stderr + result.Stdout)}");
        }
    }

    private static string Trim(string value)
    {
        value = value.Trim();
        return value.Length <= 1500 ? value : value[..1500] + "...";
    }
}

internal sealed class DockerImageInfo
{
    public string? Id { get; set; }
    public List<string>? RepoDigests { get; set; }
    public string? Os { get; set; }
    public string? Architecture { get; set; }
    public string? Created { get; set; }
    public Dictionary<string, string>? Labels { get; set; }
    public DockerImageConfig? Config { get; set; }
}

internal sealed class DockerImageConfig
{
    public Dictionary<string, string>? Labels { get; set; }
}

internal sealed record CommandResult(int ExitCode, string Stdout, string Stderr);

internal static class HostEnvironment
{
    public static async Task<EnvironmentInfo> CollectAsync(string target, CancellationToken cancellationToken)
    {
        string? sdk = null;
        try
        {
            var result = await RunAsync("dotnet", ["--version"], 5000, cancellationToken);
            if (result.ExitCode == 0)
            {
                sdk = result.Stdout.Trim();
            }
        }
        catch { }

        string? docker = null;
        if (target == "docker")
        {
            try
            {
                var result = await RunAsync("docker", ["version", "--format", "{{.Server.Version}}"], 5000, cancellationToken);
                if (result.ExitCode == 0)
                {
                    docker = result.Stdout.Trim();
                }
            }
            catch { }
        }

        string? kernel = null;
        try
        {
            var result = await RunAsync("uname", ["-srm"], 5000, cancellationToken);
            if (result.ExitCode == 0)
            {
                kernel = result.Stdout.Trim();
            }
        }
        catch { }

        string? cpuModel = null;
        try
        {
            if (File.Exists("/proc/cpuinfo"))
            {
                cpuModel = File.ReadLines("/proc/cpuinfo")
                    .FirstOrDefault(line => line.StartsWith("model name", StringComparison.Ordinal))
                    ?.Split(':', 2, StringSplitOptions.TrimEntries)
                    .LastOrDefault();
            }
        }
        catch { }

        string? gitRevision = null;
        var repoRoot = FindRepositoryRoot();
        if (repoRoot is not null)
        {
            try
            {
                var result = await RunAsync("git", ["-C", repoRoot, "rev-parse", "HEAD"], 5000, cancellationToken);
                if (result.ExitCode == 0)
                {
                    gitRevision = result.Stdout.Trim();
                }
            }
            catch { }
        }

        return new EnvironmentInfo
        {
            Os = RuntimeInformation.OSDescription,
            OsArchitecture = RuntimeInformation.OSArchitecture.ToString(),
            ProcessArchitecture = RuntimeInformation.ProcessArchitecture.ToString(),
            Framework = RuntimeInformation.FrameworkDescription,
            RuntimeVersion = Environment.Version.ToString(),
            DotnetSdkVersion = sdk,
            DockerServerVersion = docker,
            ProcessorCount = Environment.ProcessorCount,
            CpuModel = cpuModel,
            Kernel = kernel,
            GitRevision = gitRevision
        };
    }

    private static async Task<CommandResult> RunAsync(string file, IReadOnlyList<string> arguments, int timeoutMs, CancellationToken cancellationToken)
    {
        var startInfo = new ProcessStartInfo(file)
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true
        };
        foreach (var argument in arguments)
        {
            startInfo.ArgumentList.Add(argument);
        }

        using var process = Process.Start(startInfo) ?? throw new InvalidOperationException($"Could not start {file}.");
        var stdout = process.StandardOutput.ReadToEndAsync(CancellationToken.None);
        var stderr = process.StandardError.ReadToEndAsync(CancellationToken.None);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(timeoutMs);
        await process.WaitForExitAsync(timeout.Token);
        return new CommandResult(process.ExitCode, await stdout, await stderr);
    }

    private static string? FindRepositoryRoot()
    {
        var directory = new DirectoryInfo(Directory.GetCurrentDirectory());
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "ServiceBusLite.slnx")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }
        return null;
    }
}

internal static class NativeMethods
{
    [DllImport("libc", EntryPoint = "kill", SetLastError = true)]
    internal static extern int Kill(int processId, int signal);
}

internal sealed class Stats
{
    public int Count { get; init; }
    public double Min { get; init; }
    public double Median { get; init; }
    public double P95 { get; init; }
    public double Max { get; init; }

    public static Stats? From(IEnumerable<double?> values)
    {
        var list = values.Where(value => value.HasValue).Select(value => value!.Value).OrderBy(value => value).ToArray();
        if (list.Length == 0)
        {
            return null;
        }

        var median = list.Length % 2 == 1
            ? list[list.Length / 2]
            : (list[list.Length / 2 - 1] + list[list.Length / 2]) / 2.0;
        var p95Index = Math.Clamp((int)Math.Ceiling(0.95 * list.Length) - 1, 0, list.Length - 1);
        return new Stats
        {
            Count = list.Length,
            Min = list[0],
            Median = median,
            P95 = list[p95Index],
            Max = list[^1]
        };
    }
}

internal sealed class CaseSummary
{
    public Stats? HealthMs { get; init; }
    public Stats? FirstAmqpMs { get; init; }
    public Stats? PostHealthAmqpMs { get; init; }
    public Stats? CreateMs { get; init; }
    public Stats? LaunchCallMs { get; init; }
    public Stats? IdleProcessRssBytes { get; init; }
    public Stats? PeakProcessRssBytes { get; init; }
    public Stats? IdleProcessPssBytes { get; init; }
    public Stats? IdleContainerMemoryBytes { get; init; }
    public Stats? PeakContainerMemoryBytes { get; init; }
    public Stats? ContainerAnonBytes { get; init; }
    public Stats? ContainerFileBytes { get; init; }
    public Stats? CpuSeconds { get; init; }
    public Stats? ProcessStopMs { get; init; }
    public Stats? CleanupMs { get; init; }
    public Stats? TeardownMs { get; init; }
    public Stats? SqliteBytes { get; init; }

    public static CaseSummary From(IEnumerable<RunSample> samples)
    {
        var list = samples.ToList();
        return new CaseSummary
        {
            HealthMs = Stats.From(list.Select(sample => (double?)sample.HealthMs)),
            FirstAmqpMs = Stats.From(list.Select(sample => (double?)sample.FirstAmqpMs)),
            PostHealthAmqpMs = Stats.From(list.Select(sample => (double?)sample.PostHealthAmqpMs)),
            CreateMs = Stats.From(list.Select(sample => sample.CreateMs)),
            LaunchCallMs = Stats.From(list.Select(sample => (double?)sample.LaunchCallMs)),
            IdleProcessRssBytes = Stats.From(list.Select(sample => (double?)sample.ProcessRssBytes)),
            PeakProcessRssBytes = Stats.From(list.Select(sample => (double?)sample.ProcessPeakRssBytes)),
            IdleProcessPssBytes = Stats.From(list.Select(sample => (double?)sample.ProcessPssBytes)),
            IdleContainerMemoryBytes = Stats.From(list.Select(sample => (double?)sample.ContainerMemoryBytes)),
            PeakContainerMemoryBytes = Stats.From(list.Select(sample => (double?)sample.ContainerPeakMemoryBytes)),
            ContainerAnonBytes = Stats.From(list.Select(sample => (double?)sample.ContainerAnonBytes)),
            ContainerFileBytes = Stats.From(list.Select(sample => (double?)sample.ContainerFileBytes)),
            CpuSeconds = Stats.From(list.Select(sample => sample.CpuSeconds)),
            ProcessStopMs = Stats.From(list.Select(sample => (double?)sample.ProcessStopMs)),
            CleanupMs = Stats.From(list.Select(sample => (double?)sample.CleanupMs)),
            TeardownMs = Stats.From(list.Select(sample => (double?)sample.TeardownMs)),
            SqliteBytes = Stats.From(list.Select(sample => (double?)sample.SqliteBytes))
        };
    }
}

internal sealed class BenchmarkReport
{
    public int Schema { get; init; }
    public string GeneratedAt { get; init; } = "";
    public EnvironmentInfo Environment { get; init; } = new();
    public ReportOptions Options { get; init; } = new();
    public ArtifactInfo Artifact { get; init; } = new();
    public List<CaseReport> Cases { get; init; } = [];
}

internal sealed class ReportOptions
{
    public string Target { get; init; } = "";
    public string? Broker { get; init; }
    public string? Image { get; init; }
    public IReadOnlyList<string> Cases { get; init; } = [];
    public int Samples { get; init; }
    public int IdleMs { get; init; }
    public int TimeoutSeconds { get; init; }
    public int PollMs { get; init; }
    public bool Ui { get; init; }
}

internal sealed class ArtifactInfo
{
    public string Target { get; init; } = "";
    public string? BrokerPath { get; init; }
    public long? BrokerBytes { get; set; }
    public string? BrokerLastWriteUtc { get; set; }
    public string? Image { get; init; }
    public string? ImageId { get; set; }
    public List<string>? ImageRepoDigests { get; set; }
    public string? ImageOs { get; set; }
    public string? ImageArchitecture { get; set; }
    public string? ImageCreated { get; set; }
    public Dictionary<string, string>? ImageLabels { get; set; }
}

internal sealed class EnvironmentInfo
{
    public string Os { get; init; } = "";
    public string OsArchitecture { get; init; } = "";
    public string ProcessArchitecture { get; init; } = "";
    public string Framework { get; init; } = "";
    public string RuntimeVersion { get; init; } = "";
    public string? DotnetSdkVersion { get; init; }
    public string? DockerServerVersion { get; init; }
    public int ProcessorCount { get; init; }
    public string? CpuModel { get; init; }
    public string? Kernel { get; init; }
    public string? GitRevision { get; init; }
}

internal sealed class CaseReport
{
    public string Name { get; init; } = "";
    public string Storage { get; init; } = "";
    public int EntityCount { get; init; }
    public string Config { get; init; } = "";
    public bool Ui { get; init; }
    public RunSample? Setup { get; init; }
    public List<RunSample> Samples { get; init; } = [];
    public CaseSummary Summary { get; init; } = new();
    public long? DatabaseFootprintBytes { get; init; }
}

internal sealed class RunSample
{
    public string Phase { get; init; } = "sample";
    public int Index { get; init; }
    public double? CreateMs { get; init; }
    public double LaunchCallMs { get; init; }
    public double HealthMs { get; init; }
    public double FirstAmqpMs { get; init; }
    public double PostHealthAmqpMs { get; init; }
    public int IdleMs { get; init; }
    public long? ProcessRssBytes { get; init; }
    public long? ProcessPeakRssBytes { get; init; }
    public long? ProcessPssBytes { get; init; }
    public long? ProcessVirtualBytes { get; init; }
    public int? ProcessThreads { get; init; }
    public long? ContainerMemoryBytes { get; init; }
    public long? ContainerPeakMemoryBytes { get; init; }
    public long? ContainerAnonBytes { get; init; }
    public long? ContainerFileBytes { get; init; }
    public long? ManagedHeapBytes { get; init; }
    public double? CpuSeconds { get; init; }
    public double? CpuUserSeconds { get; init; }
    public double? CpuSystemSeconds { get; init; }
    public long? SqliteBytes { get; init; }
    public double ProcessStopMs { get; init; }
    public bool ForcedStop { get; init; }
    public int? ExitCode { get; init; }
    public double CleanupMs { get; init; }
    public double TeardownMs { get; init; }
}
