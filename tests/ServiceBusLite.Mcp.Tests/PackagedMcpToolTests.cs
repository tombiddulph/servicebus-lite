using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Xml.Linq;
using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

public sealed class PackagedMcpToolTests
{
    private const string SmokeVersionVariable = "SERVICEBUSLITE_MCP_SMOKE_VERSION";
    private const string SmokeBrokerVariable = "SERVICEBUSLITE_MCP_SMOKE_BROKER";
    private const string SmokeToolVariable = "SERVICEBUSLITE_MCP_SMOKE_TOOL";
    private const string SmokeBrokerPackageVariable = "SERVICEBUSLITE_MCP_SMOKE_BROKER_PACKAGE";
    private const string SmokeMcpPackageVariable = "SERVICEBUSLITE_MCP_SMOKE_MCP_PACKAGE";

    [Fact]
    public async Task Installed_tool_uses_real_broker_with_Explorer_restart_protocol_only_stdout_and_clean_exit()
    {
        var directory = Directory.CreateTempSubdirectory("sbl-mcp-package-");
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(5));
        var ct = timeout.Token;
        try
        {
            var paths = await PrepareInstalledToolsAsync(directory, ct);
            await InspectPackagesAsync(paths, ct);
            timeout.CancelAfter(TimeSpan.FromSeconds(120));

            var instance = "mcp" + Guid.NewGuid().ToString("N")[..12];
            var (amqpPort, adminPort) = FreePorts();
            await using var broker = new BrokerProcess(
                paths.Broker, directory.FullName, instance, amqpPort, adminPort);
            await broker.StartAsync(ct);

            var transport = new InstalledStdioTransport(paths.Tool, instance);
            await using var client = await McpClient.CreateAsync(transport, new McpClientOptions
            {
                ClientInfo = new Implementation { Name = "ServiceBusLite.Mcp.PackagingSmoke", Version = "1.0.0" },
                InitializationTimeout = TimeSpan.FromSeconds(15)
            }, cancellationToken: ct);

            Assert.Equal("ServiceBusLite.Mcp", client.ServerInfo.Name);
            Assert.Equal(paths.Version, client.ServerInfo.Version);
            var tools = await client.ListToolsAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(15), ct);
            var namespaceTool = Assert.Single(tools, tool => tool.Name == "get_namespace");
            Assert.True(namespaceTool.ProtocolTool.Annotations?.ReadOnlyHint);

            AssertNamespace(await CallGetNamespaceAsync(client, ct), paths.Version, "in-memory");

            // The installed MCP tool must remain usable while the standalone Explorer is connected
            // to the same real broker and local management instance.
            await using (var explorer = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
            {
                Port = 0,
                LocalManagement = new LocalManagementClientOptions
                {
                    Instance = instance,
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    RequestTimeout = TimeSpan.FromSeconds(10)
                }
            }))
            {
                using var http = new HttpClient { BaseAddress = explorer.Endpoint };
                using var health = await http.GetAsync("/health", ct);
                health.EnsureSuccessStatusCode();
                AssertNamespace(await CallGetNamespaceAsync(client, ct), paths.Version, "in-memory");
            }

            await broker.StopAsync(ct);
            var unavailable = McpTestProtocol.AssertError(await CallGetNamespaceAsync(client, ct));
            // A hard kill can leave the discovery descriptor until the broker restarts.
            // The connection attempt must still end within the MCP deadline.
            using var failure = JsonDocument.Parse(unavailable);
            Assert.True(failure.RootElement.GetProperty("code").GetString() is "unavailable" or "deadline");

            await broker.RestartAsync(ct);
            AssertNamespace(await CallGetNamespaceAsync(client, ct), paths.Version, "in-memory");

            await client.DisposeAsync();
            await transport.EnsureShutdownAsync(ct);

            Assert.NotNull(transport.ExitCode);
            Assert.Equal(0, transport.ExitCode);
            Assert.False(transport.TimedOut);
            Assert.Null(transport.ProtocolError);
            Assert.NotEmpty(transport.StandardOutputLines);
            foreach (var line in transport.StandardOutputLines)
            {
                using var document = JsonDocument.Parse(line);
                Assert.Equal(JsonValueKind.Object, document.RootElement.ValueKind);
                Assert.Equal("2.0", document.RootElement.GetProperty("jsonrpc").GetString());
                Assert.True(
                    document.RootElement.TryGetProperty("id", out _) ||
                    document.RootElement.TryGetProperty("method", out _),
                    "MCP stdout contained a JSON value that is not a protocol message.");
            }

            Assert.DoesNotContain("SharedAccessKey", transport.StandardError, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("management-v1", transport.StandardError, StringComparison.OrdinalIgnoreCase);
        }
        finally
        {
            for (var attempt = 0; ; attempt++)
            {
                try
                {
                    if (directory.Exists)
                    {
                        directory.Delete(recursive: true);
                    }

                    break;
                }
                catch (IOException) when (attempt < 3)
                {
                    await Task.Delay(250);
                }
                catch (UnauthorizedAccessException) when (attempt < 3)
                {
                    await Task.Delay(250);
                }
            }
        }
    }

    private static async Task<InstalledPaths> PrepareInstalledToolsAsync(
        DirectoryInfo directory, CancellationToken ct)
    {
        var root = FindRepositoryRoot();
        var version = PackageVersion(root);
        var supplied = new[]
        {
            Environment.GetEnvironmentVariable(SmokeToolVariable),
            Environment.GetEnvironmentVariable(SmokeBrokerVariable),
            Environment.GetEnvironmentVariable(SmokeMcpPackageVariable),
            Environment.GetEnvironmentVariable(SmokeBrokerPackageVariable)
        };
        if (supplied.Any(value => !string.IsNullOrWhiteSpace(value)))
        {
            Assert.All(supplied, value => Assert.False(string.IsNullOrWhiteSpace(value)));
            var suppliedVersion = Environment.GetEnvironmentVariable(SmokeVersionVariable);
            Assert.Equal(version, suppliedVersion);
            var paths = new InstalledPaths(
                version,
                Path.GetFullPath(supplied[0]!),
                Path.GetFullPath(supplied[1]!),
                Path.GetFullPath(supplied[2]!),
                Path.GetFullPath(supplied[3]!));
            Assert.True(File.Exists(paths.Tool), $"Missing installed MCP tool: {paths.Tool}");
            Assert.True(File.Exists(paths.Broker), $"Missing installed broker tool: {paths.Broker}");
            Assert.True(File.Exists(paths.McpPackage), $"Missing MCP package: {paths.McpPackage}");
            Assert.True(File.Exists(paths.BrokerPackage), $"Missing broker package: {paths.BrokerPackage}");
            return paths;
        }

        var feed = directory.CreateSubdirectory("feed").FullName;
        var work = directory.CreateSubdirectory("pack-work").FullName;
        await PackAsync(root, "src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj",
            feed, Path.Combine(work, "broker"), directory.FullName, ct);
        await PackAsync(root, "src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj",
            feed, Path.Combine(work, "mcp"), directory.FullName, ct);
        var brokerPackage = Path.Combine(feed, $"ServiceBusLite.{version}.nupkg");
        var mcpPackage = Path.Combine(feed, $"ServiceBusLite.Mcp.{version}.nupkg");
        Assert.True(File.Exists(brokerPackage), $"Missing packed broker package: {brokerPackage}");
        Assert.True(File.Exists(mcpPackage), $"Missing packed MCP package: {mcpPackage}");

        await InstallToolAsync(directory, "ServiceBusLite", version, feed,
            Path.Combine(directory.FullName, "broker"), ct);
        await InstallToolAsync(directory, "ServiceBusLite.Mcp", version, feed,
            Path.Combine(directory.FullName, "mcp"), ct);
        var suffix = OperatingSystem.IsWindows() ? ".exe" : "";
        return new InstalledPaths(
            version,
            Path.Combine(directory.FullName, "mcp", "servicebus-lite-mcp" + suffix),
            Path.Combine(directory.FullName, "broker", "servicebus-lite" + suffix),
            mcpPackage,
            brokerPackage);
    }

    private static async Task PackAsync(
        string root, string project, string feed, string artifacts, string workingDirectory,
        CancellationToken ct)
    {
        // The test project's restore has already populated the NuGet cache. Keep the pack offline.
        var start = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = root,
            ArgumentList =
            {
                "pack", project, "-c", "Release", "-warnaserror", "--disable-build-servers",
                "--artifacts-path", artifacts, "-o", feed,
                "-p:DebugType=None", "-p:ContinuousIntegrationBuild=true",
                $"-p:RestoreSources={feed}"
            }
        };
        var result = await RunProcessAsync(start, ct);
        Assert.True(result.ExitCode == 0, $"Pack failed for {project}: {result.Output}{result.Error}");
    }

    private static async Task InstallToolAsync(
        DirectoryInfo directory, string packageId, string version, string feed, string toolPath,
        CancellationToken ct)
    {
        var start = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = directory.FullName,
            ArgumentList =
            {
                "tool", "install", packageId, "--version", version, "--source", feed,
                "--tool-path", toolPath
            }
        };
        start.Environment["DOTNET_CLI_HOME"] = directory.FullName;
        start.Environment["DOTNET_GENERATE_ASPNET_CERTIFICATE"] = "false";
        start.Environment["DOTNET_NOLOGO"] = "1";
        start.Environment["NUGET_PACKAGES"] = Path.Combine(directory.FullName, "packages");
        var result = await RunProcessAsync(start, ct);
        Assert.True(result.ExitCode == 0, $"Tool install failed for {packageId}: {result.Output}{result.Error}");
    }

    private static async Task InspectPackagesAsync(InstalledPaths paths, CancellationToken ct)
    {
        var root = FindRepositoryRoot();
        await InspectMcpPackageAsync(paths, root, ct);
        await InspectBrokerPackageAsync(paths, root, ct);
    }

    private static async Task InspectMcpPackageAsync(
        InstalledPaths paths, string root, CancellationToken ct)
    {
        using var archive = ZipFile.OpenRead(paths.McpPackage);
        var entries = archive.Entries.Select(entry => entry.FullName).ToHashSet(StringComparer.Ordinal);
        var nuspec = ReadEntry(archive, "ServiceBusLite.Mcp.nuspec");
        var metadata = ParseMetadata(nuspec, "ServiceBusLite.Mcp", paths.Version);
        Assert.Equal("Apache-2.0", metadata.License);
        Assert.Equal("expression", metadata.LicenseType);
        Assert.Equal("README.md", metadata.Readme);
        Assert.Contains("DotnetTool", metadata.PackageTypes);

        foreach (var required in new[]
        {
            "tools/net11.0/any/ServiceBusLite.Mcp.dll",
            "tools/net11.0/any/ServiceBusLite.Mcp.runtimeconfig.json",
            "tools/net11.0/any/ServiceBusLite.Mcp.deps.json",
            "tools/net11.0/any/ServiceBusLite.Management.dll",
            "tools/net11.0/any/ModelContextProtocol.dll",
            "tools/net11.0/any/ModelContextProtocol.Core.dll",
            "tools/net11.0/any/Microsoft.Extensions.Hosting.dll",
            "tools/net11.0/any/Microsoft.Extensions.AI.Abstractions.dll",
            "tools/net11.0/any/DotnetToolSettings.xml"
        })
        {
            Assert.Contains(required, entries);
        }

        foreach (var marker in new[]
        {
            "ServiceBusLite.Native", "ServiceBusLite.Broker", "ServiceBusLite.Tool",
            "ServiceBusLite.Explorer", "Microsoft.Azure.Amqp", "Amqp.Net.dll", "AMQPNetLite",
            "Microsoft.Data.Sqlite", "SQLitePCLRaw", "OpenTelemetry", "wwwroot", "json-editor.js"
        })
        {
            Assert.DoesNotContain(entries, entry => entry.Contains(marker, StringComparison.OrdinalIgnoreCase));
        }

        Assert.DoesNotContain(entries, entry => entry.EndsWith(".pdb", StringComparison.OrdinalIgnoreCase));
        await AssertRootFilesAsync(archive, root, "src/ServiceBusLite.Mcp/README.md", ct);
        var settings = ParseXml(ReadEntry(archive, "tools/net11.0/any/DotnetToolSettings.xml"));
        var command = Assert.Single(
            settings.Descendants(), element => element.Name.LocalName == "Command");
        Assert.Equal("servicebus-lite-mcp", (string?)command.Attribute("Name"));
        Assert.Equal("ServiceBusLite.Mcp.dll", (string?)command.Attribute("EntryPoint"));
        Assert.Equal("dotnet", (string?)command.Attribute("Runner"));
    }

    private static async Task InspectBrokerPackageAsync(
        InstalledPaths paths, string root, CancellationToken ct)
    {
        using var archive = ZipFile.OpenRead(paths.BrokerPackage);
        var entries = archive.Entries.Select(entry => entry.FullName).ToHashSet(StringComparer.Ordinal);
        var metadata = ParseMetadata(
            ReadEntry(archive, "ServiceBusLite.nuspec"), "ServiceBusLite", paths.Version);
        Assert.Equal("Apache-2.0", metadata.License);
        Assert.Equal("expression", metadata.LicenseType);
        Assert.Equal("README.md", metadata.Readme);
        Assert.Contains("tools/net11.0/any/ServiceBusLite.Tool.dll", entries);
        foreach (var marker in new[]
        {
            "ServiceBusLite.Mcp", "ModelContextProtocol", "Microsoft.Extensions.AI",
            "Microsoft.Extensions.Hosting"
        })
        {
            Assert.DoesNotContain(entries, entry => entry.Contains(marker, StringComparison.OrdinalIgnoreCase));
        }

        await AssertRootFilesAsync(archive, root, "src/ServiceBusLite.Tool/README.md", ct);
    }

    private static async Task AssertRootFilesAsync(
        ZipArchive archive, string root, string readmeSource, CancellationToken ct)
    {
        Assert.Equal(await File.ReadAllBytesAsync(Path.Combine(root, readmeSource), ct),
            ReadEntry(archive, "README.md"));
        Assert.Equal(await File.ReadAllBytesAsync(Path.Combine(root, "LICENSE"), ct),
            ReadEntry(archive, "LICENSE"));
        Assert.Equal(await File.ReadAllBytesAsync(Path.Combine(root, "THIRD-PARTY-NOTICES.md"), ct),
            ReadEntry(archive, "THIRD-PARTY-NOTICES.md"));
    }

    private static byte[] ReadEntry(ZipArchive archive, string name)
    {
        var entry = archive.GetEntry(name);
        Assert.NotNull(entry);
        using var stream = entry!.Open();
        using var memory = new MemoryStream();
        stream.CopyTo(memory);
        return memory.ToArray();
    }

    private static XDocument ParseXml(byte[] data)
    {
        using var stream = new MemoryStream(data);
        return XDocument.Load(stream);
    }

    private static PackageMetadata ParseMetadata(byte[] data, string id, string version)
    {
        var document = ParseXml(data);
        var root = document.Root!;
        var ns = root.Name.Namespace;
        var metadata = root.Element(ns + "metadata")!;
        string Child(string name) => (string?)metadata.Element(ns + name) ?? "";
        var license = metadata.Element(ns + "license");
        var packageTypes = metadata.Descendants(ns + "packageType")
            .Select(element => (string?)element.Attribute("name") ?? "")
            .ToArray();
        Assert.Equal(id, Child("id"));
        Assert.Equal(version, Child("version"));
        return new PackageMetadata(
            Child("id"), Child("version"), Child("readme"),
            (string?)license?.Attribute("type") ?? "", license?.Value ?? "",
            packageTypes);
    }

    private static JsonElement AssertNamespace(
        CallToolResult result, string version, string storageMode)
    {
        var root = McpTestProtocol.AssertNamespaceSuccess(result);
        Assert.True(root.GetProperty("ready").GetBoolean());
        Assert.Equal(version, root.GetProperty("version").GetString());
        Assert.Equal(storageMode, root.GetProperty("storageMode").GetString());
        Assert.Contains("reader", McpTestProtocol.Features(root));
        return root;
    }

    private static async Task<CallToolResult> CallGetNamespaceAsync(
        McpClient client, CancellationToken ct) =>
        await client.CallToolAsync("get_namespace", new Dictionary<string, object?>(),
            cancellationToken: ct).ConfigureAwait(false);

    private static string PackageVersion(string root)
    {
        var props = XDocument.Load(Path.Combine(root, "Directory.Build.props"));
        var version = props.Descendants().Single(e => e.Name.LocalName == "Version").Value.Trim();
        Assert.Matches(@"^\d+\.\d+\.\d+(-[A-Za-z0-9.-]+)?$", version);
        return version;
    }

    private static string FindRepositoryRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "ServiceBusLite.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new InvalidOperationException("Repository root was not found.");
    }

    private static (int Amqp, int Admin) FreePorts()
    {
        using var a = new TcpListener(IPAddress.Loopback, 0);
        using var b = new TcpListener(IPAddress.Loopback, 0);
        a.Start();
        b.Start();
        return (((IPEndPoint)a.LocalEndpoint).Port, ((IPEndPoint)b.LocalEndpoint).Port);
    }

    private static async Task<ProcessResult> RunProcessAsync(ProcessStartInfo start, CancellationToken ct)
    {
        start.RedirectStandardOutput = true;
        start.RedirectStandardError = true;
        start.UseShellExecute = false;
        using var process = Process.Start(start)!;
        var output = process.StandardOutput.ReadToEndAsync(ct);
        var error = process.StandardError.ReadToEndAsync(ct);
        await process.WaitForExitAsync(ct);
        return new ProcessResult(process.ExitCode, await output, await error);
    }

    private sealed record InstalledPaths(
        string Version, string Tool, string Broker, string McpPackage, string BrokerPackage);

    private sealed record PackageMetadata(
        string Id, string Version, string Readme, string LicenseType, string License, string[] PackageTypes);

    private sealed record ProcessResult(int ExitCode, string Output, string Error);

    private sealed class BrokerProcess : IAsyncDisposable
    {
        private readonly string _brokerPath;
        private readonly string _workingDirectory;
        private readonly string _instance;
        private readonly int _amqpPort;
        private readonly int _adminPort;
        private Process? _process;
        private Task<string>? _output;
        private Task<string>? _error;

        public BrokerProcess(string brokerPath, string workingDirectory, string instance,
            int amqpPort, int adminPort)
        {
            _brokerPath = brokerPath;
            _workingDirectory = workingDirectory;
            _instance = instance;
            _amqpPort = amqpPort;
            _adminPort = adminPort;
        }

        public async Task StartAsync(CancellationToken ct)
        {
            var start = new ProcessStartInfo(_brokerPath) { WorkingDirectory = _workingDirectory };
            foreach (var key in start.Environment.Keys
                .Where(key => key.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase))
                .ToArray())
            {
                start.Environment.Remove(key);
            }

            start.Environment["SERVICEBUSLITE_AMQP_PORT"] = _amqpPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
            start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = _adminPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
            start.Environment["SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED"] = "true";
            start.Environment["SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE"] = _instance;
            start.RedirectStandardOutput = true;
            start.RedirectStandardError = true;
            start.UseShellExecute = false;
            var process = new Process { StartInfo = start };
            Assert.True(process.Start());
            _process = process;
            _output = process.StandardOutput.ReadToEndAsync(ct);
            _error = process.StandardError.ReadToEndAsync(ct);
            await WaitForHealthAsync(ct);
        }

        public async Task StopAsync(CancellationToken ct)
        {
            if (_process is not { } process)
            {
                return;
            }

            _process = null;
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                }

                await process.WaitForExitAsync(ct);
                if (_output is not null)
                {
                    try { await _output.WaitAsync(TimeSpan.FromSeconds(5), ct); }
                    catch (TimeoutException) { }
                }
                if (_error is not null)
                {
                    try { await _error.WaitAsync(TimeSpan.FromSeconds(5), ct); }
                    catch (TimeoutException) { }
                }
            }
            finally
            {
                process.Dispose();
                _output = null;
                _error = null;
            }
        }

        public async Task RestartAsync(CancellationToken ct)
        {
            await StopAsync(ct);
            await StartAsync(ct);
        }

        private async Task WaitForHealthAsync(CancellationToken ct)
        {
            var process = _process ?? throw new InvalidOperationException("Broker is not running.");
            using var http = new HttpClient();
            var options = new LocalManagementClientOptions
            {
                Instance = _instance,
                ConnectTimeout = TimeSpan.FromSeconds(1)
            };
            while (!process.HasExited)
            {
                try
                {
                    using var response = await http.GetAsync(
                        $"http://127.0.0.1:{_adminPort}/health", ct);
                    if (response.StatusCode == HttpStatusCode.OK)
                    {
                        var body = await response.Content.ReadAsStringAsync(ct);
                        if (body.Contains("\"ready\":true", StringComparison.Ordinal))
                        {
                            // HTTP readiness can precede publication of the new per-process
                            // descriptor. Probe independently so the MCP call gets one attempt.
                            await using var probe = await LocalManagementClient.ConnectAsync(options, ct);
                            if ((await probe.GetBrokerAsync(ct)).Ready)
                            {
                                return;
                            }
                        }
                    }
                }
                catch (HttpRequestException ex) when (ex.InnerException is SocketException)
                {
                }
                catch (LocalChannelException ex) when (ex.Error is LocalChannelError.Unavailable
                    or LocalChannelError.Unauthorized)
                {
                    // The previous descriptor can survive a forced shutdown.
                }

                await Task.Delay(100, ct);
            }

            await StopAsync(ct);
            throw new InvalidOperationException(
                $"Broker exited before readiness. Output: {await SafeReadAsync(_output)} Error: {await SafeReadAsync(_error)}");
        }

        private static async Task<string> SafeReadAsync(Task<string>? task)
        {
            if (task is null)
            {
                return "";
            }

            try
            {
                return await task.WaitAsync(TimeSpan.FromSeconds(2));
            }
            catch (Exception)
            {
                return "";
            }
        }

        public async ValueTask DisposeAsync() => await StopAsync(CancellationToken.None);
    }

    /// <summary>
    /// Launches an installed MCP command over real stdio, validates raw protocol frames and
    /// exposes the exact exit status after stdin is closed.
    /// </summary>
    private sealed class InstalledStdioTransport : IClientTransport, IDisposable
    {
        private readonly string _command;
        private readonly Dictionary<string, string?> _environment;
        private InstalledStdioState? _state;
        private InstalledStdioSessionTransport? _session;

        public InstalledStdioTransport(string command, string instance)
        {
            _command = command;
            _environment = BuildEnvironment(instance);
        }

        private static Dictionary<string, string?> BuildEnvironment(string instance)
        {
            var environment = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
            foreach (System.Collections.DictionaryEntry entry in Environment.GetEnvironmentVariables())
            {
                var key = (string)entry.Key;
                if (key.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                environment[key] = entry.Value?.ToString();
            }

            environment[LocalManagementChannel.InstanceEnvironmentVariable] = instance;
            return environment;
        }

        public string Name => "installed-mcp-stdio";
        public int? ExitCode => _state?.ExitCode;
        public bool TimedOut => _state?.TimedOut ?? false;
        public string? ProtocolError => _state?.ProtocolError;
        public IReadOnlyCollection<string> StandardOutputLines =>
            _state?.StandardOutputLines.ToArray() ?? [];
        public string StandardError => _state?.StandardError() ?? "";

        public Task<ITransport> ConnectAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var start = new ProcessStartInfo(_command)
            {
                WorkingDirectory = Path.GetDirectoryName(_command)!,
                UseShellExecute = false,
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                StandardInputEncoding = new UTF8Encoding(false),
                StandardOutputEncoding = new UTF8Encoding(false),
                StandardErrorEncoding = new UTF8Encoding(false),
                CreateNoWindow = true
            };
            start.Environment.Clear();
            foreach (var pair in _environment)
            {
                start.Environment[pair.Key] = pair.Value;
            }

            var process = new Process { StartInfo = start };
            var state = new InstalledStdioState(process);
            process.ErrorDataReceived += (_, args) =>
            {
                if (args.Data is not null)
                {
                    state.StandardErrorLines.Enqueue(args.Data);
                }
            };
            if (!process.Start())
            {
                process.Dispose();
                throw new IOException("Failed to start the installed MCP tool.");
            }

            process.BeginErrorReadLine();
            _state = state;
            _session = new InstalledStdioSessionTransport(state);
            return Task.FromResult<ITransport>(_session);
        }

        public ITransport Connect(CancellationToken cancellationToken = default) =>
            ConnectAsync(cancellationToken).GetAwaiter().GetResult();

        public async Task EnsureShutdownAsync(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            if (_session is not null)
            {
                await _session.DisposeAsync();
            }
        }

        public async ValueTask DisposeAsync() => await EnsureShutdownAsync(CancellationToken.None);

        public void Dispose() => EnsureShutdownAsync(CancellationToken.None).GetAwaiter().GetResult();
    }

    private sealed class InstalledStdioState(Process process)
    {
        public Process Process { get; } = process;
        public ConcurrentQueue<string> StandardOutputLines { get; } = new();
        public ConcurrentQueue<string> StandardErrorLines { get; } = new();
        public int? ExitCode { get; set; }
        public bool TimedOut { get; set; }
        public string? ProtocolError { get; set; }
        public string StandardError() => string.Join("\n", StandardErrorLines);
    }

    private sealed class InstalledStdioSessionTransport : TransportBase
    {
        private static readonly byte[] NewLine = "\n"u8.ToArray();
        private readonly InstalledStdioState _state;
        private readonly Stream _input;
        private readonly StreamReader _output;
        private readonly SemaphoreSlim _sendLock = new(1, 1);
        private readonly CancellationTokenSource _lifetime = new();
        private readonly Task _readLoop;
        private readonly object _disposeLock = new();
        private Task? _disposeTask;

        public InstalledStdioSessionTransport(InstalledStdioState state)
            : base("installed-mcp-stdio", null)
        {
            _state = state;
            _input = state.Process.StandardInput.BaseStream;
            _output = state.Process.StandardOutput;
            SetConnected();
            _readLoop = ReadLoopAsync();
        }

        public override async Task SendMessageAsync(
            JsonRpcMessage message, CancellationToken cancellationToken = default)
        {
            var json = JsonSerializer.SerializeToUtf8Bytes(message,
                McpJsonUtilities.DefaultOptions.GetTypeInfo<JsonRpcMessage>());
            await _sendLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await _input.WriteAsync(json, cancellationToken).ConfigureAwait(false);
                await _input.WriteAsync(NewLine, cancellationToken).ConfigureAwait(false);
                await _input.FlushAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                _sendLock.Release();
            }
        }

        private async Task ReadLoopAsync()
        {
            Exception? error = null;
            try
            {
                while (!_lifetime.IsCancellationRequested)
                {
                    var line = await _output.ReadLineAsync(_lifetime.Token).ConfigureAwait(false);
                    if (line is null)
                    {
                        break;
                    }

                    if (string.IsNullOrWhiteSpace(line))
                    {
                        continue;
                    }

                    _state.StandardOutputLines.Enqueue(line);
                    try
                    {
                        using var document = JsonDocument.Parse(line);
                        var root = document.RootElement;
                        if (root.ValueKind != JsonValueKind.Object ||
                            !root.TryGetProperty("jsonrpc", out var jsonrpc) ||
                            jsonrpc.GetString() != "2.0" ||
                            (!root.TryGetProperty("id", out _) && !root.TryGetProperty("method", out _)))
                        {
                            _state.ProtocolError = line;
                        }
                    }
                    catch (JsonException)
                    {
                        _state.ProtocolError = line;
                    }

                    var message = JsonSerializer.Deserialize(line,
                        McpJsonUtilities.DefaultOptions.GetTypeInfo<JsonRpcMessage>()) as JsonRpcMessage;
                    if (message is not null)
                    {
                        await WriteMessageAsync(message, _lifetime.Token).ConfigureAwait(false);
                    }
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                error = ex;
            }
            finally
            {
                SetDisconnected(error);
            }
        }

        public override ValueTask DisposeAsync()
        {
            lock (_disposeLock)
            {
                _disposeTask ??= DisposeCoreAsync();
                return new ValueTask(_disposeTask);
            }
        }

        private async Task DisposeCoreAsync()
        {
            try
            {
                _state.Process.StandardInput.Close();
            }
            catch (IOException)
            {
            }
            catch (InvalidOperationException)
            {
            }

            using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                try
                {
                    await _state.Process.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    _state.TimedOut = true;
                    if (!_state.Process.HasExited)
                    {
                        _state.Process.Kill(true);
                    }

                    await _state.Process.WaitForExitAsync().ConfigureAwait(false);
                }
            }

            _state.ExitCode = _state.Process.ExitCode;
            await _lifetime.CancelAsync().ConfigureAwait(false);
            try
            {
                await _readLoop.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
            }

            SetDisconnected();
            _lifetime.Dispose();
            _sendLock.Dispose();
            _state.Process.Dispose();
        }
    }
}
