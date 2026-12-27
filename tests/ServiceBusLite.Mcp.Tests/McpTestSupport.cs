using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Text;
using System.Text.Json;
using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Management.Tests;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

internal static class McpTestProtocol
{
    public static readonly string[] FullFeatureNames =
    [
        "reader",
        "metrics",
        "activity",
        "activityCapture",
        "configurationPreview",
        "sender",
        "redrive",
        "routingPreview",
        "receiver",
        "removal",
        "entityManager",
        "ruleManager"
    ];

    private static readonly string[] ClockModes = ["system", "manual"];

    public static string Text(CallToolResult result) =>
        string.Join("\n", result.Content.OfType<TextContentBlock>().Select(block => block.Text));

    public static bool IsError(CallToolResult result) => result.IsError == true;

    public static JsonElement AssertNamespaceSuccess(CallToolResult result)
    {
        Assert.False(IsError(result), Text(result));
        var text = Text(result);
        Assert.False(string.IsNullOrWhiteSpace(text));
        using var document = JsonDocument.Parse(text);
        var root = document.RootElement.Clone();
        if (result.StructuredContent is { } structured)
        {
            Assert.Equal(JsonValueKind.Object, structured.ValueKind);
            Assert.True(JsonElement.DeepEquals(root, structured));
        }

        Assert.Equal(JsonValueKind.Object, root.ValueKind);
        Assert.Equal(["brokerUtcNow", "clockMode", "features", "ready", "storageMode", "version"],
            root.EnumerateObject().Select(property => property.Name).Order(StringComparer.Ordinal));
        Assert.Contains(root.GetProperty("ready").ValueKind, new[] { JsonValueKind.True, JsonValueKind.False });
        Assert.Equal(JsonValueKind.String, root.GetProperty("version").ValueKind);
        Assert.Equal(JsonValueKind.String, root.GetProperty("storageMode").ValueKind);
        Assert.Contains(root.GetProperty("clockMode").GetString(), ClockModes);
        Assert.Contains(root.GetProperty("brokerUtcNow").ValueKind,
            new[] { JsonValueKind.String, JsonValueKind.Null });
        Assert.Equal(JsonValueKind.Array, root.GetProperty("features").ValueKind);
        return root;
    }

    public static string[] Features(JsonElement root)
    {
        var names = root.GetProperty("features").EnumerateArray()
            .Select(item => Assert.IsType<string>(item.GetString()))
            .ToArray();
        Assert.Equal(names.Length, names.Distinct(StringComparer.Ordinal).Count());
        return names;
    }

    public static string AssertError(CallToolResult result)
    {
        Assert.True(IsError(result));
        Assert.Null(result.StructuredContent);
        var text = Text(result);
        Assert.False(string.IsNullOrWhiteSpace(text));
        return text;
    }
}

internal sealed class TestBroker : IAsyncDisposable
{
    private static readonly DateTimeOffset StartedAt = new(2026, 12, 21, 12, 0, 0, TimeSpan.Zero);
    private readonly LocalTestServices _services = new();
    private readonly bool _fullCapabilities;
    private LocalManagementServer? _server;

    private TestBroker(string instance, bool fullCapabilities)
    {
        Instance = instance;
        _fullCapabilities = fullCapabilities;
    }

    public string Instance { get; }
    public string? DiscoveryIdentity { get; set; }
    public ControllableReader Probe { get; private set; } = null!;
    public string? Capability => _server?.Capability;

    public static TestBroker Create(bool fullCapabilities = false) =>
        new("mcp" + Guid.NewGuid().ToString("N")[..12], fullCapabilities);

    public async Task StartAsync(string version = "test-version", string storageMode = "in-memory",
        bool ready = true, BrokerClockMode clockMode = BrokerClockMode.System,
        DateTimeOffset? brokerUtcNow = null, IBrokerClockManager? clockManager = null,
        CancellationToken cancellationToken = default)
    {
        if (_server is not null)
        {
            throw new InvalidOperationException("The broker is already running.");
        }

        Probe = new ControllableReader(new BrokerSummary(ready, version, storageMode, StartedAt,
            ClockMode: clockMode, BrokerUtcNow: brokerUtcNow ?? StartedAt));
        var options = new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = Instance,
            DiscoveryIdentity = DiscoveryIdentity,
            Reader = Probe,
            ClockManager = clockManager,
            RequestTimeout = TimeSpan.FromSeconds(30)
        };
        if (_fullCapabilities)
        {
            options = options with
            {
                Sender = _services,
                Redrive = _services,
                RoutingPreview = _services,
                Receiver = _services,
                Removal = _services,
                EntityManager = _services,
                RuleManager = _services,
                ActivityReader = _services,
                ActivityCapture = _services,
                MetricReader = _services,
                ConfigurationPreview = _services
            };
        }

        _server = await LocalManagementServer.StartAsync(options, cancellationToken).ConfigureAwait(false);
    }

    public async Task StopAsync()
    {
        if (_server is not { } server)
        {
            return;
        }

        _server = null;
        await server.DisposeAsync().ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync() => await StopAsync().ConfigureAwait(false);
}

internal sealed class ControllableReader : IManagementReader
{
    private readonly ManagementExamples _examples = new();
    private int _block;
    private int _calls;

    public ControllableReader(BrokerSummary summary) => Summary = summary;

    public ManagementExamples Examples => _examples;
    public BrokerSummary Summary { get; set; }
    public int Calls => Volatile.Read(ref _calls);
    public TaskCompletionSource Entered { get; private set; } = Signal();
    public TaskCompletionSource Cancelled { get; private set; } = Signal();

    public void BeginBlocking()
    {
        Entered = Signal();
        Cancelled = Signal();
        Volatile.Write(ref _block, 1);
    }

    public void StopBlocking() => Volatile.Write(ref _block, 0);

    public async Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _calls);
        cancellationToken.ThrowIfCancellationRequested();
        if (Volatile.Read(ref _block) != 0)
        {
            Entered.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                Cancelled.TrySetResult();
                throw;
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
        return Summary;
    }

    public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken) =>
        _examples.ListEntitiesAsync(query, cancellationToken);

    public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
        _examples.GetCountsAsync(entity, cancellationToken);

    public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
        _examples.ListMessagesAsync(query, cancellationToken);

    public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
        _examples.GetMessageAsync(key, cancellationToken);

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}

internal sealed class McpHost : IAsyncDisposable
{
    private readonly ConcurrentQueue<string> _standardError;
    private readonly TestStdioTransport? _controlledTransport;

    private McpHost(McpClient client, ConcurrentQueue<string> standardError,
        TestStdioTransport? controlledTransport = null)
    {
        Client = client;
        _standardError = standardError;
        _controlledTransport = controlledTransport;
    }

    public McpClient Client { get; }
    public string StandardError => string.Join("\n", _standardError);
    public int? ExitCode => _controlledTransport?.ExitCode;

    public static Task<McpHost> StartAsync(string? instance = null, CancellationToken cancellationToken = default) =>
        StartCoreAsync(instance, controlledStdin: false, cancellationToken);

    public static Task<McpHost> StartWithControlledStdinAsync(string? instance = null,
        CancellationToken cancellationToken = default) =>
        StartCoreAsync(instance, controlledStdin: true, cancellationToken);

    public static Task<McpHost> StartDiscoveredAsync(string appHost, string resource) =>
        StartCoreAsync(null, controlledStdin: false, CancellationToken.None, ["--apphost", appHost, "--resource", resource]);

    private static async Task<McpHost> StartCoreAsync(string? instance, bool controlledStdin,
        CancellationToken cancellationToken, string[]? extraArgs = null)
    {
        var environment = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
        foreach (DictionaryEntry entry in Environment.GetEnvironmentVariables())
        {
            var key = (string)entry.Key;
            if (key.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            environment[key] = entry.Value?.ToString();
        }

        if (instance is not null)
        {
            environment[LocalManagementChannel.InstanceEnvironmentVariable] = instance;
        }

        var installedTool = Environment.GetEnvironmentVariable("SERVICEBUSLITE_MCP_SMOKE_TOOL");
        var useInstalled = !string.IsNullOrWhiteSpace(installedTool);
        var hostDll = useInstalled ? installedTool! : GetHostDllPath();
        var command = useInstalled ? hostDll : "dotnet";
        string[] arguments = useInstalled ? (extraArgs ?? []) : [hostDll, .. extraArgs ?? []];
        var workingDirectory = Path.GetDirectoryName(hostDll)!;

        var standardError = new ConcurrentQueue<string>();
        IClientTransport transport;
        TestStdioTransport? controlledTransport = null;
        if (controlledStdin)
        {
            controlledTransport = new TestStdioTransport(command, arguments, workingDirectory, environment, standardError);
            transport = controlledTransport;
        }
        else
        {
            transport = new StdioClientTransport(new StdioClientTransportOptions
            {
                Command = command,
                Arguments = arguments,
                WorkingDirectory = workingDirectory,
                InheritEnvironmentVariables = false,
                EnvironmentVariables = environment,
                // The SDK waits for exit before closing stdin; keep disposal bounded in non-shutdown tests.
                ShutdownTimeout = TimeSpan.FromMilliseconds(500),
                StandardErrorLines = line => standardError.Enqueue(line)
            });
        }

        try
        {
            var client = await McpClient.CreateAsync(transport, new McpClientOptions
            {
                ClientInfo = new Implementation
                {
                    Name = "ServiceBusLite.Mcp.Tests",
                    Version = "1.0.0"
                },
                InitializationTimeout = TimeSpan.FromSeconds(15)
            }, cancellationToken: cancellationToken).ConfigureAwait(false);
            return new McpHost(client, standardError, controlledTransport);
        }
        catch
        {
            if (controlledTransport is not null)
            {
                await controlledTransport.DisposeAsync().ConfigureAwait(false);
            }

            throw;
        }
    }

    private static string GetHostDllPath()
    {
        var path = typeof(McpHost).Assembly.GetCustomAttributes<AssemblyMetadataAttribute>()
            .SingleOrDefault(attribute => attribute.Key == "McpHostPath")?.Value;
        if (string.IsNullOrWhiteSpace(path))
        {
            throw new InvalidOperationException("The MCP host path was not recorded at build time.");
        }

        return Path.GetFullPath(path);
    }

    public async Task<CallToolResult> CallGetNamespaceAsync(CancellationToken cancellationToken = default) =>
        await Client.CallToolAsync("get_namespace", new Dictionary<string, object?>(),
            cancellationToken: cancellationToken).ConfigureAwait(false);

    public async Task<CallToolResult> CallGetNamespaceAsync(RequestId requestId,
        CancellationToken cancellationToken = default) =>
        await CallToolAsync(requestId, "get_namespace", new Dictionary<string, object?>(),
            cancellationToken).ConfigureAwait(false);

    public async Task<CallToolResult> CallToolAsync(string toolName,
        IReadOnlyDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default) =>
        await Client.CallToolAsync(toolName, arguments ?? new Dictionary<string, object?>(),
            cancellationToken: cancellationToken).ConfigureAwait(false);

    public async Task<CallToolResult> CallToolAsync(RequestId requestId, string toolName,
        IReadOnlyDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default)
    {
        var response = await Client.SendRequestAsync(new JsonRpcRequest
        {
            Id = requestId,
            Method = "tools/call",
            Params = JsonSerializer.SerializeToNode(new
            {
                name = toolName,
                arguments = arguments ?? new Dictionary<string, object?>()
            })
        }, cancellationToken).ConfigureAwait(false);
        return JsonSerializer.Deserialize(response.Result,
            McpJsonUtilities.DefaultOptions.GetTypeInfo<CallToolResult>())!;
    }

    public Task NotifyCancelledAsync(RequestId requestId) =>
        Client.SendNotificationAsync(NotificationMethods.CancelledNotification, new CancelledNotificationParams
        {
            RequestId = requestId,
            Reason = "cancelled by test"
        });

    public async Task<JsonElement> GetNamespaceAsync(CancellationToken cancellationToken = default)
    {
        var result = await CallGetNamespaceAsync(cancellationToken).ConfigureAwait(false);
        return McpTestProtocol.AssertNamespaceSuccess(result);
    }

    public async ValueTask DisposeAsync() => await Client.DisposeAsync().ConfigureAwait(false);
}

/// <summary>
/// Minimal stdio transport used by the shutdown test because the SDK transport does not close the
/// server's stdin before waiting for process exit; this transport closes stdin to exercise EOF cleanup.
/// </summary>
internal sealed class TestStdioTransport : IClientTransport
{
    private readonly string _command;
    private readonly string[] _arguments;
    private readonly string _workingDirectory;
    private readonly Dictionary<string, string?> _environment;
    private readonly ConcurrentQueue<string> _standardError;
    private Process? _process;
    private int _exitCode;

    public TestStdioTransport(string command, string[] arguments, string workingDirectory,
        Dictionary<string, string?> environment, ConcurrentQueue<string> standardError)
    {
        _command = command;
        _arguments = arguments;
        _workingDirectory = workingDirectory;
        _environment = environment;
        _standardError = standardError;
    }

    public string Name => "test-stdio";
    public string StandardError => string.Join("\n", _standardError);
    public int? ExitCode => _process is null ? null : _exitCode;

    public Task<ITransport> ConnectAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var startInfo = new ProcessStartInfo(_command)
        {
            WorkingDirectory = _workingDirectory,
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            StandardInputEncoding = new UTF8Encoding(false),
            StandardOutputEncoding = new UTF8Encoding(false),
            StandardErrorEncoding = new UTF8Encoding(false),
            CreateNoWindow = true
        };
        foreach (var argument in _arguments)
        {
            startInfo.ArgumentList.Add(argument);
        }
        startInfo.Environment.Clear();
        foreach (var pair in _environment)
        {
            startInfo.Environment[pair.Key] = pair.Value;
        }

        var process = new Process { StartInfo = startInfo };
        process.ErrorDataReceived += (_, args) =>
        {
            if (args.Data is not null)
            {
                _standardError.Enqueue(args.Data);
            }
        };
        if (!process.Start())
        {
            process.Dispose();
            throw new IOException("Failed to start the MCP host process.");
        }

        process.BeginErrorReadLine();
        _process = process;
        return Task.FromResult<ITransport>(new TestStdioSessionTransport(process, () => Interlocked.Exchange(ref _exitCode, process.ExitCode)));
    }

    public ITransport Connect(CancellationToken cancellationToken = default) =>
        ConnectAsync(cancellationToken).GetAwaiter().GetResult();

    public async ValueTask DisposeAsync()
    {
        if (_process is { } process)
        {
            if (!process.HasExited)
            {
                process.Kill(true);
                await process.WaitForExitAsync().ConfigureAwait(false);
            }

            process.Dispose();
            _process = null;
        }
    }
}

internal sealed class TestStdioSessionTransport : TransportBase
{
    private static readonly byte[] NewLine = "\n"u8.ToArray();
    private readonly Process _process;
    private readonly Stream _input;
    private readonly StreamReader _output;
    private readonly Action _captureExitCode;
    private readonly SemaphoreSlim _sendLock = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly Task _readLoop;
    private int _disposed;

    public TestStdioSessionTransport(Process process, Action captureExitCode)
        : base("test-stdio", null)
    {
        _process = process;
        _captureExitCode = captureExitCode;
        _input = process.StandardInput.BaseStream;
        _output = process.StandardOutput;
        SetConnected();
        _readLoop = ReadLoopAsync();
    }

    public override async Task SendMessageAsync(JsonRpcMessage message, CancellationToken cancellationToken = default)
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

    public override async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            _process.StandardInput.Close();
        }
        catch (IOException)
        {
        }

        using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
        {
            try
            {
                await _process.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                if (!_process.HasExited)
                {
                    _process.Kill(true);
                }

                await _process.WaitForExitAsync().ConfigureAwait(false);
            }
        }

        _captureExitCode();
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
        _process.Dispose();
    }
}
