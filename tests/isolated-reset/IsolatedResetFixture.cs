using System.Diagnostics;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text.Json;

namespace ServiceBusLite.IsolatedReset;

/// <summary>
/// Test-only owner of a private loopback broker generation. Reset never calls a broker endpoint:
/// it starts a fresh broker process and private SQLite store on new loopback ports, verifies
/// fixture ownership, stops the previous process, atomically publishes the new generation, and
/// deletes only the retired fixture-owned directory. Any unsafe or uncertain condition fails closed.
/// </summary>
public sealed class IsolatedResetFixture : IAsyncDisposable
{
    private static readonly StringComparer PathComparer =
        OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal;
    private static readonly HashSet<string> ActiveRoots = [with(PathComparer)];
    private static readonly object ActiveRootsSync = new();

    private static readonly HashSet<string> AllowedGenerationFiles =
    [
        with(StringComparer.Ordinal),
        "ownership.json",
        "config.json",
        "broker.db",
        "broker.db.lock",
        "broker.db-wal",
        "broker.db-shm",
        "broker.db-journal"
    ];

    private static readonly HashSet<string> AllowedRootFiles =
    [
        with(StringComparer.Ordinal),
        ".fixture.lock",
        "owner.json",
        "current.json"
    ];

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        WriteIndented = true
    };

    private readonly IsolatedResetOptions _options;
    private readonly object _sync = new();
    private readonly object _portSync = new();
    private readonly HashSet<int> _usedPorts = [];
    private readonly string _rootDirectory;
    private readonly string _ownerToken;
    private readonly byte[]? _configBytes;
    private readonly string? _configSha256;
    private readonly string _brokerFileName;
    private readonly string[] _brokerArguments;
    private FileStream _rootLock = null!;
    private Generation? _current;
    private int _activeLeases;
    private int _resetInProgress;
    private bool _faulted;
    private bool _disposed;

    private IsolatedResetFixture(
        IsolatedResetOptions options,
        string rootDirectory,
        string ownerToken,
        byte[]? configBytes,
        string? configSha256,
        string brokerFileName,
        string[] brokerArguments)
    {
        _options = options;
        _rootDirectory = rootDirectory;
        _ownerToken = ownerToken;
        _configBytes = configBytes;
        _configSha256 = configSha256;
        _brokerFileName = brokerFileName;
        _brokerArguments = brokerArguments;
    }

    public string RootDirectory => _rootDirectory;

    public bool ResetEnabled => _options.EnableReset;

    public static async Task<IsolatedResetFixture> StartAsync(
        IsolatedResetOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        cancellationToken.ThrowIfCancellationRequested();

        byte[]? configBytes = null;
        if (options.ConfigPath is not null)
        {
            configBytes = await File.ReadAllBytesAsync(Path.GetFullPath(options.ConfigPath), cancellationToken);
        }
        else if (options.ConfigJson is not null)
        {
            configBytes = System.Text.Encoding.UTF8.GetBytes(options.ConfigJson);
        }

        var configSha256 = configBytes is null ? null : Convert.ToHexString(SHA256.HashData(configBytes));
        var root = ResolveRoot(options.RootDirectory);
        var ownerToken = Convert.ToHexString(RandomNumberGenerator.GetBytes(32));

        lock (ActiveRootsSync)
        {
            if (!ActiveRoots.Add(root))
            {
                throw new IsolatedResetException(IsolatedResetError.SharedTarget,
                    "The private fixture root is already in use by another fixture.");
            }
        }

        FileStream? rootLock = null;
        IsolatedResetFixture? fixture = null;
        var createdRoot = false;
        try
        {
            if (IsReparsePoint(root))
            {
                throw new IsolatedResetException(IsolatedResetError.SharedTarget,
                    "The private fixture root cannot be a symlink or reparse point.");
            }
            if (File.Exists(root) || Directory.Exists(root))
            {
                throw new IsolatedResetException(IsolatedResetError.SharedTarget,
                    "The private fixture root already exists. Refusing to adopt or delete existing data.");
            }
            Directory.CreateDirectory(root);
            createdRoot = true;
            if (IsReparsePoint(root))
            {
                throw new IsolatedResetException(IsolatedResetError.SharedTarget,
                    "The private fixture root became a symlink or reparse point during startup.");
            }

            var lockPath = Path.Combine(root, ".fixture.lock");
            try
            {
                rootLock = new FileStream(lockPath, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None);
            }
            catch (IOException ex)
            {
                throw new IsolatedResetException(IsolatedResetError.SharedTarget,
                    "The private fixture root is locked by another fixture or process.", ex);
            }

            var (brokerFileName, brokerArguments) = ResolveBroker(options);
            fixture = new IsolatedResetFixture(options, root, ownerToken, configBytes, configSha256,
                brokerFileName, brokerArguments)
            {
                _rootLock = rootLock
            };
            rootLock = null;

            await fixture.WriteRootOwnerAsync(cancellationToken);
            var initial = await fixture.StageGenerationAsync(cancellationToken);
            try
            {
                await fixture.PublishRootCurrentAsync(initial, cancellationToken);
                lock (fixture._sync)
                {
                    fixture._current = initial;
                    initial.State = GenerationState.Current;
                }
                return fixture;
            }
            catch
            {
                try
                {
                    await StopProcessAsync(initial, options.ShutdownTimeout);
                }
                catch
                {
                }
                try
                {
                    fixture.DeleteGenerationDirectory(initial, requireManifest: false);
                }
                catch
                {
                }
                throw;
            }
        }
        catch
        {
            if (fixture is not null)
            {
                await fixture.DisposeAfterFailedStartAsync();
            }
            else
            {
                rootLock?.Dispose();
                TryCleanupNewRoot(root, createdRoot);
            }
            lock (ActiveRootsSync)
            {
                ActiveRoots.Remove(root);
            }

            throw;
        }
    }

    private static string ResolveRoot(string? requested)
    {
        if (requested is null)
        {
            return Path.Combine(Path.GetTempPath(), "servicebus-lite-reset-" + Guid.NewGuid().ToString("N"));
        }

        var full = Path.TrimEndingDirectorySeparator(Path.GetFullPath(requested));
        var parent = Path.GetDirectoryName(full);
        if (string.IsNullOrEmpty(parent) || !Directory.Exists(parent))
        {
            throw new IsolatedResetException(IsolatedResetError.InvalidOperation,
                "The parent directory of RootDirectory must already exist.");
        }

        if (IsReparsePoint(full))
        {
            throw new IsolatedResetException(IsolatedResetError.SharedTarget,
                "RootDirectory cannot be a symlink or reparse point.");
        }

        if (File.Exists(full) || Directory.Exists(full))
        {
            throw new IsolatedResetException(IsolatedResetError.SharedTarget,
                "RootDirectory already exists. Refusing to adopt or delete existing data.");
        }

        return full;
    }

    private static void TryCleanupNewRoot(string root, bool createdRoot)
    {
        if (!createdRoot)
        {
            return;
        }

        try
        {
            if (IsReparsePoint(root) || !Directory.Exists(root))
            {
                return;
            }

            var entries = Directory.EnumerateFileSystemEntries(root).ToArray();
            if (entries.Length != 1 ||
                !string.Equals(Path.GetFileName(entries[0]), ".fixture.lock", StringComparison.Ordinal) ||
                IsReparsePoint(entries[0]) || Directory.Exists(entries[0]))
            {
                return;
            }
            File.Delete(entries[0]);
            Directory.Delete(root, recursive: false);
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }

    private static (string FileName, string[] Arguments) ResolveBroker(IsolatedResetOptions options)
    {
        var explicitPath = options.BrokerExecutablePath
            ?? Environment.GetEnvironmentVariable("SERVICEBUSLITE_BROKER_PATH");
        if (!string.IsNullOrWhiteSpace(explicitPath))
        {
            return BrokerCommand(Path.GetFullPath(explicitPath));
        }

        var baseDirectory = AppContext.BaseDirectory;
        var candidates = new List<string>
        {
            Path.Combine(baseDirectory, "ServiceBusLite.Native"),
            Path.Combine(baseDirectory, "ServiceBusLite.Native.exe"),
            Path.Combine(baseDirectory, "ServiceBusLite.Native.dll")
        };
        var sourceRoot = RepositoryRoot();
        foreach (var configuration in new[] { "Release", "Debug" })
        {
            var output = Path.Combine(sourceRoot, "src", "ServiceBusLite.Native", "bin", configuration, "net11.0");
            candidates.Add(Path.Combine(output, "ServiceBusLite.Native"));
            candidates.Add(Path.Combine(output, "ServiceBusLite.Native.dll"));
        }

        foreach (var candidate in candidates)
        {
            if (!File.Exists(candidate))
            {
                continue;
            }

            if (candidate.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
            {
                // A referenced output may not carry its runtimeconfig file. Prefer the source
                // project's built output when available.
                var runtimeConfig = Path.ChangeExtension(candidate, ".runtimeconfig.json");
                if (!File.Exists(runtimeConfig))
                {
                    continue;
                }
            }
            return BrokerCommand(candidate);
        }

        throw new IsolatedResetException(IsolatedResetError.InvalidOperation,
            "Could not locate the servicebus-lite broker output. Build src/ServiceBusLite.Native or set BrokerExecutablePath.");
    }

    private static (string FileName, string[] Arguments) BrokerCommand(string path)
    {
        if (!File.Exists(path))
        {
            throw new IsolatedResetException(IsolatedResetError.InvalidOperation,
                "The configured broker path does not exist.");
        }

        if (path.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
        {
            return ("dotnet", [path]);
        }

        return (path, []);
    }

    private static string RepositoryRoot([CallerFilePath] string source = "")
    {
        var directory = Path.GetDirectoryName(source)!;
        return Path.GetFullPath(Path.Combine(directory, "..", ".."));
    }

    public IsolatedResetLease AcquireLease(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_sync)
        {
            ThrowIfDisposed();
            if (_faulted)
            {
                throw new IsolatedResetException(IsolatedResetError.FixtureFaulted,
                    "The fixture is faulted and refuses further use or reset.");
            }

            if (Volatile.Read(ref _resetInProgress) != 0)
            {
                throw new IsolatedResetException(IsolatedResetError.ResetInProgress,
                    "A reset is in progress. Retry after it completes and use only the new generation.");
            }

            if (_current is null)
            {
                throw new IsolatedResetException(IsolatedResetError.InvalidOperation,
                    "The fixture has no current generation.");
            }

            _activeLeases++;
            _current.LeaseCount++;
            return new IsolatedResetLease(this, _current);
        }
    }

    public Task<IsolatedGenerationInfo> ResetAsync(CancellationToken cancellationToken = default) =>
        ResetAsync(expectedGenerationId: null, cancellationToken);

    /// <summary>
    /// Replaces the current generation. When <paramref name="expectedGenerationId"/> is supplied,
    /// a stale expectation is rejected without starting anything.
    /// </summary>
    public async Task<IsolatedGenerationInfo> ResetAsync(
        string? expectedGenerationId,
        CancellationToken cancellationToken = default)
    {
        if (!_options.EnableReset)
        {
            throw new IsolatedResetException(IsolatedResetError.ResetNotEnabled,
                "Reset requires explicit test-only opt-in (EnableReset = true).");
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (Interlocked.CompareExchange(ref _resetInProgress, 1, 0) != 0)
        {
            throw new IsolatedResetException(IsolatedResetError.ResetInProgress,
                "Another reset is already in progress.");
        }

        Generation? previous;
        Generation? staged = null;
        var committed = false;
        try
        {
            lock (_sync)
            {
                ThrowIfDisposed();
                if (_faulted)
                {
                    throw new IsolatedResetException(IsolatedResetError.FixtureFaulted,
                        "The fixture is faulted and refuses further use or reset.");
                }

                if (_activeLeases != 0)
                {
                    throw new IsolatedResetException(IsolatedResetError.FixtureBusy,
                        "Active fixture leases must be closed and quiesced before reset.");
                }

                previous = _current ?? throw new IsolatedResetException(IsolatedResetError.InvalidOperation,
                    "The fixture has no current generation.");
                if (expectedGenerationId is not null &&
                    !string.Equals(expectedGenerationId, previous.Info.GenerationId, StringComparison.Ordinal))
                {
                    throw new IsolatedResetException(IsolatedResetError.StaleGeneration,
                        "The expected generation is not current; refusing a stale reset target.");
                }
            }

            await VerifyOwnershipAsync(previous, cancellationToken);

            staged = await StageGenerationAsync(cancellationToken);
            if (_options.AfterStagingBeforeCommit is { } hook)
            {
                await hook(this, cancellationToken);
            }

            cancellationToken.ThrowIfCancellationRequested();

            // Verify again immediately before the commit point. The reset gate prevents any new
            // lease, and ownership proves this is still the fixture's live generation.
            lock (_sync)
            {
                ThrowIfDisposed();
                if (_faulted)
                {
                    throw new IsolatedResetException(IsolatedResetError.FixtureFaulted,
                        "The fixture is faulted and refuses further use or reset.");
                }

                if (_activeLeases != 0)
                {
                    throw new IsolatedResetException(IsolatedResetError.FixtureBusy,
                        "Active fixture leases must be closed and quiesced before reset.");
                }

                if (!ReferenceEquals(_current, previous))
                {
                    throw new IsolatedResetException(IsolatedResetError.StaleGeneration,
                        "The current generation changed during reset.");
                }
            }
            await VerifyOwnershipAsync(previous, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();

            // Commit starts here. Cancellation is deliberately ignored once retirement begins so
            // there is no half-retired state. Any failure from here on faults the fixture.
            committed = true;
            try
            {
                await StopProcessAsync(previous, _options.ShutdownTimeout);
            }
            catch (Exception ex)
            {
                await FaultAsync();
                await AbortStagedAsync(staged);
                throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "Could not stop the previous broker process; the fixture is faulted.", ex);
            }
            previous.State = GenerationState.Retired;
            previous.Process = null;

            if (_options.AfterOldStoppedBeforePublish is { } afterStop)
            {
                try
                {
                    await afterStop(this, CancellationToken.None);
                }
                catch (Exception ex)
                {
                    await FaultAsync();
                    await AbortStagedAsync(staged);
                    throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                        "Reset failed after the previous generation stopped; the fixture is faulted.", ex);
                }
            }

            try
            {
                await PublishRootCurrentAsync(staged, CancellationToken.None);
                lock (_sync)
                {
                    ThrowIfDisposed();
                    _current = staged;
                    staged.State = GenerationState.Current;
                }
            }
            catch (Exception ex)
            {
                await FaultAsync();
                await AbortStagedAsync(staged);
                throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "Could not publish the new generation; the fixture is faulted.", ex);
            }

            try
            {
                DeleteGenerationDirectory(previous, requireManifest: true);
            }
            catch (Exception ex)
            {
                await FaultAsync();
                throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "The new generation is current, but retired private storage could not be removed safely; the fixture is faulted.", ex);
            }

            var info = staged.Info;
            staged = null;
            return info;
        }
        catch (Exception ex)
        {
            if (!committed && staged is not null)
            {
                await AbortStagedAsync(staged);
            }

            if (!committed && ex is not (OperationCanceledException or IsolatedResetException))
            {
                throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "Reset failed before commit; the previous generation remains current.", ex);
            }
            throw;
        }
        finally
        {
            Interlocked.Exchange(ref _resetInProgress, 0);
        }
    }

    private async Task<Generation> StageGenerationAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureOwnedRootIsNotReparse();
        var generationId = Guid.NewGuid().ToString("N");
        var directory = Path.Combine(_rootDirectory, generationId);
        Directory.CreateDirectory(directory);
        EnsureDirectoryIsNotReparse(directory);
        var databasePath = Path.Combine(directory, "broker.db");
        string? configPath = null;
        var manifestPath = Path.Combine(directory, "ownership.json");
        Process? process = null;
        Generation? generation = null;
        try
        {
            if (_configBytes is not null)
            {
                configPath = Path.Combine(directory, "config.json");
                await File.WriteAllBytesAsync(configPath, _configBytes, cancellationToken);
            }

            var (amqpPort, adminPort) = AllocatePortPair();
            var start = CreateBrokerStartInfo(directory, databasePath, configPath, amqpPort, adminPort);
            process = Process.Start(start)
                ?? throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "The private broker process did not start.");
            var startedUtc = process.StartTime.ToUniversalTime();
            generation = new Generation(
                generationId,
                directory,
                databasePath,
                configPath,
                manifestPath,
                amqpPort,
                adminPort,
                process,
                startedUtc,
                process.StandardOutput.ReadToEndAsync(CancellationToken.None),
                process.StandardError.ReadToEndAsync(CancellationToken.None));

            await WriteManifestAsync(generation, cancellationToken);
            await WaitForHealthAsync(generation, cancellationToken);
            if (process.HasExited)
            {
                throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "The private broker exited while becoming ready.");
            }

            return generation;
        }
        catch (Exception ex)
        {
            if (process is not null)
            {
                try
                {
                    if (generation is not null)
                    {
                        await StopProcessAsync(generation, _options.ShutdownTimeout);
                    }
                    else if (!process.HasExited)
                    {
                        process.Kill(entireProcessTree: true);
                        using var stopTimeout = new CancellationTokenSource(_options.ShutdownTimeout);
                        await process.WaitForExitAsync(stopTimeout.Token);
                    }
                }
                catch
                {
                    // Cleanup continues below; the reset itself fails closed.
                }
                finally
                {
                    if (process.HasExited)
                    {
                        process.Dispose();
                    }
                }
            }
            try
            {
                if (generation is not null)
                {
                    DeleteGenerationDirectory(generation, requireManifest: false);
                }
                else
                {
                    DeleteStagingDirectory(directory, generationId);
                }
            }
            catch
            {
                // Never mask the original startup failure with cleanup details.
            }
            if (ex is OperationCanceledException)
            {
                throw;
            }

            if (ex is IsolatedResetException isolated)
            {
                throw new IsolatedResetException(IsolatedResetError.ResetFailed, isolated.Message, isolated);
            }

            throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                "Could not start a fresh private generation.", ex);
        }
    }

    private ProcessStartInfo CreateBrokerStartInfo(
        string directory,
        string databasePath,
        string? configPath,
        int amqpPort,
        int adminPort)
    {
        var start = new ProcessStartInfo(_brokerFileName)
        {
            WorkingDirectory = directory,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true
        };
        foreach (var argument in _brokerArguments)
        {
            start.ArgumentList.Add(argument);
        }

        foreach (var key in start.Environment.Keys
                     .Where(key => key.StartsWith("SERVICEBUSLITE_", StringComparison.OrdinalIgnoreCase)
                         || key.StartsWith("OTEL_", StringComparison.OrdinalIgnoreCase)
                         || key.StartsWith("ASPNETCORE_", StringComparison.OrdinalIgnoreCase))
                     .ToArray())
        {
            start.Environment.Remove(key);
        }
        start.Environment["DOTNET_NOLOGO"] = "1";
        start.Environment["SERVICEBUSLITE_AMQP_PORT"] = amqpPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
        start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = adminPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
        start.Environment["SERVICEBUSLITE_METADATA_PATH"] = databasePath;
        start.Environment["SERVICEBUSLITE_UI_ENABLED"] = "false";
        start.Environment["SERVICEBUSLITE_OTEL_ENABLED"] = "false";
        if (configPath is not null)
        {
            start.Environment["SERVICEBUSLITE_CONFIG_PATH"] = configPath;
        }
        // The broker is fixture-private and never uses container binding or a shared alias.
        start.Environment.Remove("SERVICEBUSLITE_CONTAINER_BIND");
        start.Environment.Remove("SERVICEBUSLITE_ADMIN_ALIAS");
        return start;
    }

    // Test-only helper used to verify that the fresh post-reset SQLite store survives a
    // broker process restart without resurrecting pre-reset rows, locks or timers.
    internal async Task<IsolatedGenerationInfo> RestartCurrentBrokerForTestAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (Interlocked.CompareExchange(ref _resetInProgress, 1, 0) != 0)
        {
            throw new IsolatedResetException(IsolatedResetError.ResetInProgress,
                "A fixture lifecycle operation is already in progress.");
        }

        Generation? previous = null;
        Generation? restarted = null;
        try
        {
            lock (_sync)
            {
                ThrowIfDisposed();
                if (_faulted)
                {
                    throw new IsolatedResetException(IsolatedResetError.FixtureFaulted,
                        "The fixture is faulted and refuses further use or reset.");
                }

                if (_activeLeases != 0)
                {
                    throw new IsolatedResetException(IsolatedResetError.FixtureBusy,
                        "Active fixture leases must be closed and quiesced before restart.");
                }

                previous = _current;
            }
            if (previous is null)
            {
                throw new IsolatedResetException(IsolatedResetError.InvalidOperation,
                    "The fixture has no current generation.");
            }

            await VerifyOwnershipAsync(previous, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();

            // Commit: once the old process stops, failures fault the fixture.
            try
            {
                await StopProcessAsync(previous, _options.ShutdownTimeout);
            }
            catch (Exception ex)
            {
                await FaultAsync();
                throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "Could not stop the current broker process; the fixture is faulted.", ex);
            }
            previous.Process = null;

            try
            {
                var (amqpPort, adminPort) = AllocatePortPair();
                var start = CreateBrokerStartInfo(previous.DirectoryPath, previous.DatabasePath,
                    previous.ConfigPath, amqpPort, adminPort);
                var process = Process.Start(start)
                    ?? throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                        "The restarted private broker process did not start.");
                restarted = new Generation(
                    previous.GenerationId,
                    previous.DirectoryPath,
                    previous.DatabasePath,
                    previous.ConfigPath,
                    previous.ManifestPath,
                    amqpPort,
                    adminPort,
                    process,
                    process.StartTime.ToUniversalTime(),
                    process.StandardOutput.ReadToEndAsync(CancellationToken.None),
                    process.StandardError.ReadToEndAsync(CancellationToken.None));
                await WriteManifestAsync(restarted, CancellationToken.None);
                await WaitForHealthAsync(restarted, CancellationToken.None);
                if (process.HasExited)
                {
                    throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                        "The restarted private broker exited before becoming ready.");
                }

                await PublishRootCurrentAsync(restarted, CancellationToken.None);
                lock (_sync)
                {
                    ThrowIfDisposed();
                    previous.State = GenerationState.Retired;
                    _current = restarted;
                    restarted.State = GenerationState.Current;
                }
                return restarted.Info;
            }
            catch (Exception ex)
            {
                await FaultAsync(restarted);
                throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "Could not restart the current broker; the fixture is faulted.", ex);
            }
        }
        finally
        {
            Interlocked.Exchange(ref _resetInProgress, 0);
        }
    }

    private async Task WriteManifestAsync(Generation generation, CancellationToken cancellationToken)
    {
        var manifest = new OwnershipManifest(
            1,
            _ownerToken,
            generation.Info.GenerationId,
            generation.ProcessId,
            generation.ProcessStartUtc,
            generation.Info.AmqpPort,
            generation.Info.AdminPort,
            generation.DatabasePath,
            _rootDirectory,
            _configSha256);
        await WriteJsonAtomicAsync(generation.ManifestPath, manifest, cancellationToken);
    }

    private async Task WriteRootOwnerAsync(CancellationToken cancellationToken)
    {
        var owner = new RootOwnerRecord(
            1,
            _ownerToken,
            Environment.ProcessId,
            DateTime.UtcNow,
            _rootDirectory);
        await WriteJsonAtomicAsync(Path.Combine(_rootDirectory, "owner.json"), owner, cancellationToken);
    }

    private Task PublishRootCurrentAsync(Generation generation, CancellationToken cancellationToken)
    {
        var current = new RootCurrentRecord(
            1,
            _ownerToken,
            generation.Info.GenerationId,
            DateTime.UtcNow);
        return WriteJsonAtomicAsync(Path.Combine(_rootDirectory, "current.json"), current, cancellationToken);
    }

    private static async Task WriteJsonAtomicAsync<T>(string path, T value, CancellationToken cancellationToken)
    {
        var fullPath = Path.GetFullPath(path);
        var parent = Path.GetDirectoryName(fullPath)!;
        if (IsReparsePoint(parent) || IsReparsePoint(fullPath))
        {
            throw new IsolatedResetException(IsolatedResetError.OwnershipProofFailed,
                "Refusing to write fixture metadata through a symlink or reparse point.");
        }
        var temporary = fullPath + "." + Guid.NewGuid().ToString("N") + ".tmp";
        var bytes = JsonSerializer.SerializeToUtf8Bytes(value, JsonOptions);
        try
        {
            await using (var stream = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None,
                             bufferSize: 4096, FileOptions.WriteThrough))
            {
                await stream.WriteAsync(bytes, cancellationToken);
                await stream.FlushAsync(cancellationToken);
                stream.Flush(flushToDisk: true);
            }
            File.Move(temporary, fullPath, overwrite: true);
        }
        finally
        {
            if (File.Exists(temporary))
            {
                File.Delete(temporary);
            }
        }
    }

    private static T ReadJson<T>(string path, IsolatedResetError error, string message)
    {
        var fullPath = Path.GetFullPath(path);
        var parent = Path.GetDirectoryName(fullPath)!;
        if (IsReparsePoint(parent) || IsReparsePoint(fullPath))
        {
            throw new IsolatedResetException(error, message);
        }

        try
        {
            var bytes = File.ReadAllBytes(fullPath);
            return JsonSerializer.Deserialize<T>(bytes, JsonOptions)
                ?? throw new IsolatedResetException(error, message);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or JsonException)
        {
            throw new IsolatedResetException(error, message, ex);
        }
    }

    private async Task VerifyOwnershipAsync(Generation generation, CancellationToken cancellationToken)
    {
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            EnsureOwnedRootIsNotReparse();
            if (IsReparsePoint(generation.DirectoryPath))
            {
                throw Ownership("The generation directory is a symlink or reparse point.");
            }

            if (!Directory.Exists(generation.DirectoryPath) ||
                !PathComparer.Equals(Path.GetDirectoryName(Path.GetFullPath(generation.DirectoryPath)),
                    Path.TrimEndingDirectorySeparator(_rootDirectory)))
            {
                throw Ownership("The generation directory is not a direct child of the owned root.");
            }

            var owner = ReadJson<RootOwnerRecord>(Path.Combine(_rootDirectory, "owner.json"),
                IsolatedResetError.OwnershipProofFailed, "The fixture owner record is missing or invalid.");
            if (owner.Schema != 1 || !TokenEquals(owner.OwnerToken, _ownerToken) ||
                owner.ProcessId != Environment.ProcessId ||
                !PathComparer.Equals(Path.TrimEndingDirectorySeparator(Path.GetFullPath(owner.RootDirectory)),
                    Path.TrimEndingDirectorySeparator(_rootDirectory)))
            {
                throw Ownership("The fixture owner proof does not match this fixture.");
            }

            var current = ReadJson<RootCurrentRecord>(Path.Combine(_rootDirectory, "current.json"),
                IsolatedResetError.OwnershipProofFailed, "The current-generation marker is missing or invalid.");
            if (current.Schema != 1 || !TokenEquals(current.OwnerToken, _ownerToken) ||
                !string.Equals(current.GenerationId, generation.Info.GenerationId, StringComparison.Ordinal))
            {
                throw Ownership("The current-generation marker is stale or belongs to another owner.");
            }

            var manifest = ReadJson<OwnershipManifest>(generation.ManifestPath,
                IsolatedResetError.OwnershipProofFailed, "The generation ownership manifest is missing or invalid.");
            if (manifest.Schema != 1 ||
                !TokenEquals(manifest.OwnerToken, _ownerToken) ||
                !string.Equals(manifest.GenerationId, generation.Info.GenerationId, StringComparison.Ordinal) ||
                manifest.ProcessId != generation.ProcessId ||
                Math.Abs((manifest.ProcessStartUtc - generation.ProcessStartUtc).TotalSeconds) > 2 ||
                manifest.AmqpPort != generation.Info.AmqpPort ||
                manifest.AdminPort != generation.Info.AdminPort ||
                !PathComparer.Equals(Path.GetFullPath(manifest.DatabasePath), Path.GetFullPath(generation.DatabasePath)) ||
                !PathComparer.Equals(Path.TrimEndingDirectorySeparator(Path.GetFullPath(manifest.RootDirectory)),
                    Path.TrimEndingDirectorySeparator(_rootDirectory)) ||
                !string.Equals(manifest.ConfigSha256, _configSha256, StringComparison.Ordinal))
            {
                throw Ownership("The generation manifest does not match the fixture-owned generation.");
            }

            if (!PathComparer.Equals(Path.GetDirectoryName(Path.GetFullPath(generation.DatabasePath)),
                    Path.GetFullPath(generation.DirectoryPath)) ||
                IsReparsePoint(generation.DatabasePath) ||
                !File.Exists(generation.DatabasePath))
            {
                throw Ownership("The generation database is not inside the owned generation directory.");
            }

            if (generation.ConfigPath is not null)
            {
                if (IsReparsePoint(generation.ConfigPath) ||
                    !File.Exists(generation.ConfigPath) ||
                    !string.Equals(Convert.ToHexString(SHA256.HashData(await File.ReadAllBytesAsync(
                        generation.ConfigPath, cancellationToken))), _configSha256, StringComparison.Ordinal))
                {
                    throw Ownership("The generation configuration copy does not match the fixture.");
                }
            }

            var process = generation.Process
                ?? throw Ownership("The owned broker process is no longer attached.");
            if (process.HasExited || process.Id != generation.ProcessId)
            {
                throw Ownership("The owned broker process is not running.");
            }

            Process live;
            try
            {
                live = Process.GetProcessById(generation.ProcessId);
            }
            catch (ArgumentException ex)
            {
                throw Ownership("The owned broker process no longer exists.", ex);
            }
            using (live)
            {
                if (live.HasExited ||
                    Math.Abs((live.StartTime.ToUniversalTime() - generation.ProcessStartUtc).TotalSeconds) > 2)
                {
                    throw Ownership("The broker process identity no longer matches the manifest.");
                }
            }

            using var http = new HttpClient { Timeout = TimeSpan.FromMilliseconds(750) };
            using var response = await http.GetAsync(
                $"http://127.0.0.1:{generation.Info.AdminPort}/health", cancellationToken);
            if (!response.IsSuccessStatusCode)
            {
                throw Ownership("The owned broker health endpoint is not ready.");
            }

            var body = await response.Content.ReadAsStringAsync(cancellationToken);
            if (!body.Contains("\"ready\":true", StringComparison.Ordinal))
            {
                throw Ownership("The owned broker health response is not ready.");
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (IsolatedResetException)
        {
            throw;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or HttpRequestException
                                       or TaskCanceledException or InvalidOperationException)
        {
            throw new IsolatedResetException(IsolatedResetError.OwnershipProofFailed,
                "Could not prove ownership of the current private generation.", ex);
        }

        static IsolatedResetException Ownership(string message, Exception? inner = null) =>
            new(IsolatedResetError.OwnershipProofFailed, message, inner);
    }

    private async Task WaitForHealthAsync(Generation generation, CancellationToken cancellationToken)
    {
        var deadline = DateTime.UtcNow + _options.StartupTimeout;
        using var http = new HttpClient { Timeout = TimeSpan.FromMilliseconds(750) };
        while (DateTime.UtcNow < deadline)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (generation.Process!.HasExited)
            {
                throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "The private broker exited before it became ready.");
            }
            try
            {
                using var response = await http.GetAsync(
                    $"http://127.0.0.1:{generation.Info.AdminPort}/health", cancellationToken);
                if (response.IsSuccessStatusCode)
                {
                    var body = await response.Content.ReadAsStringAsync(cancellationToken);
                    if (body.Contains("\"ready\":true", StringComparison.Ordinal))
                    {
                        return;
                    }
                }
            }
            catch (HttpRequestException)
            {
            }
            catch (TaskCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
            }
            await Task.Delay(50, cancellationToken);
        }
        throw new IsolatedResetException(IsolatedResetError.ResetFailed,
            "Timed out waiting for the private broker health endpoint.");
    }

    private (int AmqpPort, int AdminPort) AllocatePortPair()
    {
        lock (_portSync)
        {
            for (var attempt = 0; attempt < 50; attempt++)
            {
                var first = ReserveLoopbackPort();
                var second = ReserveLoopbackPort();
                if (first == second)
                {
                    continue;
                }

                if (_usedPorts.Add(first) && _usedPorts.Add(second))
                {
                    return (first, second);
                }

                _usedPorts.Remove(first);
                _usedPorts.Remove(second);
            }
        }
        throw new IsolatedResetException(IsolatedResetError.ResetFailed,
            "Could not reserve distinct loopback ports for a fresh generation.");
    }

    private static int ReserveLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static async Task StopProcessAsync(Generation generation, TimeSpan timeout)
    {
        var process = generation.Process;
        if (process is null)
        {
            return;
        }

        try
        {
            if (!process.HasExited)
            {
                try
                {
                    process.Kill(entireProcessTree: true);
                }
                catch (InvalidOperationException)
                {
                }
                using var cts = new CancellationTokenSource(timeout);
                await process.WaitForExitAsync(cts.Token);
            }
            if (!process.HasExited)
            {
                throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                    "The private broker process did not exit after termination.");
            }
        }
        finally
        {
            if (process.HasExited)
            {
                process.Dispose();
            }
        }
    }

    private async Task AbortStagedAsync(Generation staged)
    {
        try
        {
            await StopProcessAsync(staged, _options.ShutdownTimeout);
        }
        catch
        {
            await FaultAsync();
            return;
        }
        try
        {
            DeleteGenerationDirectory(staged, requireManifest: false);
        }
        catch
        {
            await FaultAsync();
        }
    }

    private async Task FaultAsync(Generation? alsoStop = null)
    {
        lock (_sync)
        {
            _faulted = true;
        }

        if (alsoStop is not null)
        {
            try
            {
                await StopProcessAsync(alsoStop, _options.ShutdownTimeout);
            }
            catch
            {
            }
        }
    }

    private void DeleteStagingDirectory(string directoryPath, string generationId)
    {
        EnsureOwnedRootIsNotReparse();
        var directory = Path.GetFullPath(directoryPath);
        if (IsReparsePoint(directory))
        {
            throw new IsolatedResetException(IsolatedResetError.OwnershipProofFailed,
                "Refusing to delete a symlinked or reparse-point staging directory.");
        }

        if (!PathComparer.Equals(Path.GetDirectoryName(directory),
                Path.TrimEndingDirectorySeparator(_rootDirectory)) ||
            !string.Equals(Path.GetFileName(directory), generationId, StringComparison.Ordinal))
        {
            throw new IsolatedResetException(IsolatedResetError.OwnershipProofFailed,
                "Refusing to delete a staging path outside the owned root.");
        }
        if (!Directory.Exists(directory))
        {
            return;
        }

        var entries = ValidateOwnedEntries(directory, AllowedGenerationFiles,
            "Refusing to delete unexpected content in a staging directory.");
        foreach (var entry in entries)
        {
            File.Delete(entry);
        }

        Directory.Delete(directory, recursive: false);
    }

    private void DeleteGenerationDirectory(Generation generation, bool requireManifest)
    {
        EnsureOwnedRootIsNotReparse();
        var directory = Path.GetFullPath(generation.DirectoryPath);
        if (IsReparsePoint(directory))
        {
            throw Ownership("Refusing to delete a symlinked or reparse-point generation directory.");
        }

        if (!PathComparer.Equals(Path.GetDirectoryName(directory),
                Path.TrimEndingDirectorySeparator(_rootDirectory)) ||
            !string.Equals(Path.GetFileName(directory), generation.Info.GenerationId, StringComparison.Ordinal))
        {
            throw Ownership("Refusing to delete a directory that is not this generation's owned path.");
        }
        if (!Directory.Exists(directory))
        {
            if (requireManifest)
            {
                throw Ownership("The retired generation directory is unexpectedly missing.");
            }

            return;
        }

        var expectedManifest = Path.Combine(directory, "ownership.json");
        if (!PathComparer.Equals(Path.GetFullPath(generation.ManifestPath), expectedManifest))
        {
            throw Ownership("The generation manifest path is not inside the owned generation directory.");
        }

        if (File.Exists(generation.ManifestPath))
        {
            var manifest = ReadJson<OwnershipManifest>(generation.ManifestPath,
                IsolatedResetError.OwnershipProofFailed, "The retired generation manifest is invalid.");
            if (manifest.Schema != 1 ||
                !TokenEquals(manifest.OwnerToken, _ownerToken) ||
                !string.Equals(manifest.GenerationId, generation.Info.GenerationId, StringComparison.Ordinal))
            {
                throw Ownership("The retired generation manifest belongs to another owner or generation.");
            }
        }
        else if (requireManifest)
        {
            throw Ownership("The retired generation has no ownership manifest.");
        }

        var entries = ValidateOwnedEntries(directory, AllowedGenerationFiles,
            "Refusing to delete unexpected content in the fixture-owned generation directory.");
        foreach (var entry in entries)
        {
            File.Delete(entry);
        }

        Directory.Delete(directory, recursive: false);

        static IsolatedResetException Ownership(string message) =>
            new(IsolatedResetError.OwnershipProofFailed, message);
    }

    private static string[] ValidateOwnedEntries(
        string directory,
        HashSet<string> allowedNames,
        string refusalMessage)
    {
        var fullDirectory = Path.GetFullPath(directory);
        var entries = Directory.EnumerateFileSystemEntries(fullDirectory).ToArray();
        foreach (var entry in entries)
        {
            var fullEntry = Path.GetFullPath(entry);
            if (!PathComparer.Equals(Path.GetDirectoryName(fullEntry), fullDirectory) ||
                !allowedNames.Contains(Path.GetFileName(fullEntry)) ||
                IsReparsePoint(fullEntry))
            {
                throw new IsolatedResetException(IsolatedResetError.OwnershipProofFailed, refusalMessage);
            }
            FileAttributes attributes;
            try
            {
                attributes = File.GetAttributes(fullEntry);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                throw new IsolatedResetException(IsolatedResetError.OwnershipProofFailed, refusalMessage, ex);
            }
            if ((attributes & FileAttributes.Directory) != 0)
            {
                throw new IsolatedResetException(IsolatedResetError.OwnershipProofFailed, refusalMessage);
            }
        }
        return entries;
    }

    private static bool IsReparsePoint(string path)
    {
        try
        {
            if ((File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0)
            {
                return true;
            }
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return true;
        }
        try
        {
            if (new FileInfo(path).LinkTarget is not null)
            {
                return true;
            }
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return true;
        }
        try
        {
            if (new DirectoryInfo(path).LinkTarget is not null)
            {
                return true;
            }
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return true;
        }
        return false;
    }

    private void EnsureOwnedRootIsNotReparse()
    {
        if (IsReparsePoint(_rootDirectory))
        {
            throw new IsolatedResetException(IsolatedResetError.OwnershipProofFailed,
                "The private fixture root is a symlink or reparse point.");
        }
    }

    private static void EnsureDirectoryIsNotReparse(string path)
    {
        if (IsReparsePoint(path))
        {
            throw new IsolatedResetException(IsolatedResetError.OwnershipProofFailed,
                "A private fixture directory is a symlink or reparse point.");
        }
    }

    private static bool TokenEquals(string? left, string right) =>
        left is not null && CryptographicOperations.FixedTimeEquals(
            System.Text.Encoding.ASCII.GetBytes(left),
            System.Text.Encoding.ASCII.GetBytes(right));

    internal void ReleaseLease(IsolatedResetLease lease)
    {
        lock (_sync)
        {
            if (lease.Released)
            {
                return;
            }

            lease.MarkReleased();
            if (lease.Generation.LeaseCount > 0)
            {
                lease.Generation.LeaseCount--;
            }

            if (_activeLeases > 0)
            {
                _activeLeases--;
            }
        }
    }

    internal void EnsureLeaseCurrent(IsolatedResetLease lease)
    {
        lock (_sync)
        {
            ThrowIfDisposed();
            if (lease.Released)
            {
                throw new IsolatedResetException(IsolatedResetError.StaleGeneration,
                    "The fixture lease has already been released.");
            }

            if (_faulted)
            {
                throw new IsolatedResetException(IsolatedResetError.FixtureFaulted,
                    "The fixture is faulted.");
            }

            if (!ReferenceEquals(_current, lease.Generation))
            {
                throw new IsolatedResetException(IsolatedResetError.StaleGeneration,
                    "The fixture lease belongs to a retired generation.");
            }
        }
    }

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
    }

    public async ValueTask DisposeAsync()
    {
        Generation? current;
        lock (_sync)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            current = _current;
            _current = null;
        }

        Exception? failure = null;
        if (current is not null)
        {
            try
            {
                await StopProcessAsync(current, _options.ShutdownTimeout);
            }
            catch (Exception ex)
            {
                failure = ex;
            }
            try
            {
                DeleteGenerationDirectory(current, requireManifest: false);
            }
            catch (Exception ex)
            {
                failure ??= ex;
            }
        }

        try
        {
            await CleanupOwnedRootAsync();
        }
        catch (Exception ex)
        {
            failure ??= ex;
        }
        finally
        {
            lock (ActiveRootsSync)
            {
                ActiveRoots.Remove(_rootDirectory);
            }
        }

        if (failure is not null)
        {
            throw new IsolatedResetException(IsolatedResetError.ResetFailed,
                "Fixture cleanup did not complete safely.", failure);
        }
    }

    private async Task CleanupOwnedRootAsync()
    {
        _rootLock.Dispose();

        EnsureOwnedRootIsNotReparse();
        if (!Directory.Exists(_rootDirectory))
        {
            return;
        }

        var ownerPath = Path.Combine(_rootDirectory, "owner.json");
        if (!File.Exists(ownerPath))
        {
            return;
        }

        var owner = ReadJson<RootOwnerRecord>(ownerPath,
            IsolatedResetError.OwnershipProofFailed, "The fixture owner record is invalid.");
        if (!TokenEquals(owner.OwnerToken, _ownerToken))
        {
            return;
        }

        var entries = ValidateOwnedEntries(_rootDirectory, AllowedRootFiles,
            "Refusing to delete unexpected content in the fixture-owned root.");
        foreach (var entry in entries)
        {
            File.Delete(entry);
        }

        Directory.Delete(_rootDirectory, recursive: false);
        await Task.CompletedTask;
    }

    private async Task DisposeAfterFailedStartAsync()
    {
        try
        {
            lock (_sync)
            {
                _disposed = true;
                _current = null;
            }
            _rootLock?.Dispose();
            if (IsReparsePoint(_rootDirectory) || !Directory.Exists(_rootDirectory))
            {
                return;
            }

            var ownerPath = Path.Combine(_rootDirectory, "owner.json");
            if (File.Exists(ownerPath))
            {
                var owner = ReadJson<RootOwnerRecord>(ownerPath,
                    IsolatedResetError.OwnershipProofFailed, "The fixture owner record is invalid.");
                if (!TokenEquals(owner.OwnerToken, _ownerToken))
                {
                    return;
                }
            }
            var entries = ValidateOwnedEntries(_rootDirectory, AllowedRootFiles,
                "Refusing to delete unexpected content in the fixture-owned root.");
            foreach (var entry in entries)
            {
                File.Delete(entry);
            }

            Directory.Delete(_rootDirectory, recursive: false);
        }
        catch
        {
        }
        await Task.CompletedTask;
    }

    internal enum GenerationState
    {
        Starting,
        Current,
        Retired
    }

    internal sealed class Generation
    {
        public Generation(
            string generationId,
            string directoryPath,
            string databasePath,
            string? configPath,
            string manifestPath,
            int amqpPort,
            int adminPort,
            Process process,
            DateTime processStartUtc,
            Task<string> standardOutput,
            Task<string> standardError)
        {
            Process = process;
            ProcessId = process.Id;
            ProcessStartUtc = processStartUtc;
            StandardOutput = standardOutput;
            StandardError = standardError;
            Info = new IsolatedGenerationInfo(
                generationId,
                amqpPort,
                adminPort,
                databasePath,
                directoryPath,
                manifestPath,
                $"Endpoint=sb://127.0.0.1:{amqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
                $"Endpoint=sb://127.0.0.1:{adminPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
        }

        public IsolatedGenerationInfo Info { get; }
        public string GenerationId => Info.GenerationId;
        public string DirectoryPath => Info.GenerationDirectory;
        public string DatabasePath => Info.DatabasePath;
        public string? ConfigPath { get; }
        public string ManifestPath => Info.OwnershipManifestPath;
        public int ProcessId { get; }
        public DateTime ProcessStartUtc { get; }
        public Process? Process { get; set; }
        public Task<string> StandardOutput { get; }
        public Task<string> StandardError { get; }
        public GenerationState State { get; set; } = GenerationState.Starting;
        public int LeaseCount { get; set; }
    }

    public sealed class IsolatedResetLease : IDisposable
    {
        private readonly IsolatedResetFixture _fixture;
        private bool _released;

        internal IsolatedResetLease(IsolatedResetFixture fixture, Generation generation)
        {
            _fixture = fixture;
            Generation = generation;
            Info = generation.Info;
        }

        internal Generation Generation { get; }
        internal bool Released => Volatile.Read(ref _released);
        public IsolatedGenerationInfo Info { get; }
        public string GenerationId => Info.GenerationId;
        public int AmqpPort => Info.AmqpPort;
        public int AdminPort => Info.AdminPort;
        public string DatabasePath => Info.DatabasePath;
        public string GenerationDirectory => Info.GenerationDirectory;
        public string OwnershipManifestPath => Info.OwnershipManifestPath;
        public string AmqpConnectionString => Info.AmqpConnectionString;
        public string AdminConnectionString => Info.AdminConnectionString;

        public void EnsureCurrent() => _fixture.EnsureLeaseCurrent(this);

        internal void MarkReleased() => Volatile.Write(ref _released, true);

        public void Dispose() => _fixture.ReleaseLease(this);
    }
}
