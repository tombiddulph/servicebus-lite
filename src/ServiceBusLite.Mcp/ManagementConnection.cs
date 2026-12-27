using System.Security.Cryptography;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Mcp;

internal sealed record NamespaceResult(
    bool Ready,
    string Version,
    string StorageMode,
    string[] Features,
    string ClockMode,
    DateTimeOffset? BrokerUtcNow);

internal sealed class StaleCursorException() : ArgumentException("The cursor is stale or does not belong to this request.");

/// <summary>
/// Shares one lazy local-management connection across MCP tool calls. Reads are bounded by a
/// concurrency slot and a five-second deadline that includes waiting for the gate and connecting.
/// Failures are never replayed, and cursor state is invalidated whenever a new connection is opened.
/// </summary>
internal sealed class ManagementConnection : IAsyncDisposable
{
    internal static readonly TimeSpan OperationDeadline = TimeSpan.FromSeconds(5);
    private const int MaxConcurrentOperations = 4;
    private const int MaxCursorEntries = 256;
    // Scope includes all filters, escaped JSON and fully qualified subscription names.
    private const int MaxCursorScopeCharacters = 32 * 1024;
    private const int MaxCursorValueCharacters = 16 * 1024;

    private static readonly (LocalManagementCapabilities Capability, string Name)[] FeatureNames =
    [
        (LocalManagementCapabilities.Reader, "reader"), (LocalManagementCapabilities.Metrics, "metrics"),
        (LocalManagementCapabilities.Activity, "activity"), (LocalManagementCapabilities.ActivityCapture, "activityCapture"),
        (LocalManagementCapabilities.ConfigurationPreview, "configurationPreview"), (LocalManagementCapabilities.Sender, "sender"),
        (LocalManagementCapabilities.Redrive, "redrive"), (LocalManagementCapabilities.RoutingPreview, "routingPreview"),
        (LocalManagementCapabilities.Receiver, "receiver"), (LocalManagementCapabilities.Removal, "removal"),
        (LocalManagementCapabilities.EntityManager, "entityManager"), (LocalManagementCapabilities.RuleManager, "ruleManager")
    ];

    // Managed-only gate/CTS never use WaitHandle or timers; not disposing them avoids shutdown races.
    private readonly SemaphoreSlim _slots = new(MaxConcurrentOperations, MaxConcurrentOperations);
    private readonly SemaphoreSlim _connectLock = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationToken _lifetimeToken;
    private readonly LocalManagementClientOptions _options;
    private readonly Lock _cursorLock = new();
    private readonly Dictionary<string, CursorEntry> _cursors = [];
    private readonly Queue<string> _cursorOrder = new();
    private LocalManagementClient? _client;
    private long _generation;
    private int _disposed;

    public ManagementConnection()
    {
        var instance = Environment.GetEnvironmentVariable(LocalManagementChannel.InstanceEnvironmentVariable);
        if (instance is not null)
        {
            try
            {
                LocalManagementChannel.ValidateInstance(instance);
            }
            catch (ArgumentException ex)
            {
                throw new InvalidOperationException(
                    $"Set {LocalManagementChannel.InstanceEnvironmentVariable} to 1-24 ASCII letters, digits, or internal hyphens, or unset it.",
                    ex);
            }
        }
        _options = new LocalManagementClientOptions
        {
            Instance = instance,
            ExpectedDiscoveryIdentity = Environment.GetEnvironmentVariable(AspireManagementIdentity.IdentityEnvironmentVariable)
        };
        _lifetimeToken = _lifetime.Token;
    }

    internal long Generation
    {
        get
        {
            lock (_cursorLock)
            {
                return _generation;
            }
        }
    }

    public Task<NamespaceResult> GetNamespaceAsync(CancellationToken cancellationToken) =>
        ExecuteAsync(async (client, token) =>
        {
            BrokerSummary broker = await client.GetBrokerAsync(token).ConfigureAwait(false);
            return new NamespaceResult(broker.Ready, broker.Version, broker.StorageMode,
                DescribeFeatures(client.Capabilities), BrokerClockValidation.ModeLabel(broker.ClockMode),
                broker.BrokerUtcNow);
        }, cancellationToken);

    /// <summary>
    /// Executes one read over the shared client with a five-second deadline that also covers gate
    /// waiting and lazy connection establishment. The action runs off the caller's loop so even
    /// synchronous management reads cannot block stdio request dispatch.
    /// </summary>
    public async Task<T> ExecuteAsync<T>(Func<LocalManagementClient, CancellationToken, Task<T>> action,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(action);
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lifetimeToken);
        linked.CancelAfter(OperationDeadline);
        var token = linked.Token;
        var acquired = false;
        var ownedByAction = false;
        try
        {
            await _slots.WaitAsync(token).ConfigureAwait(false);
            acquired = true;
            var client = await GetClientAsync(token).ConfigureAwait(false);
            var running = Task.Run(() => action(client, token), CancellationToken.None);
            ownedByAction = true;
            acquired = false;
            _ = running.ContinueWith(static (completed, state) =>
            {
                _ = completed.Exception;
                var handoff = ((SemaphoreSlim Slots, CancellationTokenSource Source))state!;
                handoff.Slots.Release();
                handoff.Source.Dispose();
            }, (_slots, linked), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            return await running.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException) when (Volatile.Read(ref _disposed) != 0)
        {
            throw Disposed();
        }
        catch (OperationCanceledException ex)
        {
            throw new TimeoutException("The local management request exceeded the deadline.", ex);
        }
        finally
        {
            if (acquired)
            {
                _slots.Release();
            }

            if (!ownedByAction)
            {
                linked.Dispose();
            }
        }
    }

    public string? ResumeCursor(string scope, string? cursor, long? generation = null)
    {
        ValidateScope(scope);
        if (cursor is null)
        {
            return null;
        }

        if (cursor.Length is < 8 or > 128)
        {
            throw new StaleCursorException();
        }

        lock (_cursorLock)
        {
            var current = _generation;
            if (generation is long expected && expected != current)
            {
                throw new StaleCursorException();
            }

            if (!_cursors.TryGetValue(cursor, out var entry) || entry.Generation != current ||
                !string.Equals(entry.Scope, scope, StringComparison.Ordinal))
            {
                throw new StaleCursorException();
            }

            return entry.Value;
        }
    }

    public string? ContinueCursor(string scope, string? position, long? generation = null)
    {
        ValidateScope(scope);
        if (position is null)
        {
            return null;
        }

        if (position.Length > MaxCursorValueCharacters)
        {
            throw new ArgumentException("The continuation position is too large.", nameof(position));
        }

        lock (_cursorLock)
        {
            var current = _generation;
            var cursorGeneration = generation ?? current;
            while (_cursorOrder.TryPeek(out var oldest) && _cursors.Count >= MaxCursorEntries)
            {
                _cursorOrder.Dequeue();
                _cursors.Remove(oldest);
            }

            string cursor;
            do
            {
                cursor = "c_" + Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
            }
            while (_cursors.ContainsKey(cursor));

            _cursors.Add(cursor, new CursorEntry(scope, position, cursorGeneration));
            _cursorOrder.Enqueue(cursor);
            return cursor;
        }
    }

    private async Task<LocalManagementClient> GetClientAsync(CancellationToken cancellationToken)
    {
        await _connectLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_client is { IsConnected: true } connected)
            {
                return connected;
            }

            if (_client is { } stale)
            {
                _client = null;
                InvalidateCursors();
                await stale.DisposeAsync().ConfigureAwait(false);
            }

            var options = _options;
            if (options.ExpectedDiscoveryIdentity is { } identity)
            {
                var selected = Environment.GetEnvironmentVariable("SERVICEBUSLITE_MCP_DISCOVERY_INSTANCE");
                var instance = await AspireManagementDiscovery.ResolveAsync(identity, selected, cancellationToken)
                    .ConfigureAwait(false);
                options = options with { Instance = instance };
            }
            var client = await LocalManagementClient.ConnectAsync(options, cancellationToken).ConfigureAwait(false);
            if (Volatile.Read(ref _disposed) != 0)
            {
                await client.DisposeAsync().ConfigureAwait(false);
                throw Disposed();
            }

            _client = client;
            InvalidateCursors();
            return client;
        }
        finally
        {
            _connectLock.Release();
        }
    }

    private void InvalidateCursors()
    {
        lock (_cursorLock)
        {
            _generation++;
            _cursors.Clear();
            _cursorOrder.Clear();
        }
    }

    private static void ValidateScope(string scope)
    {
        ArgumentNullException.ThrowIfNull(scope);

        if (scope.Length is < 1 or > MaxCursorScopeCharacters)
        {
            throw new ArgumentException("Invalid cursor scope length.", nameof(scope));
        }

        foreach (var character in scope)
        {
            if (char.IsControl(character))
            {
                throw new ArgumentException("The cursor scope contains invalid characters.", nameof(scope));
            }
        }
    }

    private static string[] DescribeFeatures(LocalManagementCapabilities capabilities) =>
        [.. FeatureNames
            .Where(feature => (capabilities & feature.Capability) == feature.Capability)
            .Select(feature => feature.Name)];

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        _lifetime.Cancel();
        await _connectLock.WaitAsync().ConfigureAwait(false);
        try
        {
            InvalidateCursors();
            if (_client is { } client)
            {
                _client = null;
                await client.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _connectLock.Release();
        }
    }

    private static ObjectDisposedException Disposed() => new(nameof(ManagementConnection));

    private sealed record CursorEntry(string Scope, string Value, long Generation);
}
