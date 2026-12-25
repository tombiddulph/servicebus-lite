using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Mcp;

internal sealed record NamespaceResult(bool Ready, string Version, string StorageMode, string[] Features);

/// <summary>Serializes namespace reads over one lazy connection; failures are never replayed.</summary>
internal sealed class ManagementConnection : IAsyncDisposable
{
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
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly CancellationTokenSource _lifetime = new();
    private readonly CancellationToken _lifetimeToken;
    private readonly LocalManagementClientOptions _options;
    private LocalManagementClient? _client;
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
        _options = new LocalManagementClientOptions { Instance = instance };
        _lifetimeToken = _lifetime.Token;
    }

    public async Task<NamespaceResult> GetNamespaceAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lifetimeToken);
        try
        {
            await _gate.WaitAsync(linked.Token).ConfigureAwait(false);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
                if (_client is not { IsConnected: true })
                {
                    if (_client is { } stale)
                    {
                        _client = null;
                        await stale.DisposeAsync().ConfigureAwait(false);
                    }
                    _client = await LocalManagementClient.ConnectAsync(_options, linked.Token).ConfigureAwait(false);
                }
                BrokerSummary broker = await _client.GetBrokerAsync(linked.Token).ConfigureAwait(false);
                return new NamespaceResult(broker.Ready, broker.Version, broker.StorageMode,
                    DescribeFeatures(_client.Capabilities));
            }
            finally
            {
                _gate.Release();
            }
        }
        catch (OperationCanceledException) when (Volatile.Read(ref _disposed) != 0 && !cancellationToken.IsCancellationRequested)
        {
            throw Disposed();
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
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_client is { } client)
            {
                _client = null;
                await client.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private static ObjectDisposedException Disposed() => new(nameof(ManagementConnection));
}
