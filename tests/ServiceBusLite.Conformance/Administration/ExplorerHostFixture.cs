using ServiceBusLite.Administration;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Conformance.Administration;

/// <summary>
/// Starts an isolated local management IPC channel and the separate Explorer host for a test.
/// Each fixture uses its own management instance name so tests can run in parallel.
/// </summary>
internal sealed class ExplorerHostFixture : IAsyncDisposable
{
    private readonly LocalManagementServer _channel;
    private readonly ExplorerHostServer _host;
    private readonly LocalManagementClientOptions _clientOptions;

    private ExplorerHostFixture(LocalManagementServer channel, ExplorerHostServer host,
        LocalManagementClientOptions clientOptions)
    {
        _channel = channel;
        _host = host;
        _clientOptions = clientOptions;
    }

    public ExplorerHostServer Host => _host;
    public Uri Endpoint => _host.Endpoint;
    public int Port => _host.Port;
    public LocalManagementServer Channel => _channel;
    public LocalManagementClientOptions ClientOptions => _clientOptions;

    public static async Task<ExplorerHostFixture> StartAsync(
        IManagementReader reader,
        QueueMetadataStore? store = null,
        LocalManagementServerOptions? channelOptions = null,
        ExplorerHostOptions? hostOptions = null,
        CancellationToken cancellationToken = default)
    {
        var instance = channelOptions?.Instance ?? $"cf-{Guid.NewGuid():N}"[..16];
        var effectiveChannel = (channelOptions ?? new LocalManagementServerOptions()) with
        {
            Enabled = true,
            Instance = instance,
            Reader = reader
        };
        if (store is not null)
        {
            effectiveChannel = effectiveChannel with
            {
                ConfigurationPreview = effectiveChannel.ConfigurationPreview ?? new ConfigurationPreview(store)
            };
            if (reader is IMessageSender)
            {
                effectiveChannel = effectiveChannel with
                {
                    EntityManager = effectiveChannel.EntityManager ?? new EntityManager(store),
                    RuleManager = effectiveChannel.RuleManager ?? new RuleManager(store)
                };
            }
        }

        var channel = await LocalManagementServer.StartAsync(effectiveChannel, cancellationToken);
        ExplorerHostServer? host = null;
        try
        {
            var clientOptions = new LocalManagementClientOptions
            {
                Instance = instance,
                Capability = channel.Capability,
                ConnectTimeout = TimeSpan.FromSeconds(2),
                RequestTimeout = TimeSpan.FromSeconds(15)
            };
            var effectiveHost = (hostOptions ?? new ExplorerHostOptions()) with
            {
                Enabled = true,
                LocalManagement = hostOptions?.LocalManagement is { } local
                    ? local with { Instance = local.Instance ?? instance }
                    : clientOptions
            };
            host = await ExplorerHostServer.StartAsync(effectiveHost, cancellationToken);
            return new ExplorerHostFixture(channel, host, clientOptions);
        }
        catch
        {
            if (host is not null)
            {
                await host.DisposeAsync();
            }

            await channel.DisposeAsync();
            throw;
        }
    }

    public static Task<ExplorerHostServer> StartDisabledAsync(ExplorerHostOptions? options = null,
        CancellationToken cancellationToken = default) =>
        ExplorerHostServer.StartAsync((options ?? new ExplorerHostOptions()) with
        {
            Enabled = false,
            LocalManagement = null
        }, cancellationToken);

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _host.DisposeAsync();
        }
        finally
        {
            await _channel.DisposeAsync();
        }
    }
}
