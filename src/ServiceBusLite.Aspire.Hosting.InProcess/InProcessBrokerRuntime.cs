using System.Net;
using System.Net.Sockets;
using System.Xml.Linq;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Native.Administration;

namespace ServiceBusLite.Aspire.Hosting.InProcess;

internal sealed class InProcessBrokerRuntime : IAsyncDisposable
{
    private static readonly XNamespace ServiceBusNamespace =
        "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    private readonly QueueMetadataStore _store;
    private readonly AmqpHost _broker;
    private readonly NativeAdministrationServer _adminServer;
    private readonly LocalManagementServer? _localManagementServer;
    private readonly ExplorerHostServer? _explorerServer;
    private int _disposed;

    private InProcessBrokerRuntime(
        QueueMetadataStore store,
        AmqpHost broker,
        int amqpPort,
        NativeAdministrationServer adminServer,
        IManagementReader managementReader,
        LocalManagementServer? localManagementServer,
        ExplorerHostServer? explorerServer)
    {
        _store = store;
        _broker = broker;
        AmqpPort = amqpPort;
        _adminServer = adminServer;
        Reader = managementReader;
        _localManagementServer = localManagementServer;
        _explorerServer = explorerServer;
    }

    public int AmqpPort { get; }
    public int HttpPort => _adminServer.Port;
    public Uri? ExplorerEndpoint => _explorerServer?.Endpoint;
    public bool IsReady => Volatile.Read(ref _disposed) == 0 && _broker.IsReady;
    public IManagementReader Reader { get; }
    public IActivityReader ActivityReader => (IActivityReader)Reader;
    public IMessageRemoval Removal => (IMessageRemoval)Reader;
    public IRedrive Redrive => (IRedrive)Reader;

    public static async Task<InProcessBrokerRuntime> StartAsync(
        string? configJson,
        string? databasePath,
        TimeProvider clock,
        bool enableManagementUi,
        Action<string> warn,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var store = QueueMetadataStore.OpenForHost(databasePath);
        try
        {
            var configured = configJson is not null;
            if (configJson is not null)
            {
                var parsed = ConfigJsonParser.Parse(configJson);
                store.SeedQueues(parsed, warn);
            }

            AmqpHost? broker = null;
            int amqpPort = 0;
            for (var attempt = 0; ; attempt++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                amqpPort = GetAvailablePort();
                var candidate = new AmqpHost(amqpPort, store, timeProvider: clock);
                try
                {
                    candidate.Start();
                    broker = candidate;
                    break;
                }
                catch (Exception ex) when (attempt < 9 &&
                    ex.GetBaseException() is SocketException { SocketErrorCode: SocketError.AddressAlreadyInUse })
                {
                    candidate.Dispose();
                }
                catch
                {
                    candidate.Dispose();
                    throw;
                }
            }

            NativeAdministrationServer? adminServer = null;
            LocalManagementServer? localManagement = null;
            ExplorerHostServer? explorer = null;
            try
            {
                adminServer = await NativeAdministrationServer.StartAsync(
                    store,
                    cancellationToken,
                    port: 0,
                    isReady: () => broker.IsReady,
                    prometheusEnabled: false).ConfigureAwait(false);

                var reader = broker.CreateManagementReader(configured);
                if (enableManagementUi)
                {
                    var instanceId = $"ip-{Guid.NewGuid().ToString("N")[..12]}";
                    localManagement = await StartLocalManagementAsync(store, reader, instanceId, cancellationToken)
                        .ConfigureAwait(false);
                    explorer = await ExplorerHostServer.StartAsync(new ExplorerHostOptions
                    {
                        Port = 0,
                        Enabled = true,
                        MappedPorts = false,
                        UiOrigin = null,
                        LocalManagement = new LocalManagementClientOptions
                        {
                            Instance = instanceId,
                            Capability = localManagement.Capability
                        }
                    }, cancellationToken).ConfigureAwait(false);
                }

                return new InProcessBrokerRuntime(store, broker, amqpPort, adminServer, reader, localManagement, explorer);
            }
            catch
            {
                if (explorer is not null)
                {
                    await explorer.DisposeAsync().ConfigureAwait(false);
                }

                if (localManagement is not null)
                {
                    await localManagement.DisposeAsync().ConfigureAwait(false);
                }

                if (adminServer is not null)
                {
                    await adminServer.DisposeAsync().ConfigureAwait(false);
                }

                broker.Dispose();
                throw;
            }
        }
        catch
        {
            store.Dispose();
            throw;
        }
    }

    public void AdvanceTime()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        _broker.AdvanceTime();
    }

    public Task ResetStateAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        foreach (var binding in _broker.Registry.Snapshot())
        {
            cancellationToken.ThrowIfCancellationRequested();
            binding.RootQueue.Purge();
        }

        _broker.AdvanceTime();
        return Task.CompletedTask;
    }

    public void SetEntityReceiveStatus(EntityKind kind, string entityName, string? topicName, MessagingStatus status)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (kind == EntityKind.Queue)
        {
            var existing = _store.Get(entityName)
                ?? throw new InvalidOperationException($"Queue '{entityName}' was not found.");
            var xml = XElement.Parse(existing.DescriptionXml);
            xml.SetElementValue(ServiceBusNamespace + "Status", status.ToString());
            if (!_store.TryUpdate(new QueueMetadata(existing.Name, xml.ToString(SaveOptions.DisableFormatting))))
            {
                throw new InvalidOperationException($"Failed to update queue '{entityName}'.");
            }

            return;
        }

        if (kind == EntityKind.Subscription && topicName is not null)
        {
            var path = $"{topicName}/Subscriptions/{entityName}";
            foreach (var binding in _broker.Registry.Snapshot())
            {
                if (string.Equals(binding.RootQueue.Name, path, StringComparison.OrdinalIgnoreCase))
                {
                    var current = binding.RootQueue.Options;
                    var updated = new QueueOptions
                    {
                        Status = status,
                        DefaultTimeToLive = current.DefaultTimeToLive,
                        MaxDeliveryCount = current.MaxDeliveryCount,
                        LockDuration = current.LockDuration,
                        DeadLetterOnExpiration = current.DeadLetterOnExpiration,
                        RequiresDuplicateDetection = current.RequiresDuplicateDetection,
                        DuplicateDetectionHistoryTimeWindow = current.DuplicateDetectionHistoryTimeWindow,
                        ForwardTo = current.ForwardTo,
                        ForwardDeadLetteredMessagesTo = current.ForwardDeadLetteredMessagesTo,
                        RequiresSession = current.RequiresSession
                    };
                    _broker.Registry.Update(path, updated, null);
                    return;
                }
            }

            throw new InvalidOperationException($"Subscription '{path}' was not found.");
        }

        throw new InvalidOperationException($"Cannot change receive status on entity kind '{kind}'.");
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        using var store = _store;
        using var broker = _broker;
        if (_explorerServer is not null)
        {
            await _explorerServer.DisposeAsync().ConfigureAwait(false);
        }

        if (_localManagementServer is not null)
        {
            await _localManagementServer.DisposeAsync().ConfigureAwait(false);
        }

        await _adminServer.DisposeAsync().ConfigureAwait(false);
    }

    private static Task<LocalManagementServer> StartLocalManagementAsync(
        QueueMetadataStore store,
        IManagementReader reader,
        string instanceId,
        CancellationToken cancellationToken) =>
        LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instanceId,
            Reader = reader,
            Sender = reader as IMessageSender,
            Redrive = reader as IRedrive,
            RoutingPreview = reader as IRoutingPreview,
            Receiver = reader as IManagementReceiver,
            Removal = reader as IMessageRemoval,
            EntityManager = new EntityManager(store),
            RuleManager = new RuleManager(store),
            ConfigurationPreview = new ConfigurationPreview(store),
            MetricReader = reader as IMetricReader,
            ActivityReader = reader as IActivityReader,
            ActivityCapture = reader as IActivityCapture
        }, cancellationToken);

    private static int GetAvailablePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
