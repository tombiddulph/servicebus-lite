using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Administration;

namespace ServiceBusLite.Testing;

public sealed class ServiceBusLiteOptions
{
    public string? DatabasePath { get; set; }
    public string? ConfigurationPath { get; set; }
    public DateTimeOffset? InitialTime { get; set; }
    public bool WatchConfiguration { get; set; }
    public bool AllowConfigurationEdits { get; set; }
}

/// <summary>Owns an isolated broker and two loopback listeners for one test fixture.</summary>
public sealed class ServiceBusLiteHost : IAsyncDisposable
{
    private readonly AmqpHost _broker;
    private readonly NativeAdministrationServer _server;
    private readonly TimeProvider _clock;
    private readonly string? _configurationPath;
    private readonly ConfigFileWatcher? _configurationWatcher;
    private readonly Lock _warningsGate = new();
    private readonly List<string> _configurationWarnings = [];
    private int _disposed;

    private ServiceBusLiteHost(AmqpHost broker, int port, NativeAdministrationServer server, TimeProvider clock,
        string? configurationPath, bool watchConfiguration)
    {
        _broker = broker;
        _server = server;
        _clock = clock;
        _configurationPath = configurationPath;
        if (watchConfiguration)
        {
            _configurationWatcher = new ConfigFileWatcher(configurationPath!, server.Store, RecordWarning);
        }

        ConnectionString = Connection(port);
        AdministrationConnectionString = Connection(server.Port);
        Administration = new ServiceBusAdministrationClient(AdministrationConnectionString);
        _configurationWatcher?.Start();
    }

    public string ConnectionString { get; }
    public string AdministrationConnectionString { get; }
    public ServiceBusAdministrationClient Administration { get; }
    public DateTimeOffset UtcNow => _clock.GetUtcNow();
    public IReadOnlyList<string> ConfigurationWarnings
    {
        get
        {
            lock (_warningsGate)
            {
                return [.. _configurationWarnings];
            }
        }
    }

    public static async Task<ServiceBusLiteHost> StartAsync(
        Action<ServiceBusLiteOptions>? configure = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var options = new ServiceBusLiteOptions();
        configure?.Invoke(options);
        if (options.WatchConfiguration && options.ConfigurationPath is null)
        {
            throw new InvalidOperationException("Set ConfigurationPath when WatchConfiguration is enabled.");
        }

        TimeProvider clock = options.InitialTime is { } start ? new ManualClock(start) : TimeProvider.System;
        var store = new QueueMetadataStore(options.DatabasePath)
        {
            Clock = clock,
            AllowConfigurationEdits = options.AllowConfigurationEdits
        };
        try
        {
            if (options.ConfigurationPath is { } path)
            {
                var config = ConfigJsonParser.Parse(await File.ReadAllTextAsync(path, cancellationToken));
                store.SeedQueues(config, message =>
                {
                    // Partitioning is accepted as compatibility metadata and warns by design.
                    if (!message.Contains("is not simulated", StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException(message);
                    }
                });
            }

            // The loopback listener requires an explicit port. Retry if another process wins the bind.
            for (var attempt = 0; ; attempt++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var port = GetAvailablePort();
                var broker = new AmqpHost(port, store, timeProvider: clock);
                try
                {
                    broker.Start();
                }
                catch (Exception ex) when (attempt < 9 &&
                    ex.GetBaseException() is SocketException { SocketErrorCode: SocketError.AddressAlreadyInUse })
                {
                    broker.Dispose();
                    continue;
                }
                catch
                {
                    broker.Dispose();
                    throw;
                }

                NativeAdministrationServer? server = null;
                try
                {
                    server = await NativeAdministrationServer.StartAsync(store, cancellationToken,
                        isReady: () => broker.IsReady, prometheusEnabled: false);
                    return new ServiceBusLiteHost(broker, port, server, clock, options.ConfigurationPath,
                        options.WatchConfiguration);
                }
                catch
                {
                    if (server is not null)
                    {
                        await server.DisposeAsync();
                    }

                    broker.Dispose();
                    throw;
                }
            }
        }
        catch
        {
            store.Dispose();
            throw;
        }
    }

    /// <summary>Deterministically applies the current ConfigurationPath file without waiting for file watcher events.</summary>
    public async Task<ConfigurationReloadResult> ReloadConfigurationAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (_configurationPath is null)
        {
            throw new InvalidOperationException("Set ConfigurationPath before reloading configuration.");
        }

        return await ConfigurationReloader.ReloadFileAsync(_configurationPath, _server.Store, RecordWarning, null,
            cancellationToken);
    }

    public ServiceBusClient CreateClient(ServiceBusClientOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        return new ServiceBusClient(ConnectionString, options ?? new ServiceBusClientOptions());
    }

    /// <summary>Advances broker UTC deadlines. Network and SDK timeouts still use real time.</summary>
    public void AdvanceTime(TimeSpan elapsed)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (_clock is not ManualClock clock)
        {
            throw new InvalidOperationException("Set InitialTime when starting the host to enable manual time.");
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(elapsed, TimeSpan.Zero);
        clock.Advance(elapsed);
        _broker.AdvanceTime();
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _configurationWatcher?.Dispose();
        using var store = _server.Store;
        using var broker = _broker;
        await _server.DisposeAsync();
    }

    private void RecordWarning(string message)
    {
        lock (_warningsGate)
        {
            _configurationWarnings.Add(message);
        }
    }

    private static int GetAvailablePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static string Connection(int port) =>
        $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    private sealed class ManualClock(DateTimeOffset start) : TimeProvider
    {
        private readonly Lock _gate = new();
        private DateTimeOffset _now = start.ToUniversalTime();

        public override DateTimeOffset GetUtcNow()
        {
            lock (_gate)
            {
                return _now;
            }
        }

        public void Advance(TimeSpan elapsed)
        {
            lock (_gate)
            {
                _now = _now.Add(elapsed);
            }
        }
    }
}
