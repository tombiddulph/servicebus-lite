using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Administration;

namespace ServiceBusLite.Testing;

public sealed class ServiceBusLiteOptions
{
    public string? DatabasePath { get; set; }
    public string? ConfigurationPath { get; set; }
    public DateTimeOffset? InitialTime { get; set; }
}

/// <summary>Owns an isolated broker and two loopback listeners for one test fixture.</summary>
public sealed class ServiceBusLiteHost : IAsyncDisposable
{
    private readonly AmqpHost _broker;
    private readonly NativeAdministrationServer _server;
    private readonly TimeProvider _clock;
    private int _disposed;

    private ServiceBusLiteHost(AmqpHost broker, int port, NativeAdministrationServer server, TimeProvider clock)
    {
        _broker = broker;
        _server = server;
        _clock = clock;
        ConnectionString = Connection(port);
        AdministrationConnectionString = Connection(server.Port);
        Administration = new ServiceBusAdministrationClient(AdministrationConnectionString);
    }

    public string ConnectionString { get; }
    public string AdministrationConnectionString { get; }
    public ServiceBusAdministrationClient Administration { get; }
    public DateTimeOffset UtcNow => _clock.GetUtcNow();

    public static async Task<ServiceBusLiteHost> StartAsync(
        Action<ServiceBusLiteOptions>? configure = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var options = new ServiceBusLiteOptions();
        configure?.Invoke(options);
        TimeProvider clock = options.InitialTime is { } start ? new ManualClock(start) : TimeProvider.System;
        var store = new QueueMetadataStore(options.DatabasePath)
        {
            Clock = clock
        };
        try
        {
            if (options.ConfigurationPath is { } path)
            {
                var config = ConfigJsonParser.Parse(await File.ReadAllTextAsync(path, cancellationToken));
                store.SeedQueues(config, message => throw new InvalidOperationException(message));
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

                try
                {
                    var server = await NativeAdministrationServer.StartAsync(store, cancellationToken,
                        isReady: () => broker.IsReady, prometheusEnabled: false);
                    return new ServiceBusLiteHost(broker, port, server, clock);
                }
                catch
                {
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

    /// <summary>Saves the current topology and messaging state under a validated snapshot name.</summary>
    public async Task SnapshotAsync(string name, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        await _broker.SaveSnapshotAsync(name, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Replaces live broker state with a saved snapshot, releasing transient locks and handles.</summary>
    public async Task RestoreAsync(string name, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        await _broker.RestoreSnapshotAsync(name, cancellationToken).ConfigureAwait(false);
    }

    public async Task DeleteSnapshotAsync(string name, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        await _broker.DeleteSnapshotAsync(name, cancellationToken).ConfigureAwait(false);
    }

    public Task<IReadOnlyList<SnapshotInfo>> ListSnapshotsAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        return _broker.ListSnapshotsAsync(cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        using var store = _server.Store;
        using var broker = _broker;
        await _server.DisposeAsync();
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
