using System.Collections.Concurrent;
using System.IO.Pipes;
using System.Security.Cryptography;
using System.Text;

namespace ServiceBusLite.Management.Local;

/// <summary>
/// Opt-in private named-pipe server. The destination is fixed and the server generates a fresh
/// per-process capability which it publishes only in the current user's local descriptor file.
/// </summary>
public sealed partial class LocalManagementServer : IAsyncDisposable
{
    private readonly LocalManagementServerOptions _options;
    private readonly IManagementReader _reader;
    private readonly IMessageSender? _sender;
    private readonly IRedrive? _redrive;
    private readonly IRoutingPreview? _routingPreview;
    private readonly IManagementReceiver? _receiver;
    private readonly IMessageRemoval? _removal;
    private readonly IEntityManager? _entityManager;
    private readonly IRuleManager? _ruleManager;
    private readonly IActivityReader? _activityReader;
    private readonly IActivityCapture? _activityCapture;
    private readonly IMetricReader? _metricReader;
    private readonly IConfigurationPreview? _configurationPreview;
    private readonly ISnapshotManager? _snapshots;
    private readonly IFaultManager? _faultManager;
    private readonly IBrokerClockManager? _clockManager;
    private readonly TimeProvider _timeProvider;
    private readonly LocalManagementCapabilities _capabilities;
    private readonly string _capability;
    private readonly byte[] _capabilityHash;
    private readonly Guid _serverId = Guid.NewGuid();
    private readonly CancellationTokenSource _stop = new();
    private readonly Lock _connectionsGate = new();
    private readonly HashSet<Connection> _connections = [];
    private readonly ConcurrentDictionary<Connection, Task> _connectionTasks = new();
    private readonly Lock _leasesGate = new();
    private readonly List<OwnerLease> _leases = [];
    private FileStream? _lockFile;
    private Task? _acceptTask;
    private int _disposed;

    private LocalManagementServer(LocalManagementServerOptions options)
    {
        _options = options;
        _reader = options.Reader ?? throw new ArgumentException("A management reader is required.", nameof(options));
        _sender = options.Sender ?? _reader as IMessageSender;
        _redrive = options.Redrive ?? _reader as IRedrive ?? _sender as IRedrive;
        _routingPreview = options.RoutingPreview ?? _reader as IRoutingPreview ?? _sender as IRoutingPreview;
        _receiver = options.Receiver ?? _reader as IManagementReceiver;
        _removal = options.Removal ?? _reader as IMessageRemoval;
        _entityManager = options.EntityManager ?? _reader as IEntityManager;
        _ruleManager = options.RuleManager ?? _reader as IRuleManager;
        _activityReader = options.ActivityReader ?? _reader as IActivityReader;
        _activityCapture = options.ActivityCapture ?? _reader as IActivityCapture;
        _metricReader = options.MetricReader ?? _reader as IMetricReader;
        _configurationPreview = options.ConfigurationPreview ?? _reader as IConfigurationPreview;
        _snapshots = options.SnapshotManager ?? _reader as ISnapshotManager;
        _faultManager = options.FaultManager ?? _reader as IFaultManager;
        _clockManager = options.ClockManager ?? _reader as IBrokerClockManager;
        _timeProvider = options.TimeProvider;
        _capability = LocalEndpointStore.NewCapability();
        _capabilityHash = SHA256.HashData(Encoding.UTF8.GetBytes(_capability));
        _capabilities = BuildCapabilities();
    }

    public LocalManagementCapabilities Capabilities => _capabilities;

    /// <summary>The current process capability. Do not log or persist it outside the local descriptor.</summary>
    public string Capability => _capability;

    public static async Task<LocalManagementServer> StartAsync(
        LocalManagementServerOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (!options.Enabled)
        {
            throw new InvalidOperationException("The local management channel is disabled. Set Enabled explicitly to opt in.");
        }

        if (options.Reader is null)
        {
            throw new ArgumentException("A management reader is required.", nameof(options));
        }

        ValidateBounds(options);
        cancellationToken.ThrowIfCancellationRequested();
        var server = new LocalManagementServer(options);
        try
        {
            server.StartCore(cancellationToken);
            return server;
        }
        catch
        {
            await server.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private LocalManagementCapabilities BuildCapabilities()
    {
        var capabilities = LocalManagementCapabilities.Reader;
        if (_metricReader is not null) { capabilities |= LocalManagementCapabilities.Metrics; }
        if (_activityReader is not null) { capabilities |= LocalManagementCapabilities.Activity; }
        if (_activityCapture is not null) { capabilities |= LocalManagementCapabilities.ActivityCapture; }
        if (_configurationPreview is not null) { capabilities |= LocalManagementCapabilities.ConfigurationPreview; }
        if (_sender is not null) { capabilities |= LocalManagementCapabilities.Sender; }
        if (_redrive is not null) { capabilities |= LocalManagementCapabilities.Redrive; }
        if (_routingPreview is not null) { capabilities |= LocalManagementCapabilities.RoutingPreview; }
        if (_receiver is not null) { capabilities |= LocalManagementCapabilities.Receiver; }
        if (_removal is not null) { capabilities |= LocalManagementCapabilities.Removal; }
        if (_entityManager is not null) { capabilities |= LocalManagementCapabilities.EntityManager; }
        if (_ruleManager is not null) { capabilities |= LocalManagementCapabilities.RuleManager; }
        if (_snapshots is not null) { capabilities |= LocalManagementCapabilities.Snapshots; }
        if (_faultManager is not null) { capabilities |= LocalManagementCapabilities.FaultInjection; }
        if (_clockManager is not null) { capabilities |= LocalManagementCapabilities.ManualClock; }
        return capabilities;
    }

    private void StartCore(CancellationToken cancellationToken)
    {
        LocalEndpointStore.EnsureDirectory();
        try
        {
            _lockFile = new FileStream(LocalEndpointStore.GetLockPath(_options.Instance), FileMode.OpenOrCreate,
                FileAccess.ReadWrite, FileShare.None);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            throw new InvalidOperationException(
                "Another local management channel is already running for this user.", ex);
        }

        var firstPipe = CreatePipe();
        try
        {
            _acceptTask = AcceptLoopAsync(firstPipe, _stop.Token);
            cancellationToken.ThrowIfCancellationRequested();
            LocalEndpointStore.Write(new LocalEndpointDescriptor(
                LocalManagementChannel.ProtocolVersion, _serverId, _capability), _options.Instance);
            AspireRegistration.Write(_options.Instance, _serverId, _options.DiscoveryIdentity);
        }
        catch
        {
            firstPipe.Dispose();
            throw;
        }
    }

    internal int MaxRequestBytes => _options.MaxRequestBytes;
    internal int MaxResponseBytes => _options.MaxResponseBytes;
    internal int MaxConcurrentRequests => _options.MaxConcurrentRequests;
    internal TimeSpan RequestTimeout => _options.RequestTimeout;
    internal TimeSpan HandshakeTimeout => _options.HandshakeTimeout;
    internal Guid ServerId => _serverId;

    internal bool ValidateCapability(string? capability) =>
        LocalEndpointStore.CapabilityEquals(capability, _capabilityHash);

    private OwnerLease AcquireOwner()
    {
        lock (_leasesGate)
        {
            if (_leases.Count >= _options.MaxOwnerLeases)
            {
                throw new LocalChannelException(LocalChannelError.Busy, "Too many local management owners.");
            }

            var lease = new OwnerLease(_receiver, _removal);
            _leases.Add(lease);
            return lease;
        }
    }

    private void ReleaseOwner(OwnerLease lease)
    {
        lock (_leasesGate)
        {
            lease.Dispose();
            _leases.Remove(lease);
        }
    }

    private void RemoveConnection(Connection connection)
    {
        lock (_connectionsGate)
        {
            _connections.Remove(connection);
        }
    }

    private NamedPipeServerStream CreatePipe() =>
        new(LocalManagementChannel.GetPipeName(_options.Instance), PipeDirection.InOut,
            NamedPipeServerStream.MaxAllowedServerInstances, PipeTransmissionMode.Byte,
            PipeOptions.Asynchronous | PipeOptions.CurrentUserOnly);

    private async Task AcceptLoopAsync(NamedPipeServerStream firstPipe, CancellationToken cancellationToken)
    {
        var pipe = firstPipe;
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await pipe.WaitForConnectionAsync(cancellationToken).ConfigureAwait(false);
                NamedPipeServerStream next;
                try
                {
                    next = CreatePipe();
                }
                catch
                {
                    pipe.Dispose();
                    break;
                }

                var connection = new Connection(this, pipe);
                bool accepted;
                lock (_connectionsGate)
                {
                    accepted = _connections.Count < _options.MaxConnections;
                    if (accepted)
                    {
                        _connections.Add(connection);
                    }
                }

                var task = RunTrackedAsync(connection, accepted);
                _connectionTasks[connection] = task;
                pipe = next;
            }
        }
        catch (OperationCanceledException) { }
        catch (ObjectDisposedException) { }
        catch (IOException) { }
        catch (LocalChannelException) { }
        finally
        {
            pipe.Dispose();
        }
    }

    private async Task RunTrackedAsync(Connection connection, bool accepted)
    {
        try
        {
            await connection.RunAsync(accepted, _stop.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // A connection failure is isolated to that connection.
        }
        finally
        {
            if (accepted)
            {
                RemoveConnection(connection);
            }

            _connectionTasks.TryRemove(connection, out _);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _stop.Cancel();
        if (_acceptTask is not null)
        {
            try { await _acceptTask.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false); }
            catch (Exception ex) when (ex is not OutOfMemoryException) { }
        }

        foreach (var connection in _connectionTasks.Keys)
        {
            connection.Abort();
        }

        var tasks = _connectionTasks.Values.ToArray();
        if (tasks.Length > 0)
        {
            try { await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false); }
            catch (Exception ex) when (ex is not OutOfMemoryException) { }
        }

        List<OwnerLease> leases;
        lock (_leasesGate)
        {
            leases = [.. _leases];
            _leases.Clear();
        }

        foreach (var lease in leases)
        {
            lease.Dispose();
        }

        AspireRegistration.DeleteIfOwned(_options.Instance, _serverId);
        LocalEndpointStore.DeleteIfOwned(_serverId, _options.Instance);
        _lockFile?.Dispose();
        _lockFile = null;
        _stop.Dispose();
    }

    private static void ValidateBounds(LocalManagementServerOptions options)
    {
        LocalManagementChannel.ValidateInstance(options.Instance);
        if (options.MaxConnections is < 1 or > 1024)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxConnections must be between 1 and 1024.");
        }

        if (options.MaxOwnerLeases is < 1 or > 1024)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxOwnerLeases must be between 1 and 1024.");
        }

        if (options.MaxConcurrentRequests is < 1 or > 1024)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxConcurrentRequests must be between 1 and 1024.");
        }

        if (options.MaxRequestBytes is < 1024 or > LocalManagementChannel.MaximumFrameBytes)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxRequestBytes is outside the supported bound.");
        }

        if (options.MaxResponseBytes is < 1024 or > LocalManagementChannel.MaximumFrameBytes)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxResponseBytes is outside the supported bound.");
        }

        if (options.IdleTimeout <= TimeSpan.Zero || options.IdleTimeout > TimeSpan.FromDays(1))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "IdleTimeout is outside the supported bound.");
        }

        if (options.RequestTimeout <= TimeSpan.Zero || options.RequestTimeout > TimeSpan.FromMinutes(10))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "RequestTimeout is outside the supported bound.");
        }

        if (options.HandshakeTimeout <= TimeSpan.Zero || options.HandshakeTimeout > TimeSpan.FromMinutes(1))
        {
            throw new ArgumentOutOfRangeException(nameof(options), "HandshakeTimeout is outside the supported bound.");
        }
    }
}
