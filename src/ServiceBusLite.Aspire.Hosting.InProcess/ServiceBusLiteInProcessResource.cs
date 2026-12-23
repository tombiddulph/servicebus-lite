using ServiceBusLite.Aspire.Hosting.InProcess;

namespace Aspire.Hosting.ApplicationModel;

/// <summary>
/// An in-process ServiceBus Lite broker running directly inside the Aspire AppHost on loopback endpoints,
/// supporting deterministic virtual time and sub-10ms state resets for integration testing.
/// </summary>
public sealed class ServiceBusLiteInProcessResource : Resource, IResourceWithConnectionString, IResourceWithEndpoints, IResourceWithWaitSupport
{
    private readonly ManualTimeProvider? _manualClock;
    private readonly TimeProvider _clock;
    private InProcessBrokerRuntime? _runtime;

    internal ServiceBusLiteInProcessResource(string name, DateTimeOffset? initialTime, string? databasePath)
        : base(name)
    {
        AmqpEndpoint = new(this, "amqp");
        HttpEndpoint = new(this, "http");
        DatabasePath = databasePath;
        if (initialTime is { } start)
        {
            _manualClock = new ManualTimeProvider(start);
            _clock = _manualClock;
        }
        else
        {
            _clock = TimeProvider.System;
        }
    }

    /// <summary>AMQP listener for sending and receiving messages.</summary>
    public EndpointReference AmqpEndpoint { get; }

    /// <summary>HTTP listener for administration and readiness.</summary>
    public EndpointReference HttpEndpoint { get; }

    /// <summary>Optional SQLite metadata/message store path, or null for pure in-memory storage.</summary>
    public string? DatabasePath { get; }

    /// <summary>Whether the broker was configured with a manual virtual clock.</summary>
    public bool HasManualClock => _manualClock is not null;

    /// <summary>Current broker UTC time (virtual time if configured with <c>initialTime</c>).</summary>
    public DateTimeOffset UtcNow => _clock.GetUtcNow();

    /// <summary>Whether the in-process AMQP listener is started and ready.</summary>
    public bool IsReady => _runtime?.IsReady == true;

    /// <summary>The companion Explorer UI endpoint when <c>WithManagementUi()</c> is enabled.</summary>
    public Uri? ExplorerEndpoint => _runtime?.ExplorerEndpoint;

    /// <summary>The default connection string supplied by WithReference for ServiceBusClient.</summary>
    public ReferenceExpression ConnectionStringExpression => ConnectionString(AmqpEndpoint);

    /// <summary>The HTTP administration connection string for ServiceBusAdministrationClient.</summary>
    public ReferenceExpression AdministrationConnectionStringExpression => ConnectionString(HttpEndpoint);

    internal TimeProvider Clock => _clock;

    internal InProcessBrokerRuntime? Runtime => _runtime;

    internal event Action? StateChanged;

    internal void AttachRuntime(InProcessBrokerRuntime runtime)
    {
        _runtime = runtime;
    }

    internal void DetachRuntime(InProcessBrokerRuntime runtime)
    {
        Interlocked.CompareExchange(ref _runtime, null, runtime);
    }

    /// <summary>Connection properties for consumers that use resource-prefixed environment variables.</summary>
    public IEnumerable<KeyValuePair<string, ReferenceExpression>> GetConnectionProperties() =>
    [
        new("CONNECTION_STRING", ConnectionStringExpression),
        new("ADMIN_CONNECTION_STRING", AdministrationConnectionStringExpression)
    ];

    /// <summary>Advances the virtual clock and triggers scheduled delivery, lock expiry, and TTL processing.</summary>
    /// <param name="elapsed">Non-negative duration to advance.</param>
    /// <exception cref="InvalidOperationException">Thrown when <c>initialTime</c> was not specified.</exception>
    public void AdvanceTime(TimeSpan elapsed)
    {
        if (_manualClock is null)
        {
            throw new InvalidOperationException("Set initialTime when calling AddInProcessServiceBusLite to enable manual time.");
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(elapsed, TimeSpan.Zero);
        var runtime = _runtime ?? throw new InvalidOperationException($"Broker '{Name}' is not running.");
        _manualClock.Advance(elapsed);
        runtime.AdvanceTime();
        StateChanged?.Invoke();
    }

    /// <summary>
    /// Clears all messages, locks, schedules, dead-letters, sessions, and duplicate detection history
    /// across all queues and topic subscriptions while keeping configured topology intact.
    /// </summary>
    public async Task ResetStateAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var runtime = _runtime ?? throw new InvalidOperationException($"Broker '{Name}' is not running.");
        await runtime.ResetStateAsync(cancellationToken).ConfigureAwait(false);
        StateChanged?.Invoke();
    }

    internal void NotifyStateChanged() => StateChanged?.Invoke();

    private static ReferenceExpression ConnectionString(EndpointReference endpoint) =>
        ReferenceExpression.Create($"Endpoint=sb://{endpoint.Property(EndpointProperty.HostAndPort)};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
}

internal sealed class ManualTimeProvider(DateTimeOffset start) : TimeProvider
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
