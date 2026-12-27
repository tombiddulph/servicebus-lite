using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Diagnostics;

/// <summary>
/// Bounded native diagnostics facade over the shared diagnostic history, entity
/// registry, listener snapshot and local metric sampler. Activity reads are
/// metadata-only unless body capture is explicitly granted.
/// </summary>
internal sealed partial class NativeDiagnostics
    : IActivityReader,
        IActivityCapture,
        IMetricReader,
        IDisposable
{
    private readonly Lock _gate = new();
    private readonly NativeEntityRegistry _registry;
    private readonly Func<NativeListenerSnapshot>? _snapshot;
    private readonly Func<bool>? _isReady;
    private readonly TimeProvider _timeProvider;
    private readonly bool _listenForOperations;
    private readonly NativeMetricSource _source;
    private readonly NativeConnectionTracker _tracker = new();
    private readonly NativeMissingEntityTracker _missingEntities;
    private LocalMetricSampler? _sampler;
    private NativePrometheusMetrics? _prometheus;
    private long _lastPosition;
    private int _disposed;

    internal NativeDiagnostics(
        NativeEntityRegistry registry,
        Func<NativeListenerSnapshot>? snapshot = null,
        DiagnosticHistory? history = null,
        Func<bool>? isReady = null,
        string? databasePath = null,
        TimeProvider? timeProvider = null,
        bool listenForOperations = false
    )
    {
        ArgumentNullException.ThrowIfNull(registry);
        _registry = registry;
        _snapshot = snapshot;
        _isReady = isReady;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _listenForOperations = listenForOperations;
        History = history ?? new DiagnosticHistory(timeProvider: _timeProvider);
        _missingEntities = new NativeMissingEntityTracker(_timeProvider);
        _registry.Changed += OnEntityChanged;
        _source = new NativeMetricSource(
            registry,
            snapshot,
            History,
            isReady,
            databasePath,
            NativeDiagnosticsLimits.MaxEntities
        );
    }

    internal DiagnosticHistory History { get; }
    internal NativeMetricSource MetricSource => _source;

    /// <summary>Created on first access so Prometheus listeners stay opt-in.</summary>
    internal NativePrometheusMetrics Prometheus
    {
        get
        {
            lock (_gate)
            {
                EnsureNotDisposed();
                return _prometheus ??= new NativePrometheusMetrics(_source.Read);
            }
        }
    }

    internal void OnConnectionEvent(NativeConnectionEvent connectionEvent)
    {
        ArgumentNullException.ThrowIfNull(connectionEvent);
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        _tracker.Observe(connectionEvent);
    }

    internal void RecordMissingEntity(
        MissingEntityOperation operation,
        MissingEntityType entityType,
        string? target
    )
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        _missingEntities.Record(operation, entityType, target);
    }

    public MissingEntitiesSnapshot GetMissingEntities()
    {
        EnsureNotDisposed();
        return _missingEntities.GetSnapshot();
    }

    public LocalMetricSnapshot GetMetrics(int windowMinutes = 1)
    {
        EnsureNotDisposed();
        if (_isReady is not null && !_isReady())
        {
            throw new ManagementException(ManagementError.Unavailable, "Broker is not ready.");
        }

        LocalMetricSampler sampler;
        lock (_gate)
        {
            EnsureNotDisposed();
            sampler = _sampler ??= new LocalMetricSampler(
                _source.Read,
                _timeProvider,
                _listenForOperations
            );
        }

        return sampler.Snapshot(windowMinutes);
    }

    public ActivityStatus GetActivityStatus()
    {
        EnsureNotDisposed();
        var history = History;
        var cursor = new DiagnosticCursor(
            history.BrokerInstanceId,
            Interlocked.Read(ref _lastPosition)
        );
        // Bound catch-up even if producers continuously fill the 10,000-event ring.
        for (int i = 0; i < 40; i++)
        {
            var page = history.ReadAfter(cursor, 256);
            cursor = page.Next;
            if (page.Events.Count < 256)
            {
                break;
            }
        }
        Interlocked.Exchange(ref _lastPosition, cursor.Position);
        var head = history.ReadAfter(limit: 1);
        var missing = head.Gap?.Last ?? 0;
        var budget = history.BodyByteBudget;
        return new(
            history.BrokerInstanceId,
            Math.Max(cursor.Position, missing),
            missing,
            head.Enabled,
            budget > 0,
            budget > 0 ? budget : DiagnosticHistory.MaxBodyByteBudget
        );
    }

    public ActivityPage ReadActivity(ActivityQuery query)
    {
        EnsureNotDisposed();
        if (
            query is null
            || query.Through < 0
            || query.Entity is { Length: > 512 }
            || query.Result is { Length: > 32 }
            || query.Id is { Length: > 128 }
        )
        {
            throw Invalid();
        }

        var history = History;
        if (query.BrokerInstanceId != history.BrokerInstanceId)
        {
            throw new ManagementException(
                ManagementError.StaleTarget,
                "Broker restarted. Refresh activity."
            );
        }

        var rows = new List<ActivityEvent>();
        var end = query.Through;
        while (end > 0)
        {
            var start = Math.Max(0, end - 256);
            DiagnosticPage page;
            try
            {
                page = history.ReadAfter(new(history.BrokerInstanceId, start), (int)(end - start));
            }
            catch (ArgumentOutOfRangeException)
            {
                throw Invalid();
            }
            if (page.Next.Position < end)
            {
                throw Invalid();
            }

            for (int i = page.Events.Count - 1; i >= 0; i--)
            {
                var item = page.Events[i];
                var message = item.Message;
                // A gap advances ReadAfter past expired positions, possibly beyond a paused view.
                if (item.Cursor.Position > end)
                {
                    continue;
                }

                if (
                    query.Publication is { } root
                    && message.RootInstanceId != root
                    && (message.ParentInstanceId ?? message.InstanceId) != root
                )
                {
                    continue;
                }

                var result = item.Kind.ToString();
                if (
                    !Matches(item.EntityPath, query.Entity)
                    || !Matches(result, query.Result)
                    || !(
                        Matches(message.MessageId, query.Id)
                        || Matches(message.CorrelationId, query.Id)
                    )
                )
                {
                    continue;
                }

                if (rows.Count == 100)
                {
                    return new(rows, item.Cursor.Position);
                }

                rows.Add(
                    new(
                        item.Cursor.Position,
                        item.TimestampUtc,
                        result,
                        item.EntityPath,
                        item.SequenceNumber,
                        item.DeliveryAttempt,
                        item.RuleName,
                        message.InstanceId,
                        message.ParentInstanceId,
                        message.MessageId,
                        message.CorrelationId,
                        item.CapturedBodyBytes,
                        item.FaultType,
                        item.FaultRuleId
                    )
                );
            }
            if (page.Gap is not null)
            {
                break;
            }

            end = start;
        }
        return new(rows, null);

        static bool Matches(string? value, string filter) =>
            filter.Length == 0
            || value?.Contains(filter, StringComparison.OrdinalIgnoreCase) == true;
    }

    public ConnectionActivity GetConnections()
    {
        EnsureNotDisposed();
        NativeConnectionTracker.NativeTrackedSnapshot tracked = _tracker.Snapshot();
        if (_snapshot is null)
        {
            return FromTracked(tracked);
        }

        NativeListenerSnapshot live;
        try
        {
            live = _snapshot();
        }
        catch (ObjectDisposedException)
        {
            return FromTracked(tracked);
        }

        var trackedConnections = tracked.Connections.ToDictionary(item => item.Id);
        var dataLinks = live
            .Links.Where(item =>
                item.IsOpen && item.Kind is NativeLinkKind.Entity or NativeLinkKind.Session
            )
            .ToArray();
        bool truncated =
            tracked.IsTruncated
            || live.Connections.Count > NativeDiagnosticsLimits.MaxConnections
            || live.Sessions.Count > NativeDiagnosticsLimits.MaxSessions
            || dataLinks.Length > NativeDiagnosticsLimits.MaxLinks;
        return new ConnectionActivity(
            [
                .. live
                    .Connections.OrderBy(item => item.Id)
                    .Take(NativeDiagnosticsLimits.MaxConnections)
                    .Select(item => new ActivityConnection(
                        item.Id,
                        item.ContainerIdHash,
                        item.StartedUtc,
                        trackedConnections.TryGetValue(item.Id, out var trackedConnection)
                            ? trackedConnection.LastActivityUtc
                            : item.StartedUtc,
                        item.DisplayLabel
                    )),
            ],
            Math.Min(live.Sessions.Count, NativeDiagnosticsLimits.MaxSessions),
            [
                .. dataLinks
                    .OrderBy(item => item.Id)
                    .Take(NativeDiagnosticsLimits.MaxLinks)
                    .Select(item => new ActivityLink(
                        item.Id,
                        item.ConnectionId,
                        item.SessionId,
                        item.ClientRole.ToString(),
                        NativeConnectionTracker.SafePath(item.EntityPath),
                        item.LastDeliveryUtc is { } last && last > item.StartedUtc
                            ? last
                            : item.StartedUtc,
                        item.DeliveryCount,
                        IsSession: item.Kind == NativeLinkKind.Session,
                        Credit: item.ClientRole == NativeClientRole.Receiver
                            ? item.LinkCredit
                            : null
                    )),
            ],
            truncated
        );
    }

    public byte[]? ReadCapturedBody(Guid brokerInstanceId, long position)
    {
        EnsureNotDisposed();
        var history = History;
        return brokerInstanceId == history.BrokerInstanceId
            ? history.ReadBody(new(brokerInstanceId, position))
            : null;
    }

    public void SetCapture(bool enabled)
    {
        EnsureNotDisposed();
        History.Enabled = enabled;
    }

    public void SetBodyCapture(bool enabled)
    {
        EnsureNotDisposed();
        History.CaptureBodies = enabled;
    }

    public void ClearHistory()
    {
        EnsureNotDisposed();
        History.Clear();
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            _registry.Changed -= OnEntityChanged;
            _sampler?.Dispose();
            _sampler = null;
            _prometheus?.Dispose();
            _prometheus = null;
        }
    }

    private static ConnectionActivity FromTracked(
        NativeConnectionTracker.NativeTrackedSnapshot tracked
    )
    {
        bool truncated =
            tracked.IsTruncated
            || tracked.Connections.Count > NativeDiagnosticsLimits.MaxConnections
            || tracked.Sessions.Count > NativeDiagnosticsLimits.MaxSessions
            || tracked.Links.Count > NativeDiagnosticsLimits.MaxLinks;
        return new ConnectionActivity(
            [
                .. tracked
                    .Connections.Take(NativeDiagnosticsLimits.MaxConnections)
                    .Select(item => new ActivityConnection(
                        item.Id,
                        item.ContainerIdHash,
                        item.StartedUtc,
                        item.LastActivityUtc
                    )),
            ],
            Math.Min(tracked.Sessions.Count, NativeDiagnosticsLimits.MaxSessions),
            [
                .. tracked
                    .Links.Take(NativeDiagnosticsLimits.MaxLinks)
                    .Select(item => new ActivityLink(
                        item.Id,
                        item.ConnectionId,
                        item.SessionId,
                        item.Role,
                        item.EntityPath,
                        item.LastActivityUtc,
                        item.DeliveryCount
                    )),
            ],
            truncated
        );
    }

    private static ManagementException Invalid() =>
        new(ManagementError.InvalidRequest, "Invalid activity query.");

    private void OnEntityChanged(NativeEntityChange change)
    {
        if (
            Volatile.Read(ref _disposed) != 0
            || change.Kind != NativeEntityChangeKind.Added
            || change.Current is not { } binding
        )
        {
            return;
        }

        MissingEntityType entityType =
            binding.EntityName.Contains("/Subscriptions/", StringComparison.OrdinalIgnoreCase)
                ? MissingEntityType.Subscription
            : binding.RootQueue.TopicName is not null ? MissingEntityType.Topic
            : MissingEntityType.Queue;
        _missingEntities.MarkResolved(binding.EntityName, entityType);
    }

    private void EnsureNotDisposed() =>
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
}
