using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Transport;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite.Native.Diagnostics;

/// <summary>
/// Native metric observation over the entity registry, the live listener snapshot
/// and the optional broker diagnostic history. Gauges never activate schedules,
/// expire locks or read payloads; counters only consume bounded metadata events.
/// </summary>
internal sealed class NativeMetricSource
{
    private const int MaxHistoryPages = 40;
    private const int HistoryPageSize = 256;
    private const string Subscription = "/Subscriptions/";
    private const string DeadLetters = "/$deadletterqueue";
    private static readonly MessageTotals Zero = new(0, 0, 0, 0, 0, 0, 0);

    private readonly NativeEntityRegistry _registry;
    private readonly Func<NativeListenerSnapshot>? _listenerSnapshot;
    private readonly DiagnosticHistory? _history;
    private readonly Func<bool>? _isReady;
    private readonly string? _databasePath;
    private readonly int _maxEntities;
    private DiagnosticCursor? _cursor;
    private MessageTotals _totals = Zero;
    private Dictionary<string, Counter> _entities = [with(StringComparer.OrdinalIgnoreCase)];

    internal NativeMetricSource(
        NativeEntityRegistry registry,
        Func<NativeListenerSnapshot>? listenerSnapshot = null,
        DiagnosticHistory? history = null,
        Func<bool>? isReady = null,
        string? databasePath = null,
        int maxEntities = NativeDiagnosticsLimits.MaxEntities)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxEntities);
        _registry = registry;
        _listenerSnapshot = listenerSnapshot;
        _history = history;
        _isReady = isReady;
        _databasePath = databasePath;
        _maxEntities = maxEntities;
        _totals = history is null ? default : Zero;
    }

    internal LocalMetricInput Read()
    {
        long? sqliteBytes = DatabaseBytes(_databasePath);
        long workingSet = Environment.WorkingSet;
        if (_isReady is not null && !_isReady())
        {
            return default;
        }

        IReadOnlyList<NativeEntityBinding> bindings = _registry.Snapshot();
        Dictionary<string, Counter> entities = [with(StringComparer.OrdinalIgnoreCase)];
        var selected = new List<(NativeEntityBinding Binding, Counter Counter)>(
            Math.Min(bindings.Count, _maxEntities));
        void Include(NativeEntityBinding binding)
        {
            if (selected.Count == _maxEntities)
            {
                return;
            }

            string path = binding.EntityName;
            EntityId id = EntityIdFor(binding);
            Counter counter = _entities.TryGetValue(path, out Counter? existing) && existing.Id == id
                ? existing
                : new Counter(id);
            counter.Links = 0;
            entities[path] = counter;
            selected.Add((binding, counter));
        }

        // Keep queues and subscriptions ahead of topics, matching the managed metric source.
        foreach (NativeEntityBinding binding in bindings)
        {
            if (binding.RootQueue.TopicName is null)
            {
                Include(binding);
            }
        }
        foreach (NativeEntityBinding binding in bindings)
        {
            if (binding.RootQueue.TopicName is not null)
            {
                Include(binding);
            }
        }

        bool truncated = selected.Count != bindings.Count;
        _entities = entities;
        bool gap = _history is not null && ReadEvents();

        NativeListenerSnapshot? snapshot = null;
        bool snapshotTruncated = false;
        if (_listenerSnapshot is not null)
        {
            try
            {
                snapshot = _listenerSnapshot();
            }
            catch (ObjectDisposedException)
            {
                snapshot = null;
            }

            snapshotTruncated = snapshot is not null &&
                (snapshot.Connections.Count > NativeDiagnosticsLimits.MaxConnections ||
                 snapshot.Sessions.Count > NativeDiagnosticsLimits.MaxSessions);
        }

        bool knownLinks = snapshot is not null && !snapshotTruncated;
        int dataLinks = 0;
        if (snapshot is not null)
        {
            foreach (NativeLinkInfo link in snapshot.Links)
            {
                if (link.Kind is not (NativeLinkKind.Entity or NativeLinkKind.Session))
                {
                    continue;
                }

                if (dataLinks == NativeDiagnosticsLimits.MaxLinks)
                {
                    snapshotTruncated = true;
                    break;
                }

                dataLinks++;
                if (link.EntityPath is null)
                {
                    knownLinks = false;
                }
            }

            if (snapshotTruncated)
            {
                knownLinks = false;
            }
            else if (knownLinks)
            {
                foreach (NativeLinkInfo link in snapshot.Links)
                {
                    if (link.Kind is not (NativeLinkKind.Entity or NativeLinkKind.Session))
                    {
                        continue;
                    }

                    if (entities.TryGetValue(MainPath(link.EntityPath!), out Counter? counter))
                    {
                        counter.Links++;
                    }
                }
            }
        }

        var inputs = new Dictionary<EntityId, LocalMetricInput>(selected.Count);
        long active = 0, locked = 0, deferred = 0, scheduled = 0;
        long main = 0, dead = 0;
        foreach ((NativeEntityBinding binding, Counter counter) in selected)
        {
            var depth = binding.RootQueue.MetricDepth();
            QueueCounts states = depth.States;
            active += states.Active;
            locked += states.Locked;
            deferred += states.Deferred;
            scheduled += states.Scheduled;
            main += depth.Main;
            dead += depth.Dead;
            inputs.Add(counter.Id, new LocalMetricInput(counter.Totals, new MetricGauges(
                Active: states.Active,
                Locked: states.Locked,
                Deferred: states.Deferred,
                Scheduled: states.Scheduled,
                DeadLetterDepth: depth.Dead,
                Links: knownLinks ? counter.Links : null,
                MainDepth: depth.Main)));
        }

        MetricGauges gauges = truncated
            ? default
            : new MetricGauges(
                Active: active,
                Locked: locked,
                Deferred: deferred,
                Scheduled: scheduled,
                DeadLetterDepth: dead,
                MainDepth: main);
        gauges = gauges with
        {
            Connections = snapshot is null || snapshotTruncated ? null : snapshot.Connections.Count,
            Links = snapshot is null || snapshotTruncated ? null : dataLinks,
            WorkingSetBytes = workingSet,
            SqliteBytes = sqliteBytes
        };
        return new LocalMetricInput(_totals, gauges, inputs, truncated, gap);
    }

    private bool ReadEvents()
    {
        if (_history is null)
        {
            return false;
        }

        bool gap = false;
        Guid? retrieved = null;
        for (int pageIndex = 0; pageIndex < MaxHistoryPages; pageIndex++)
        {
            DiagnosticPage page;
            try
            {
                page = _history.ReadAfter(_cursor, HistoryPageSize);
            }
            catch (ArgumentOutOfRangeException)
            {
                // A replaced or reset history starts a new broker sequence.
                ResetCounters();
                _cursor = null;
                gap = true;
                pageIndex--;
                continue;
            }

            _cursor = page.Next;
            gap |= page.BrokerChanged || page.Gap is not null || !page.Enabled;
            if (page.BrokerChanged)
            {
                ResetCounters();
            }

            foreach (DiagnosticEvent item in page.Events)
            {
                // A deferred receive-and-delete emits both records for the same delivery.
                if (item.Kind == ReceivedAndDeleted && retrieved == item.Message.InstanceId)
                {
                    continue;
                }

                retrieved = item.Kind == DeferredRetrieved ? item.Message.InstanceId : null;
                _totals = Count(_totals, item.Kind);
                if (item.EntityPath is null)
                {
                    gap = true;
                    continue;
                }

                if (_entities.TryGetValue(MainPath(item.EntityPath), out Counter? entity))
                {
                    entity.Totals = Count(entity.Totals, item.Kind);
                    if (item.Kind == Copied && entity.Id.Topic is { } topic &&
                        _entities.TryGetValue(topic, out Counter? parent))
                    {
                        parent.Totals = Count(parent.Totals, Copied);
                    }
                }
            }

            if (page.Events.Count < HistoryPageSize)
            {
                return gap;
            }
        }

        return true;
    }

    private void ResetCounters()
    {
        _totals = Zero;
        foreach (Counter counter in _entities.Values)
        {
            counter.Totals = Zero;
        }
    }

    private static MessageTotals Count(MessageTotals totals, DiagnosticEventKind kind) => kind switch
    {
        Published or Scheduled => totals with { Sent = totals.Sent + 1 },
        Copied => totals with { RoutedCopies = totals.RoutedCopies + 1 },
        Delivered or DeferredRetrieved or ReceivedAndDeleted => totals with { Delivered = totals.Delivered + 1 },
        Completed => totals with { Completed = totals.Completed + 1 },
        Abandoned => totals with { Abandoned = totals.Abandoned + 1 },
        Expired => totals with { Expired = totals.Expired + 1 },
        DeadLettered => totals with { DeadLettered = totals.DeadLettered + 1 },
        _ => totals
    };

    private static EntityId EntityIdFor(NativeEntityBinding binding)
    {
        string path = binding.EntityName;
        if (binding.RootQueue.TopicName is not null)
        {
            return new EntityId(EntityKind.Topic, path, binding.RootQueue.InstanceId);
        }

        int split = binding.AllowSend ? -1 : path.LastIndexOf(Subscription, StringComparison.OrdinalIgnoreCase);
        return split < 0
            ? new EntityId(EntityKind.Queue, path, binding.RootQueue.InstanceId)
            : new EntityId(EntityKind.Subscription, path[(split + Subscription.Length)..],
                binding.RootQueue.InstanceId, path[..split]);
    }

    private static string MainPath(string path) => path.EndsWith(DeadLetters, StringComparison.OrdinalIgnoreCase)
        ? path[..^DeadLetters.Length] : path;

    private static long? DatabaseBytes(string? path)
    {
        if (path is null)
        {
            return null;
        }

        try { return new FileInfo(path).Length; }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { return null; }
    }

    private sealed class Counter(EntityId id)
    {
        internal EntityId Id => id;
        internal MessageTotals Totals = Zero;
        internal int Links;
    }
}
