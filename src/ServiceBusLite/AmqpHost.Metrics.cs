using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;
using static ServiceBusLite.Broker.Diagnostics.DiagnosticEventKind;

namespace ServiceBusLite;

internal interface IHostMetricsSource
{
    AmqpHost Host { get; }
}

public sealed partial class AmqpHost
{
    private LocalMetricSampler? _metrics;

    private sealed partial class ManagementReader : IMetricReader
    {
        AmqpHost IHostMetricsSource.Host => host;

        public LocalMetricSnapshot GetMetrics(int windowMinutes = 1)
        {
            if (!host.IsReady)
            {
                throw new ManagementException(ManagementError.Unavailable, "Broker is not ready.");
            }
            // The process-wide Meter includes unrelated hosts. This sampler owns no listener or timer.
            var sampler = LazyInitializer.EnsureInitialized(ref host._metrics,
                () => new LocalMetricSampler(new MetricSource(host).Read, listenForOperations: false));
            return sampler.Snapshot(windowMinutes);
        }
    }

    internal sealed class MetricSource(AmqpHost host)
    {
        private const int MaxEntities = 64;
        private const string Subscription = "/Subscriptions/";
        private const string DeadLetters = "/$deadletterqueue";
        private static readonly MessageTotals Zero = new(0, 0, 0, 0, 0, 0, 0);
        private DiagnosticCursor? _cursor;
        private MessageTotals _totals = Zero;
        private Dictionary<string, Counter> _entities = [with(StringComparer.OrdinalIgnoreCase)];

        private sealed class Counter(EntityId id)
        {
            public EntityId Id => id;
            public MessageTotals Totals = Zero;
            public int Links;
        }

        internal LocalMetricInput Read()
        {
            var bytes = DatabaseBytes(host._store?.DatabasePath);
            var workingSet = Environment.WorkingSet;
            lock (host._queueSync)
            {
                if (!host.IsReady)
                {
                    return default;
                }

                var entities = new Dictionary<string, Counter>(StringComparer.OrdinalIgnoreCase);
                void Include(string path, EntityId id)
                {
                    var counter = _entities.TryGetValue(path, out var existing) && existing.Id == id
                        ? existing : new Counter(id);
                    counter.Links = 0;
                    entities[path] = counter;
                }
                foreach (var endpoint in host._queues.Values.Take(MaxEntities))
                {
                    var queue = endpoint.Queue;
                    var path = queue.Name;
                    var split = endpoint.AllowSend ? -1 : path.LastIndexOf(Subscription, StringComparison.OrdinalIgnoreCase);
                    Include(path, split < 0 ? new(EntityKind.Queue, path, queue.InstanceId)
                        : new(EntityKind.Subscription, path[(split + Subscription.Length)..], queue.InstanceId, path[..split]));
                }
                foreach (var topic in host._topics.Values.Take(MaxEntities - entities.Count))
                {
                    Include(topic.Configuration.Name, new(EntityKind.Topic, topic.Configuration.Name, topic.Scheduled.InstanceId));
                }

                _entities = entities;
                bool truncated = entities.Count != host._queues.Count + host._topics.Count;
                bool gap = ReadEvents();
                var amqp = host.GetAmqpSnapshot();
                bool knownLinks = !amqp.IsTruncated && amqp.Links.All(link => link.EntityPath is not null);
                if (knownLinks)
                {
                    foreach (var link in amqp.Links)
                    {
                        if (entities.TryGetValue(MainPath(link.EntityPath!), out var counter))
                        {
                            counter.Links++;
                        }
                    }
                }

                var inputs = new Dictionary<EntityId, LocalMetricInput>();
                long active = 0, locked = 0, deferred = 0, scheduled = 0;
                long main = 0, dead = 0;
                foreach (var (path, counter) in entities)
                {
                    var queue = counter.Id.Kind == EntityKind.Topic ? host._topics[path].Scheduled : host._queues[path].Queue;
                    var depth = queue.MetricDepth();
                    var states = depth.States;
                    active += states.Active;
                    locked += states.Locked;
                    deferred += states.Deferred;
                    scheduled += states.Scheduled;
                    main += depth.Main;
                    dead += depth.Dead;
                    inputs.Add(counter.Id, new(counter.Totals, new(states.Active, states.Locked, states.Deferred,
                        states.Scheduled, depth.Dead, Links: knownLinks ? counter.Links : null, MainDepth: depth.Main)));
                }
                MetricGauges gauges = truncated ? default : new(active, locked, deferred, scheduled, dead, MainDepth: main);
                return new(_totals, gauges with
                {
                    Connections = amqp.IsTruncated ? null : amqp.Connections.Count,
                    Links = amqp.IsTruncated ? null : amqp.Links.Count,
                    WorkingSetBytes = workingSet,
                    SqliteBytes = bytes
                }, inputs, truncated, gap);
            }
        }

        private bool ReadEvents()
        {
            bool gap = false;
            Guid? retrieved = null;
            // At most the 10,000-entry ring, even if another writer keeps producing events.
            for (int i = 0; i < 40; i++)
            {
                var page = host.History.ReadAfter(_cursor, 256);
                _cursor = page.Next;
                gap |= page.BrokerChanged || page.Gap is not null || !page.Enabled;
                foreach (var item in page.Events)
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
                    if (_entities.TryGetValue(MainPath(item.EntityPath), out var entity))
                    {
                        entity.Totals = Count(entity.Totals, item.Kind);
                        if (item.Kind == Copied && entity.Id.Topic is { } topic && _entities.TryGetValue(topic, out var parent))
                        {
                            parent.Totals = Count(parent.Totals, Copied);
                        }
                    }
                }
                if (page.Events.Count < 256)
                {
                    return gap;
                }
            }
            return true;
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
    }
}
