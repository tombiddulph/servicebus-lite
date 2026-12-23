using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Transport;
using ServiceBusLite.Native.Routing;

namespace ServiceBusLite.Native;

/// <summary>Owns queue generations and the shared durable store for one broker.</summary>
internal sealed class NativeQueues : IDisposable
{
    private readonly QueueMetadataStore _metadata;
    private readonly TimeProvider _clock;
    private readonly Dictionary<string, NativeEntityBinding> _queues = [with(StringComparer.OrdinalIgnoreCase)];
    private bool _disposed;

    internal NativeEntityRegistry Registry { get; }
    internal SqliteQueueStore? Storage { get; }
    internal NativeRouting Routing { get; private set; } = null!;

    internal NativeQueues(QueueMetadataStore metadata, TimeProvider clock)
    {
        _metadata = metadata;
        _clock = clock;
        Registry = new NativeEntityRegistry { History = new Broker.Diagnostics.DiagnosticHistory(timeProvider: clock) };
        Storage = metadata.DatabasePath is { } path ? new SqliteQueueStore(path, metadata.SqliteSynchronous) : null;
        try
        {
            metadata.WithMetadataLock(() =>
            {
                if (metadata.RemoveLiveQueue is not null)
                {
                    throw new InvalidOperationException("This metadata store already has a broker.");
                }
                Routing = new NativeRouting(metadata, Registry, Storage, clock);
                foreach (var queue in metadata.GetAll())
                {
                    Add(queue);
                }
                Routing.DrainPendingForwarding(_queues.Values.Select(q => q.RootQueue));
                Routing.DrainPendingForwarding();
                metadata.Added += Add;
                metadata.Updated += Update;
                metadata.RemoveLiveQueue = Remove;
                metadata.ReadCounts = ReadCounts;
                return true;
            });
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    private RuntimeCounts ReadCounts(string path)
    {
        if (!Registry.TryGet(path, out var binding))
        {
            return default;
        }
        var (main, dead, states) = binding.RootQueue.MetricDepth();
        return new RuntimeCounts(main, dead, states.Scheduled);
    }

    private void Add(QueueMetadata metadata)
    {
        lock (_metadata.QueueSync)
        {
            QueueOptions options;
            try
            {
                options = QueueMetadataOptionsMapper.Parse(metadata.DescriptionXml);
            }
            catch (Exception ex) when (ex is System.Xml.XmlException or FormatException or OverflowException or ArgumentException)
            {
                // Early preview databases allowed unvalidated queue descriptions.
                Console.Error.WriteLine($"Queue '{metadata.Name}' has invalid stored delivery settings; using defaults.");
                options = new QueueOptions();
            }
            var queue = new MessageQueue(metadata.Name, options, Storage, sync: null, timeProvider: _clock)
            {
                History = Registry.History
            };
            Routing.ConfigureQueueForwarding(queue);
            try
            {
                _queues.Add(metadata.Name, Registry.Register(metadata.Name, queue));
            }
            catch
            {
                queue.Dispose();
                throw;
            }
        }
    }

    private void Update(QueueMetadata metadata)
    {
        lock (_metadata.QueueSync)
        {
            var binding = _queues[metadata.Name];
            var previous = binding.RootQueue.Options.Status;
            Routing.UpdateQueueOptions(binding.RootQueue, QueueMetadataOptionsMapper.Parse(metadata.DescriptionXml));
            Registry.NotifyUpdated(binding, previous);
        }
    }

    private bool Remove(string name, Func<bool> commit)
    {
        // The metadata store holds its metadata and topology locks. DeleteEntity
        // excludes concurrent writes until the metadata and BLOB deletes commit.
        if (!_queues.TryGetValue(name, out var binding) || !binding.RootQueue.DeleteEntity(commit))
        {
            return false;
        }
        _queues.Remove(name);
        Registry.Delete(name, binding.Generation);
        return true;
    }

    public void Dispose()
    {
        _metadata.WithMetadataLock(() =>
        {
            if (_disposed)
            {
                return false;
            }
            _disposed = true;
            _metadata.Added -= Add;
            _metadata.Updated -= Update;
            if (_metadata.RemoveLiveQueue == Remove)
            {
                _metadata.RemoveLiveQueue = null;
                _metadata.ReadCounts = null;
            }
            foreach (var binding in _queues.Values)
            {
                Registry.Delete(binding.EntityName, binding.Generation);
                binding.RootQueue.Dispose();
            }
            _queues.Clear();
            Routing?.Dispose();
            Storage?.Dispose();
            return true;
        });
    }
}
