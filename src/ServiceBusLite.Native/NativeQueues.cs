using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native;

/// <summary>Owns queue generations and the shared durable store for one broker.</summary>
internal sealed class NativeQueues : IDisposable
{
    private readonly QueueMetadataStore _metadata;
    private readonly TimeProvider _clock;
    private readonly Dictionary<string, NativeEntityBinding> _queues = [with(StringComparer.OrdinalIgnoreCase)];
    private bool _disposed;

    internal NativeEntityRegistry Registry { get; } = new();
    internal SqliteQueueStore? Storage { get; }

    internal NativeQueues(QueueMetadataStore metadata, TimeProvider clock)
    {
        _metadata = metadata;
        _clock = clock;
        Storage = metadata.DatabasePath is { } path ? new SqliteQueueStore(path, metadata.SqliteSynchronous) : null;
        try
        {
            metadata.WithMetadataLock(() =>
            {
                if (metadata.RemoveLiveQueue is not null)
                {
                    throw new InvalidOperationException("This metadata store already has a broker.");
                }
                foreach (var queue in metadata.GetAll())
                {
                    Add(queue);
                }
                metadata.Added += Add;
                metadata.Updated += Update;
                metadata.RemoveLiveQueue = Remove;
                return true;
            });
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    private void Add(QueueMetadata metadata)
    {
        lock (_metadata.QueueSync)
        {
            var options = QueueMetadataOptionsMapper.Parse(metadata.DescriptionXml);
            var queue = new MessageQueue(metadata.Name, options, Storage, sync: null, timeProvider: _clock);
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
            Registry.Update(metadata.Name, QueueMetadataOptionsMapper.Parse(metadata.DescriptionXml),
                _queues[metadata.Name].Generation);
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
            }
            foreach (var binding in _queues.Values)
            {
                Registry.Delete(binding.EntityName, binding.Generation);
                binding.RootQueue.Dispose();
            }
            _queues.Clear();
            Storage?.Dispose();
            return true;
        });
    }
}
