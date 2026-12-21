namespace ServiceBusLite.Administration;

public sealed record QueueMetadata(string Name, string DescriptionXml);

public sealed class QueueMetadataStore
{
    private readonly object _gate = new();
    private readonly Dictionary<string, QueueMetadata> _queues = new(StringComparer.OrdinalIgnoreCase);

    public bool TryAdd(QueueMetadata queue)
    {
        lock (_gate)
        {
            return _queues.TryAdd(queue.Name, queue);
        }
    }

    public QueueMetadata? Get(string name)
    {
        lock (_gate)
        {
            return _queues.GetValueOrDefault(name);
        }
    }

    public IReadOnlyList<QueueMetadata> GetAll()
    {
        lock (_gate)
        {
            return _queues.Values.OrderBy(queue => queue.Name, StringComparer.OrdinalIgnoreCase).ToArray();
        }
    }

    public bool TryUpdate(QueueMetadata queue)
    {
        lock (_gate)
        {
            if (!_queues.ContainsKey(queue.Name))
            {
                return false;
            }

            _queues[queue.Name] = queue;
            return true;
        }
    }

    public bool TryRemove(string name)
    {
        lock (_gate)
        {
            return _queues.Remove(name);
        }
    }
}
