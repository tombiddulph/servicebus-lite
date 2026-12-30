namespace ServiceBusLite.Broker;

/// <summary>
/// A single logical, thread-safe in-memory queue. Payloads are opaque bytes (encoded AMQP);
/// this type owns sequence numbers, locks, delivery counts, TTL and the dead-letter queue.
/// Due work (scheduled activation, lock and TTL expiry) is processed deterministically on
/// access — there are no background timers.
/// </summary>
internal sealed class QueueLockScope : IDisposable
{
    private readonly Lock? _single;
    private readonly Guid _singleId;
    private readonly List<Lock>? _locks;
    private readonly HashSet<Guid>? _ids;
    private bool _disposed;

    private QueueLockScope(Lock single, Guid singleId)
    {
        _single = single;
        _singleId = singleId;
    }

    private QueueLockScope(List<Lock> locks, HashSet<Guid> ids)
    {
        _locks = locks;
        _ids = ids;
    }

    internal static QueueLockScope EnterSingle(Lock sync, Guid id)
    {
        var scope = new QueueLockScope(sync, id);
        sync.Enter();
        return scope;
    }

    internal static QueueLockScope Enter(IReadOnlyList<Lock> locks, IReadOnlySet<Guid> ids)
    {
        var scope = new QueueLockScope([.. locks], [.. ids]);
        try
        {
            foreach (var item in locks)
            {
                item.Enter();
            }
            return scope;
        }
        catch
        {
            scope.Dispose();
            throw;
        }
    }

    internal bool Contains(MessageQueue queue) =>
        _single is not null ? _singleId == queue.LockId : _ids!.Contains(queue.LockId);

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_single is not null)
        {
            _single.Exit();
            return;
        }

        for (var index = _locks!.Count - 1; index >= 0; index--)
        {
            _locks[index].Exit();
        }
    }
}

public sealed partial class MessageQueue
{
    // Deterministic total order for multi-entity operations: (LockKey, LockId), parent and DLQ
    // share one lock. Callers must not acquire topology, topic or transaction locks afterwards.
    internal static QueueLockScope AcquireLock(MessageQueue queue) =>
        QueueLockScope.EnterSingle(queue._sync, queue._lockId);

    internal static QueueLockScope AcquireLocks(IEnumerable<MessageQueue> queues)
    {
        if (queues is IReadOnlyCollection<MessageQueue> { Count: 1 } single)
        {
            MessageQueue? only = null;
            foreach (var queue in single)
            {
                only = queue;
                break;
            }

            if (only is not null)
            {
                return AcquireLock(only);
            }
        }

        var ordered = queues
            .GroupBy(queue => (queue._lockKey, queue._lockId))
            .Select(group => group.First())
            .OrderBy(queue => queue._lockKey, StringComparer.OrdinalIgnoreCase)
            .ThenBy(queue => queue._lockId)
            .ToArray();
        return QueueLockScope.Enter([.. ordered.Select(queue => queue._sync)], ordered.Select(queue => queue._lockId).ToHashSet());
    }

}
