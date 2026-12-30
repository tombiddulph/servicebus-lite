namespace ServiceBusLite.Broker;

/// <summary>
/// A single logical, thread-safe in-memory queue. Payloads are opaque bytes (encoded AMQP);
/// this type owns sequence numbers, locks, delivery counts, TTL and the dead-letter queue.
/// Due work (scheduled activation, lock and TTL expiry) is processed deterministically on
/// access — there are no background timers.
/// </summary>
internal sealed class QueueLockScope : IDisposable
{
    private readonly Lock? _first;
    private readonly Guid _firstId;
    private readonly Lock? _second;
    private readonly Guid _secondId;
    private readonly Lock[]? _locks;
    private readonly Guid[]? _ids;
    private HashSet<Guid>? _idSet;
    private bool _disposed;

    private QueueLockScope(Lock single, Guid singleId)
    {
        _first = single;
        _firstId = singleId;
    }

    private QueueLockScope(Lock first, Guid firstId, Lock second, Guid secondId)
    {
        _first = first;
        _firstId = firstId;
        _second = second;
        _secondId = secondId;
    }

    private QueueLockScope(Lock[] locks, Guid[] ids)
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

    internal static QueueLockScope EnterPair(Lock first, Guid firstId, Lock second, Guid secondId)
    {
        first.Enter();
        try
        {
            second.Enter();
            return new QueueLockScope(first, firstId, second, secondId);
        }
        catch
        {
            first.Exit();
            throw;
        }
    }

    internal static QueueLockScope Enter(Lock[] locks, Guid[] ids)
    {
        int entered = 0;
        try
        {
            for (int i = 0; i < locks.Length; i++)
            {
                locks[i].Enter();
                entered++;
            }

            return new QueueLockScope(locks, ids);
        }
        catch
        {
            for (int i = entered - 1; i >= 0; i--)
            {
                locks[i].Exit();
            }

            throw;
        }
    }

    internal bool Contains(MessageQueue queue)
    {
        Guid id = queue.LockId;
        if (_locks is null)
        {
            return _firstId == id || (_second is not null && _secondId == id);
        }

        if (_idSet is null)
        {
            var set = new HashSet<Guid>(_ids!.Length);
            for (int i = 0; i < _ids.Length; i++)
            {
                set.Add(_ids[i]);
            }

            _idSet = set;
        }

        return _idSet.Contains(id);
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_locks is null)
        {
            _second?.Exit();
            _first?.Exit();
            return;
        }

        for (int index = _locks.Length - 1; index >= 0; index--)
        {
            _locks[index].Exit();
        }
    }
}

public sealed partial class MessageQueue
{
    private static readonly Comparison<MessageQueue> LockOrderComparison = CompareLockOrder;

    private static int CompareLockOrder(MessageQueue left, MessageQueue right)
    {
        int keyOrder = StringComparer.OrdinalIgnoreCase.Compare(left._lockKey, right._lockKey);
        return keyOrder != 0 ? keyOrder : left._lockId.CompareTo(right._lockId);
    }

    // Deterministic total order for multi-entity operations: (LockKey, LockId), parent and DLQ
    // share one lock. Callers must not acquire topology, topic or transaction locks afterwards.
    internal static QueueLockScope AcquireLock(MessageQueue queue) =>
        QueueLockScope.EnterSingle(queue._sync, queue._lockId);

    internal static QueueLockScope AcquireLocks(IEnumerable<MessageQueue> queues)
    {
        if (queues is IReadOnlyList<MessageQueue> list)
        {
            int count = list.Count;
            if (count == 0)
            {
                return QueueLockScope.Enter([], []);
            }

            if (count == 1)
            {
                return AcquireLock(list[0]);
            }

            if (count == 2)
            {
                MessageQueue a = list[0];
                MessageQueue b = list[1];
                int cmp = CompareLockOrder(a, b);
                if (cmp == 0)
                {
                    return AcquireLock(a);
                }

                return cmp < 0
                    ? QueueLockScope.EnterPair(a._sync, a._lockId, b._sync, b._lockId)
                    : QueueLockScope.EnterPair(b._sync, b._lockId, a._sync, a._lockId);
            }

            var buffer = new MessageQueue[count];
            for (int i = 0; i < count; i++)
            {
                buffer[i] = list[i];
            }

            return AcquireLocksFromArray(buffer);
        }

        if (queues is IReadOnlyCollection<MessageQueue> { Count: 1 } single)
        {
            foreach (MessageQueue queue in single)
            {
                return AcquireLock(queue);
            }
        }

        MessageQueue[] array = [.. queues];
        return AcquireLocksFromArray(array);
    }

    private static QueueLockScope AcquireLocksFromArray(MessageQueue[] buffer)
    {
        if (buffer.Length == 0)
        {
            return QueueLockScope.Enter([], []);
        }

        if (buffer.Length == 1)
        {
            return AcquireLock(buffer[0]);
        }

        Array.Sort(buffer, LockOrderComparison);

        int unique = 1;
        for (int i = 1; i < buffer.Length; i++)
        {
            if (CompareLockOrder(buffer[unique - 1], buffer[i]) != 0)
            {
                buffer[unique++] = buffer[i];
            }
        }

        if (unique == 1)
        {
            return AcquireLock(buffer[0]);
        }

        if (unique == 2)
        {
            return QueueLockScope.EnterPair(
                buffer[0]._sync, buffer[0]._lockId,
                buffer[1]._sync, buffer[1]._lockId);
        }

        var locks = new Lock[unique];
        var ids = new Guid[unique];
        for (int i = 0; i < unique; i++)
        {
            locks[i] = buffer[i]._sync;
            ids[i] = buffer[i]._lockId;
        }

        return QueueLockScope.Enter(locks, ids);
    }
}
