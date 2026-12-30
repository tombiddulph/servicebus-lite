using Microsoft.Data.Sqlite;

namespace ServiceBusLite.Broker;

internal readonly record struct QueueActivity(MessageQueue Queue, long Ticks)
{
    internal void Write(SqliteTransaction transaction)
    {
        // A delayed link callback can outlive deletion and recreation under the same
        // name. Read this generation's writer inside the transaction; disposal clears it.
        Queue.ActivityWriter?.Invoke(transaction, Ticks);
    }

    internal void Publish() => Queue.AdvanceActivity(Ticks);
}

public sealed partial class MessageQueue
{
    private const long NoSettlement = -1;
    private long _lastActivityTicks;
    private long _lastFailedDetachTicks;
    private long _lastFlushedActivityTicks = long.MinValue;
    private long _lastSettlementTicks = NoSettlement;
    private int _activeLinks;

    internal volatile Action<SqliteTransaction, long>? ActivityWriter;

    internal long LastFlushedActivityTicks => Interlocked.Read(ref (_parent ?? this)._lastFlushedActivityTicks);

    internal void MarkActivityFlushed(long ticks) =>
        AdvanceTicks(ref (_parent ?? this)._lastFlushedActivityTicks, ticks);

    internal void ResetActivityFlushed() =>
        Interlocked.Exchange(ref (_parent ?? this)._lastFlushedActivityTicks, long.MinValue);

    internal DateTimeOffset LastActivityUtc
    {
        get
        {
            var target = _parent ?? this;
            return new DateTimeOffset(Math.Max(Interlocked.Read(ref target._lastActivityTicks),
                Interlocked.Read(ref target._lastFailedDetachTicks)), TimeSpan.Zero);
        }
    }

    internal DateTimeOffset? LastSettledAtUtc =>
        Interlocked.Read(ref _lastSettlementTicks) is var ticks && ticks >= 0
            ? new DateTimeOffset(ticks, TimeSpan.Zero)
            : null;

    internal bool HasActiveLinks => Volatile.Read(ref (_parent ?? this)._activeLinks) > 0;
    internal int ActiveLinkCount => Volatile.Read(ref (_parent ?? this)._activeLinks);

    internal void RecordSettlement(DateTimeOffset? at = null)
    {
        var ticks = (at ?? _time.GetUtcNow()).UtcTicks;
        while (true)
        {
            var current = Interlocked.Read(ref _lastSettlementTicks);
            if (ticks <= current)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _lastSettlementTicks, ticks, current) == current)
            {
                return;
            }
        }
    }

    internal void SeedLastActivity(DateTimeOffset lastActivity)
    {
        var target = _parent ?? this;
        Interlocked.Exchange(ref target._lastActivityTicks, lastActivity.ToUniversalTime().UtcTicks);
    }

    private QueueActivity? PrepareActivity(long ticks) =>
        ActivityWriter is not null && ticks > Interlocked.Read(ref _lastActivityTicks)
            ? new QueueActivity(this, ticks) : null;

    internal void RecordActivity(DateTimeOffset? at = null)
    {
        var target = _parent ?? this;
        var ticks = (at ?? target._time.GetUtcNow()).UtcTicks;
        if (target.PrepareActivity(ticks) is { } activity)
        {
            target._store!.PersistActivity(activity);
            return;
        }
        target.AdvanceActivity(ticks);
    }

    internal void AdvanceActivity(long ticks) => AdvanceTicks(ref (_parent ?? this)._lastActivityTicks, ticks);

    private static void AdvanceTicks(ref long field, long ticks)
    {
        while (true)
        {
            var current = Interlocked.Read(ref field);
            if (ticks <= current)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref field, ticks, current) == current)
            {
                return;
            }
        }
    }

    private void RecordVolatileActivity()
    {
        var root = _parent ?? this;
        if (root.ActivityWriter is null)
        {
            root.AdvanceActivity(root._time.GetUtcNow().UtcTicks);
        }
    }

    internal void LinkOpened()
    {
        var target = _parent ?? this;
        // Serialize new links with the final emptiness check and entity deletion.
        lock (target._sync)
        {
            Interlocked.Increment(ref target._activeLinks);
            target.RecordActivity();
        }
    }

    internal void LinkClosed()
    {
        var target = _parent ?? this;
        try
        {
            target.RecordDetachActivity();
        }
        finally
        {
            Interlocked.Decrement(ref target._activeLinks);
        }
    }

    internal void RecordDetachActivity()
    {
        var target = _parent ?? this;
        var now = target._time.GetUtcNow();
        try
        {
            target.RecordActivity(now);
        }
        catch (Exception ex) when (ex is SqliteException or InvalidOperationException)
        {
            // Detach cannot be undone. Preserve the idle window for the sweep to
            // flush, but let another operation at this same tick retry the write.
            AdvanceTicks(ref target._lastFailedDetachTicks, now.UtcTicks);
            throw;
        }
    }

    internal bool IsAutoDeleteDue(DateTimeOffset now)
    {
        var target = _parent ?? this;
        var window = target.Options.AutoDeleteOnIdle;
        if (!Configuration.AutoDeleteOnIdlePolicy.IsEnabled(window) || target.HasActiveLinks)
        {
            return false;
        }

        var last = target.LastActivityUtc;
        return now - last >= window;
    }

    // Collect the actual path, including pre-expanded routes, before opening the
    // store transaction. No registry lookup or queue lock is needed inside it.
    private Dictionary<MessageQueue, QueueActivity>? PrepareBatchActivity(
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> targets,
        MessageQueue? source,
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)>? batch = null)
    {
        Dictionary<MessageQueue, QueueActivity>? updates = null;
        long? batchTicks = null;
        void Collect(MessageQueue queue)
        {
            var root = queue.RootQueue;
            root.ThrowIfDisposed();
            if (root._store != _store)
            {
                throw new InvalidOperationException("A forwarded batch must share one store.");
            }
            if (root.ActivityWriter is not null && updates?.ContainsKey(root) != true &&
                root.PrepareActivity(batchTicks ??= _time.GetUtcNow().UtcTicks) is { } update)
            {
                (updates ??= []).Add(root, update);
            }
        }

        if (source is not null)
        {
            Collect(source);
        }
        if (batch is not null)
        {
            for (var index = 0; index < batch.Count; index++)
            {
                Collect(batch[index].Queue);
            }
        }
        for (var index = 0; index < targets.Count; index++)
        {
            var item = targets[index];
            Collect(item.Queue);
            for (var hop = item.Message.ForwardedThrough; hop is not null; hop = hop.Previous)
            {
                Collect(hop.Queue);
            }
        }
        return updates;
    }

    private static void RecordVolatilePath(
        IReadOnlyList<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> targets)
    {
        for (var index = 0; index < targets.Count; index++)
        {
            var item = targets[index];
            item.Queue.RecordVolatileActivity();
            for (var hop = item.Message.ForwardedThrough; hop is not null; hop = hop.Previous)
            {
                hop.Queue.RecordVolatileActivity();
            }
        }
    }
}
