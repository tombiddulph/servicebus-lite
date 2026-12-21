namespace ServiceBusLite.Broker.Diagnostics;

/// <summary>
/// One history per broker lifetime. Positions start at one and survive clear and disable.
/// Expiration runs on access. Readers take bounded metadata snapshots and never hold a subscription.
/// </summary>
public sealed class DiagnosticHistory
{
    private sealed record Entry(DiagnosticEvent Event, byte[]? Body);

    private readonly Lock _sync = new();
    private readonly Entry?[] _entries;
    private readonly TimeProvider _time;
    private readonly TimeSpan _retention;
    private readonly int _bodyByteBudget;
    private int _bodyBytes;
    private bool _enabled = true;
    private long _first = 1;
    private long _last;

    public DiagnosticHistory(int capacity = 10_000, TimeSpan? retention = null, int bodyByteBudget = 0,
        TimeProvider? timeProvider = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfNegative(bodyByteBudget);
        _retention = retention ?? TimeSpan.FromMinutes(30);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(_retention, TimeSpan.Zero, nameof(retention));
        _entries = new Entry[capacity];
        _bodyByteBudget = bodyByteBudget;
        _time = timeProvider ?? TimeProvider.System;
    }

    public Guid BrokerInstanceId { get; } = Guid.NewGuid();

    public bool Enabled
    {
        get { lock (_sync) return _enabled; }
        set
        {
            lock (_sync)
            {
                _enabled = value;
                if (!value) Clear();
            }
        }
    }

    public void Clear()
    {
        lock (_sync)
        {
            Array.Clear(_entries);
            _bodyBytes = 0;
            _first = _last + 1;
        }
    }

    /// <summary>
    /// Pass only the decoded body, never a transport envelope. A positive budget opts in.
    /// Oversized bodies are omitted; fitting bodies evict oldest events until both limits hold.
    /// Entity paths over 512 characters and rule names over 128 characters are omitted.
    /// </summary>
    public void Record(DiagnosticEventKind kind, DiagnosticMessage message, string entityPath,
        long? sequenceNumber = null, int? deliveryAttempt = null, string? ruleName = null, byte[]? body = null)
    {
        lock (_sync)
        {
            if (!_enabled)
            {
                _last++;
                _first = _last + 1;
                return;
            }

            var now = _time.GetUtcNow();
            Expire(now);
            if (_bodyByteBudget == 0 || body?.Length > _bodyByteBudget) body = null;
            int size = body?.Length ?? 0;
            while (_last - _first + 1 == _entries.Length || size > _bodyByteBudget - _bodyBytes)
                EvictFirst();

            var cursor = new DiagnosticCursor(BrokerInstanceId, ++_last);
            var item = new DiagnosticEvent(cursor, now, kind, message,
                entityPath is { Length: <= 512 } ? entityPath : null, sequenceNumber, deliveryAttempt,
                ruleName is { Length: <= 128 } ? ruleName : null, body?.Length);
            _entries[Index(_last)] = new Entry(item, body?.ToArray());
            _bodyBytes += size;
        }
    }

    /// <summary>
    /// Return up to 256 events strictly after a cursor. A foreign cursor starts over and flags a broker change;
    /// the gap always describes the missing prefix relative to this broker's positions.
    /// </summary>
    public DiagnosticPage ReadAfter(DiagnosticCursor? after = null, int limit = 100)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        var now = _time.GetUtcNow();
        lock (_sync)
        {
            Expire(now);
            bool changed = after is { } cursor && cursor.BrokerInstanceId != BrokerInstanceId;
            long position = changed ? 0 : after?.Position ?? 0;
            if (position < 0 || position > _last) throw new ArgumentOutOfRangeException(nameof(after));

            DiagnosticGap? gap = position + 1 < _first ? new(position + 1, _first - 1) : null;
            long start = Math.Max(position + 1, _first);
            int count = (int)Math.Min(_last - start + 1, Math.Min(limit, 256));
            var events = new DiagnosticEvent[count];
            for (int i = 0; i < count; i++)
                events[i] = _entries[Index(start + i)]!.Event;

            return new(events, new(BrokerInstanceId, start + count - 1), gap, changed, _enabled);
        }
    }

    /// <summary>Explicitly copy a captured body. Old pages cannot retrieve cleared or overwritten bodies.</summary>
    public byte[]? ReadBody(DiagnosticCursor cursor)
    {
        byte[]? body;
        var now = _time.GetUtcNow();
        lock (_sync)
        {
            Expire(now);
            if (cursor.BrokerInstanceId != BrokerInstanceId || cursor.Position < _first || cursor.Position > _last)
                return null;
            body = _entries[Index(cursor.Position)]!.Body;
        }
        return body?.ToArray();
    }

    private int Index(long position) => (int)((position - 1) % _entries.Length);

    private void Expire(DateTimeOffset now)
    {
        while (_first <= _last && now - _entries[Index(_first)]!.Event.TimestampUtc >= _retention)
            EvictFirst();
    }

    private void EvictFirst()
    {
        int index = Index(_first++);
        _bodyBytes -= _entries[index]!.Body?.Length ?? 0;
        _entries[index] = null;
    }
}
