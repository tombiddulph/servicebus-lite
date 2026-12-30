namespace ServiceBusLite.Broker.Diagnostics;

/// <summary>O(1) snapshot of retained diagnostic bounds and capture settings.</summary>
public readonly record struct DiagnosticBounds(
    Guid BrokerInstanceId,
    long Latest,
    long MissingThrough,
    bool Enabled,
    int BodyByteBudget);

/// <summary>
/// One history per broker lifetime. Positions start at one and survive clear and disable.
/// Expiration runs on access. Readers take bounded metadata snapshots and never hold a subscription.
/// Events stay metadata-only until <see cref="CaptureBodies"/> is granted, and a captured body never outlives its event.
/// </summary>
public sealed class DiagnosticHistory
{
    private sealed record Entry(DiagnosticEvent Event, byte[]? Body);

    /// <summary>Total bytes held across captured bodies once consent is granted.</summary>
    public const int MaxBodyByteBudget = 1024 * 1024;

    private readonly Lock _sync = new();
    private readonly Entry?[] _entries;
    private readonly TimeProvider _time;
    private readonly TimeSpan _retention;
    private int _bodyByteBudget;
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

    /// <summary>Current retained-body budget. Zero means bodies are not captured.</summary>
    public int BodyByteBudget
    {
        get
        {
            lock (_sync)
            {
                return _bodyByteBudget;
            }
        }
    }

    public bool Enabled
    {
        get
        {
            lock (_sync)
            {
                return _enabled;
            }
        }
        set
        {
            lock (_sync)
            {
                _enabled = value;
                if (!value)
                {
                    _bodyByteBudget = 0;
                    Clear();
                }
            }
        }
    }

    /// <summary>
    /// Explicit runtime consent to retain bodies. Off by default: records stay metadata-only.
    /// Granting consent uses the standard byte cap; withdrawing it drops captured bodies and
    /// keeps the metadata events. The cap, not the consent, is what evicts on pressure.
    /// </summary>
    public bool CaptureBodies
    {
        get
        {
            lock (_sync)
            {
                return _bodyByteBudget > 0;
            }
        }
        set
        {
            lock (_sync)
            {
                if (!_enabled || value == (_bodyByteBudget > 0))
                {
                    return;
                }

                _bodyByteBudget = value ? MaxBodyByteBudget : 0;
                if (value)
                {
                    return;
                }

                for (long position = _first; position <= _last; position++)
                {
                    int index = Index(position);
                    if (_entries[index] is not { } entry || entry.Body is null)
                    {
                        continue;
                    }

                    _entries[index] = new(entry.Event with { CapturedBodyBytes = null }, null);
                }
                _bodyBytes = 0;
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
        long? sequenceNumber = null, int? deliveryAttempt = null, string? ruleName = null, byte[]? body = null,
        string? faultType = null, string? faultRuleId = null, string? sourceEntityPath = null)
    {
        if (DiagnosticBatch.Current is { } batch)
        {
            batch.Add(this, kind, message, entityPath, sequenceNumber, deliveryAttempt, ruleName,
                CaptureBodies ? body : null, faultType, faultRuleId, sourceEntityPath);
            return;
        }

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
            if (_bodyByteBudget == 0 || body?.Length > _bodyByteBudget)
            {
                body = null;
            }

            int size = body?.Length ?? 0;
            while (_last - _first + 1 == _entries.Length || size > _bodyByteBudget - _bodyBytes)
            {
                EvictFirst();
            }

            var cursor = new DiagnosticCursor(BrokerInstanceId, ++_last);
            var item = new DiagnosticEvent(cursor, now, kind, message,
                entityPath is { Length: <= 512 } ? entityPath : null, sequenceNumber, deliveryAttempt,
                ruleName is { Length: <= 128 } ? ruleName : null, body?.Length,
                faultType is { Length: <= 64 } ? faultType : null,
                faultRuleId is { Length: <= 64 } ? faultRuleId : null,
                sourceEntityPath is { Length: <= 512 } ? sourceEntityPath : null);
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
            if (position < 0 || position > _last)
            {
                throw new ArgumentOutOfRangeException(nameof(after));
            }

            DiagnosticGap? gap = position + 1 < _first ? new(position + 1, _first - 1) : null;
            long start = Math.Max(position + 1, _first);
            int count = (int)Math.Min(_last - start + 1, Math.Min(limit, 256));
            var events = new DiagnosticEvent[count];
            for (int i = 0; i < count; i++)
            {
                events[i] = _entries[Index(start + i)]!.Event;
            }

            return new(events, new(BrokerInstanceId, start + count - 1), gap, changed, _enabled);
        }
    }

    /// <summary>Returns current retained bounds and capture settings in O(1) without copying events.</summary>
    public DiagnosticBounds GetBounds()
    {
        var now = _time.GetUtcNow();
        lock (_sync)
        {
            Expire(now);
            long missingThrough = _first - 1;
            return new DiagnosticBounds(
                BrokerInstanceId,
                Math.Max(_last, missingThrough),
                missingThrough,
                _enabled,
                _bodyByteBudget);
        }
    }

    /// <summary>Takes a consistent metadata-only snapshot of all retained events in chronological order.</summary>
    public DiagnosticSnapshot Snapshot()
    {
        var now = _time.GetUtcNow();
        lock (_sync)
        {
            Expire(now);
            long missingThrough = _first - 1;
            int count = _last >= _first ? (int)(_last - _first + 1) : 0;
            var events = new DiagnosticEvent[count];
            for (int i = 0; i < count; i++)
            {
                events[i] = _entries[Index(_first + i)]!.Event;
            }

            return new DiagnosticSnapshot(BrokerInstanceId, Math.Max(_last, missingThrough), missingThrough, _enabled, events);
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
            {
                return null;
            }

            body = _entries[Index(cursor.Position)]!.Body;
        }
        return body?.ToArray();
    }

    private int Index(long position) => (int)((position - 1) % _entries.Length);

    private void Expire(DateTimeOffset now)
    {
        while (_first <= _last && now - _entries[Index(_first)]!.Event.TimestampUtc >= _retention)
        {
            EvictFirst();
        }
    }

    private void EvictFirst()
    {
        int index = Index(_first++);
        _bodyBytes -= _entries[index]!.Body?.Length ?? 0;
        _entries[index] = null;
    }
}
