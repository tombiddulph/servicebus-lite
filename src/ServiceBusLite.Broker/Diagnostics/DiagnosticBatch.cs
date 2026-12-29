namespace ServiceBusLite.Broker.Diagnostics;

// Backlog forwarding is synchronous. Buffer only the caller's writes, never
// diagnostics from concurrent operations or work started on another thread.
internal sealed class DiagnosticBatch
{
    [ThreadStatic]
    private static DiagnosticBatch? _current;

    private readonly List<Action> _records = [];
    private readonly List<Action> _notifications = [];

    internal static DiagnosticBatch? Current => _current;

    internal static DiagnosticBatch Capture(Action move)
    {
        var previous = _current;
        try
        {
            var batch = new DiagnosticBatch();
            _current = batch;
            move();
            return batch;
        }
        finally
        {
            _current = previous;
        }
    }

    internal void Add(MessageFlowTracker tracker, MessageFlowRecord record) =>
        _records.Add(() => tracker.Record(record, _notifications));

    internal void Add(
        DiagnosticHistory history,
        DiagnosticEventKind kind,
        DiagnosticMessage message,
        string entityPath,
        long? sequenceNumber,
        int? deliveryAttempt,
        string? ruleName,
        byte[]? body,
        string? faultType,
        string? faultRuleId,
        string? sourceEntityPath
    ) =>
        _records.Add(() =>
            history.Record(
                kind,
                message,
                entityPath,
                sequenceNumber,
                deliveryAttempt,
                ruleName,
                body,
                faultType,
                faultRuleId,
                sourceEntityPath
            )
        );

    internal void NotifyObservers()
    {
        foreach (var notify in _notifications)
        {
            notify();
        }
    }

    internal void Publish()
    {
        foreach (var record in _records)
        {
            record();
        }
    }
}
