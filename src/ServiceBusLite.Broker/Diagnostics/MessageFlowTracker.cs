namespace ServiceBusLite.Broker.Diagnostics;

internal enum MessageFlowStepKind
{
    Published,
    RuleMatched,
    Forwarded,
    DeadLetterForwarded,
    Enqueued,
    Scheduled,
    Activated,
    Received,
    ReceivedAndDeleted,
    Abandoned,
    Deferred,
    DeferredRetrieved,
    Completed,
    LockRenewed,
    LockExpired,
    Expired,
    DeadLettered,
    Cancelled,
    Removed,
}

internal readonly record struct MessageFlowRecord(
    Guid FlowId,
    MessageFlowStepKind Kind,
    string? MessageId,
    string? CorrelationId,
    string? SourceEntity,
    string? TargetEntity,
    string? Topic,
    string? Subscription,
    string? RuleName,
    string? Action,
    long? SequenceNumber,
    string? Reason,
    string? Detail,
    Guid? BranchId = null,
    Guid? ParentBranchId = null,
    string? Subject = null);

/// <summary>
/// Optional bounded in-memory message flow trace used by the embedded testing host.
/// Disabled unless a host explicitly opts in, so the standalone broker pays no allocation cost.
/// </summary>
internal sealed class MessageFlowTracker
{
    private const int MaxTraces = 4096;
    private const int MaxStepsPerTrace = 512;

    internal interface IMessageFlowSink
    {
        void OnStep(FlowStep step);
        void OnInvalidated(string reason);
    }

    internal sealed record FlowStep(
        DateTimeOffset TimestampUtc,
        MessageFlowStepKind Kind,
        Guid FlowId,
        string? MessageId,
        string? CorrelationId,
        string? SourceEntity,
        string? TargetEntity,
        string? Topic,
        string? Subscription,
        string? RuleName,
        string? Action,
        long? SequenceNumber,
        string? Reason,
        string? Detail,
        Guid? BranchId = null,
        Guid? ParentBranchId = null,
        string? Subject = null);

    internal sealed record FlowTrace(
        Guid FlowId,
        string? MessageId,
        string? CorrelationId,
        IReadOnlyList<string> MessageIds,
        IReadOnlyList<FlowStep> Steps);

    private sealed class TraceState(Guid flowId)
    {
        public Guid FlowId { get; } = flowId;
        public string? RootMessageId { get; set; }
        public string? CorrelationId { get; set; }
        public List<string> MessageIdList { get; } = [];
        public HashSet<string> MessageIdSet { get; } = [with(StringComparer.Ordinal)];
        public List<FlowStep> Steps { get; } = [];
    }

    private readonly Lock _sync = new();
    private readonly TimeProvider _time;
    private readonly Dictionary<Guid, TraceState> _byId = [];
    private readonly Queue<Guid> _order = new();
    private readonly Dictionary<string, TraceState> _byMessageId = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, TraceState> _byCorrelationId = [with(StringComparer.Ordinal)];
    private readonly HashSet<TaskCompletionSource> _waiters = [];
    private readonly List<IMessageFlowSink> _sinks = [];
    private long _version;

    internal MessageFlowTracker(TimeProvider? timeProvider = null)
    {
        _time = timeProvider ?? TimeProvider.System;
    }

    internal long Version
    {
        get
        {
            lock (_sync)
            {
                return _version;
            }
        }
    }

    internal static Guid NewFlowId() => Guid.NewGuid();

    internal void Record(MessageFlowRecord record) => Record(record, null);

    internal void Record(MessageFlowRecord record, List<Action>? notifications)
    {
        if (DiagnosticBatch.Current is { } batch)
        {
            batch.Add(this, record);
            return;
        }

        lock (_sync)
        {
            if (!_byId.TryGetValue(record.FlowId, out TraceState? state))
            {
                while (_byId.Count >= MaxTraces)
                {
                    EvictOldestLocked();
                }

                state = new TraceState(record.FlowId);
                _byId.Add(record.FlowId, state);
                _order.Enqueue(record.FlowId);
            }

            if (record.MessageId is { Length: > 0 } messageId)
            {
                state.RootMessageId ??= messageId;
                if (state.MessageIdSet.Add(messageId))
                {
                    state.MessageIdList.Add(messageId);
                }

                _byMessageId[messageId] = state;
            }

            if (state.CorrelationId is null && record.CorrelationId is { Length: > 0 } correlationId)
            {
                state.CorrelationId = correlationId;
            }

            if (record.CorrelationId is { Length: > 0 } indexedCorrelation)
            {
                _byCorrelationId[indexedCorrelation] = state;
            }

            if (IsRoutingStep(record.Kind) && HasEquivalentRoutingStep(state, record))
            {
                return;
            }

            var step = new FlowStep(
                _time.GetUtcNow(),
                record.Kind,
                record.FlowId,
                record.MessageId,
                record.CorrelationId,
                record.SourceEntity,
                record.TargetEntity,
                record.Topic,
                record.Subscription,
                record.RuleName,
                record.Action,
                record.SequenceNumber,
                record.Reason,
                record.Detail,
                record.BranchId ?? record.FlowId,
                record.ParentBranchId,
                record.Subject);
            state.Steps.Add(step);
            if (state.Steps.Count > MaxStepsPerTrace)
            {
                state.Steps.RemoveAt(0);
            }

            if (_sinks.Count > 0)
            {
                foreach (IMessageFlowSink sink in _sinks)
                {
                    if (notifications is null)
                    {
                        sink.OnStep(step);
                    }
                    else
                    {
                        DeferStep(notifications, sink, step);
                    }
                }
            }

            _version++;
            if (_waiters.Count > 0)
            {
                foreach (TaskCompletionSource waiter in _waiters)
                {
                    waiter.TrySetResult();
                }

                _waiters.Clear();
            }
        }
    }

    private static void DeferStep(List<Action> notifications, IMessageFlowSink sink, FlowStep step) =>
        notifications.Add(() => sink.OnStep(step));

    internal bool TryGetTrace(string messageId, out FlowTrace trace)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        lock (_sync)
        {
            if (_byMessageId.TryGetValue(messageId, out TraceState? state) ||
                _byCorrelationId.TryGetValue(messageId, out state))
            {
                trace = Snapshot(state);
                return true;
            }

            trace = null!;
            return false;
        }
    }

    internal IReadOnlyList<FlowTrace> GetTraces()
    {
        lock (_sync)
        {
            var result = new List<FlowTrace>(_byId.Count);
            foreach (Guid flowId in _order)
            {
                if (_byId.TryGetValue(flowId, out TraceState? state))
                {
                    result.Add(Snapshot(state));
                }
            }

            return result;
        }
    }

    internal IReadOnlyList<string> GetKnownMessageIds()
    {
        lock (_sync)
        {
            return [.. _byMessageId.Keys];
        }
    }

    internal async Task WaitForChangeAsync(long observedVersion, TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        TaskCompletionSource waiter;
        lock (_sync)
        {
            if (_version != observedVersion)
            {
                return;
            }

            if (timeout <= TimeSpan.Zero)
            {
                return;
            }

            waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiters.Add(waiter);
        }

        try
        {
            await waiter.Task.WaitAsync(timeout, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
        }
        finally
        {
            lock (_sync)
            {
                _waiters.Remove(waiter);
            }
        }
    }

    internal IDisposable RegisterSink(IMessageFlowSink sink)
    {
        ArgumentNullException.ThrowIfNull(sink);
        lock (_sync)
        {
            _sinks.Add(sink);
        }

        return new SinkRegistration(this, sink);
    }

    internal void NotifyInvalidated(string reason)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        lock (_sync)
        {
            if (_sinks.Count == 0)
            {
                return;
            }

            foreach (IMessageFlowSink sink in _sinks)
            {
                sink.OnInvalidated(reason);
            }
        }
    }

    private void UnregisterSink(IMessageFlowSink sink)
    {
        lock (_sync)
        {
            _sinks.Remove(sink);
        }
    }

    private sealed class SinkRegistration(MessageFlowTracker tracker, IMessageFlowSink sink) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                tracker.UnregisterSink(sink);
            }
        }
    }

    private static bool IsRoutingStep(MessageFlowStepKind kind) =>
        kind is MessageFlowStepKind.RuleMatched or MessageFlowStepKind.Forwarded
            or MessageFlowStepKind.DeadLetterForwarded;

    private static bool HasEquivalentRoutingStep(TraceState state, MessageFlowRecord record)
    {
        Guid branchId = record.BranchId ?? record.FlowId;
        foreach (FlowStep step in state.Steps)
        {
            if (step.Kind == record.Kind &&
                step.BranchId == branchId &&
                step.SourceEntity == record.SourceEntity &&
                step.TargetEntity == record.TargetEntity &&
                step.Topic == record.Topic &&
                step.Subscription == record.Subscription &&
                step.RuleName == record.RuleName)
            {
                return true;
            }
        }

        return false;
    }

    private static FlowTrace Snapshot(TraceState state) => new(
        state.FlowId,
        state.RootMessageId,
        state.CorrelationId,
        Array.AsReadOnly(state.MessageIdList.ToArray()),
        Array.AsReadOnly(state.Steps.ToArray()));

    private void EvictOldestLocked()
    {
        while (_order.Count > 0)
        {
            Guid flowId = _order.Dequeue();
            if (!_byId.Remove(flowId, out TraceState? state))
            {
                continue;
            }

            foreach (string messageId in state.MessageIdList)
            {
                if (_byMessageId.TryGetValue(messageId, out TraceState? current) && ReferenceEquals(current, state))
                {
                    _byMessageId.Remove(messageId);
                }
            }

            if (state.CorrelationId is { } correlationId &&
                _byCorrelationId.TryGetValue(correlationId, out TraceState? currentCorrelation) &&
                ReferenceEquals(currentCorrelation, state))
            {
                _byCorrelationId.Remove(correlationId);
            }

            return;
        }
    }
}
