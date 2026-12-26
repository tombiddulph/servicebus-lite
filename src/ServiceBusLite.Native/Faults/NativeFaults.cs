using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Diagnostics;

namespace ServiceBusLite.Native.Faults;

/// <summary>Explicit opt-in fault injection configuration for one broker instance.</summary>
public sealed record FaultInjectionOptions
{
    public bool Enabled { get; init; }
    public int Seed { get; init; } = 1;
    public IReadOnlyList<SaveFaultRule>? Rules { get; init; }
}

internal sealed record NativeFaultDecision(
    string RuleId,
    string? RuleEntityPath,
    FaultOperation Operation,
    FaultType Type,
    int DelayMilliseconds,
    string? EntityPath);

internal sealed record NativeFaultObservation(
    DateTimeOffset TimestampUtc,
    FaultOperation Operation,
    string? EntityPath,
    NativeFaultDecision? Decision);

internal static class NativeFaultErrors
{
    internal const string ServerBusyCondition = "com.microsoft:server-busy";
    internal const string MessageLockLostCondition = "com.microsoft:message-lock-lost";
    internal const string SessionLockLostCondition = "com.microsoft:session-lock-lost";

    internal static Error ServerBusyError() => new()
    {
        Condition = ServerBusyCondition,
        Description = "Injected transient server-busy fault.",
    };

    internal static Error MessageLockLostError() => new()
    {
        Condition = MessageLockLostCondition,
        Description = "Injected message-lock-lost fault.",
    };

    internal static Error SessionLockLostError() => new()
    {
        Condition = SessionLockLostCondition,
        Description = "Injected session-lock-lost fault.",
    };

    internal static Error DetachForcedError() => new()
    {
        Condition = AmqpErrorCode.DetachForced,
        Description = "Injected forced link detach fault.",
    };

    internal static Error ConnectionForcedError() => new()
    {
        Condition = AmqpErrorCode.ConnectionForced,
        Description = "Injected forced connection close fault.",
    };

    internal static AmqpException ServerBusy() => new(ServerBusyError());
    internal static AmqpException MessageLockLost() => new(MessageLockLostError());
    internal static AmqpException SessionLockLost() => new(SessionLockLostError());
    internal static AmqpException DetachForced() => new(DetachForcedError());
    internal static AmqpException ConnectionForced() => new(ConnectionForcedError());
}

internal static class NativeFaultTelemetry
{
    internal static void Mark(NativeOperation? operation, NativeFaultDecision decision,
        string? targetKind, string? targetIdentity)
    {
        if (operation is null)
        {
            return;
        }

        string entity = string.IsNullOrWhiteSpace(targetIdentity) ? (decision.EntityPath ?? "unknown") : targetIdentity;
        operation.MarkFault(
            FaultRuleValidation.TypeLabel(decision.Type),
            decision.RuleId,
            FaultRuleValidation.OperationLabel(decision.Operation),
            NativeTelemetry.Target(targetKind, entity));
    }

    internal static NativeOperation? StartForFault(NativeFaultDecision decision, string operationName,
        string? targetKind, string? targetIdentity)
    {
        NativeOperation? operation = NativeTelemetry.StartOperation(operationName, deferTrace: true,
            targetKind: targetKind, targetIdentity: targetIdentity);
        Mark(operation, decision, targetKind, targetIdentity);
        return operation;
    }
}

/// <summary>
/// Thread-safe, deterministic fault rule engine. Interception is only reachable when the
/// broker was explicitly started with fault injection enabled.
/// </summary>
internal sealed class NativeFaultManager : IFaultManager
{
    private readonly Lock _gate = new();
    private readonly TimeProvider _time;
    private readonly DiagnosticHistory? _history;
    private readonly int _seed;
    private readonly List<RuleState> _rules = [];
    private readonly List<Func<NativeFaultObservation, SaveFaultRule?>> _observers = [];
    private ulong _state;

    internal NativeFaultManager(
        FaultInjectionOptions options,
        DiagnosticHistory? history,
        TimeProvider time,
        Action<string>? activateLogger = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(time);
        if (!options.Enabled)
        {
            throw new ArgumentException("Fault injection must be enabled explicitly.", nameof(options));
        }

        _history = history;
        _time = time;
        _seed = options.Seed;
        _state = unchecked((ulong)(uint)options.Seed * 0x9E3779B97F4A7C15UL ^ 0xD1B54A32D192ED03UL);
        if (options.Rules is { Count: > 0 } rules)
        {
            foreach (SaveFaultRule rule in rules)
            {
                AddRule(rule);
            }
        }

        (activateLogger ?? Console.Error.WriteLine)(
            $"ServiceBusLite: fault injection is ENABLED (seed={_seed}, rules={_rules.Count}). " +
            "Injected faults are synthetic test failures and must never be used with production data.");
    }


    public FaultRuleSet GetRules()
    {
        lock (_gate)
        {
            return new FaultRuleSet([.. _rules.Select(rule => rule.Snapshot())], Enabled: true, Seed: _seed);
        }
    }

    public FaultRuleSet AddRule(SaveFaultRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        FaultRuleValidation.Validate(rule);
        string? normalizedPath = FaultRuleValidation.NormalizeEntityPath(rule.EntityPath);
        lock (_gate)
        {
            AddRuleLocked(rule, normalizedPath);
            return new FaultRuleSet([.. _rules.Select(existing => existing.Snapshot())], Enabled: true, Seed: _seed);
        }
    }

    public FaultRuleSet RemoveRule(string id)
    {
        FaultRuleValidation.ValidateId(id);
        lock (_gate)
        {
            int index = _rules.FindIndex(rule => string.Equals(rule.Id, id, StringComparison.OrdinalIgnoreCase));
            if (index < 0)
            {
                throw new ManagementException(ManagementError.NotFound, "The fault rule was not found.");
            }

            _rules.RemoveAt(index);
            return new FaultRuleSet([.. _rules.Select(existing => existing.Snapshot())], Enabled: true, Seed: _seed);
        }
    }

    public FaultRuleSet ClearRules()
    {
        lock (_gate)
        {
            _rules.Clear();
            return new FaultRuleSet([], Enabled: true, Seed: _seed);
        }
    }

    internal IDisposable RegisterObserver(
        Func<NativeFaultObservation, SaveFaultRule?> observer,
        SaveFaultRule? initialRule = null)
    {
        ArgumentNullException.ThrowIfNull(observer);
        string? normalizedPath = null;
        if (initialRule is not null)
        {
            FaultRuleValidation.Validate(initialRule);
            normalizedPath = FaultRuleValidation.NormalizeEntityPath(initialRule.EntityPath);
        }

        lock (_gate)
        {
            if (initialRule is not null)
            {
                AddRuleLocked(initialRule, normalizedPath);
            }

            _observers.Add(observer);
        }

        return new ObserverRegistration(this, observer);
    }

    internal void RemoveRules(IEnumerable<string> ids)
    {
        ArgumentNullException.ThrowIfNull(ids);
        var set = new HashSet<string>(ids, StringComparer.OrdinalIgnoreCase);
        if (set.Count == 0)
        {
            return;
        }

        lock (_gate)
        {
            _rules.RemoveAll(rule => set.Contains(rule.Id));
        }
    }

    private void AddRuleLocked(SaveFaultRule rule, string? normalizedPath)
    {
        string id = string.IsNullOrEmpty(rule.Id) ? Guid.NewGuid().ToString("N") : rule.Id;
        if (_rules.Any(existing => string.Equals(existing.Id, id, StringComparison.OrdinalIgnoreCase)))
        {
            throw new ManagementException(ManagementError.InvalidRequest, "A fault rule with this id already exists.");
        }

        _rules.Add(new RuleState(id, normalizedPath, rule.Operation, rule.Type, rule.Probability,
            rule.MaxTriggers, rule.DelayMilliseconds, rule.ActiveFromUtc, rule.ActiveUntilUtc));
    }

    private void UnregisterObserver(Func<NativeFaultObservation, SaveFaultRule?> observer)
    {
        lock (_gate)
        {
            _observers.Remove(observer);
        }
    }

    internal NativeFaultDecision? Intercept(FaultOperation operation, string? entityPath)
    {
        if (operation == FaultOperation.Any)
        {
            throw new ArgumentException("A concrete operation is required.", nameof(operation));
        }

        NativeFaultDecision? decision = null;
        DateTimeOffset now = _time.GetUtcNow();
        lock (_gate)
        {
            for (int index = 0; index < _rules.Count; index++)
            {
                RuleState rule = _rules[index];
                if (rule.Operation != FaultOperation.Any && rule.Operation != operation)
                {
                    continue;
                }

                if (!IsApplicable(rule.Type, operation))
                {
                    continue;
                }

                if (!MatchesEntity(rule.EntityPath, entityPath))
                {
                    continue;
                }

                if (rule.ActiveFromUtc is { } from && now < from)
                {
                    continue;
                }

                if (rule.ActiveUntilUtc is { } until && now >= until)
                {
                    continue;
                }

                if (rule.MaxTriggers is int max && rule.TriggeredCount >= max)
                {
                    continue;
                }

                if (rule.Probability <= 0)
                {
                    continue;
                }

                if (rule.Probability < 1 && NextDoubleLocked() >= rule.Probability)
                {
                    continue;
                }

                rule.TriggeredCount++;
                decision = new NativeFaultDecision(rule.Id, rule.EntityPath, operation, rule.Type,
                    rule.DelayMilliseconds, entityPath);
                break;
            }

            if (_observers.Count > 0)
            {
                var observation = new NativeFaultObservation(now, operation, entityPath, decision);
                for (int index = 0; index < _observers.Count; index++)
                {
                    if (_observers[index](observation) is { } nextRule)
                    {
                        FaultRuleValidation.Validate(nextRule);
                        AddRuleLocked(nextRule, FaultRuleValidation.NormalizeEntityPath(nextRule.EntityPath));
                    }
                }
            }
        }

        if (decision is not null)
        {
            Record(decision);
        }

        return decision;
    }

    private void Record(NativeFaultDecision decision)
    {
        _history?.Record(DiagnosticEventKind.FaultInjected, new DiagnosticMessage(),
            decision.EntityPath ?? decision.RuleEntityPath ?? "*",
            faultType: FaultRuleValidation.TypeLabel(decision.Type),
            faultRuleId: decision.RuleId);
        ServiceBusLite.Telemetry.RecordFaultInjected(
            FaultRuleValidation.OperationLabel(decision.Operation),
            FaultRuleValidation.TypeLabel(decision.Type));
    }

    internal static bool IsApplicable(FaultType type, FaultOperation operation) => type switch
    {
        FaultType.MessageLockLost or FaultType.SessionLockLost =>
            operation is FaultOperation.Settle or FaultOperation.RenewLock,
        _ => true
    };

    internal static bool MatchesEntity(string? rulePath, string? entityPath)
    {
        if (rulePath is null)
        {
            return true;
        }

        if (string.IsNullOrWhiteSpace(entityPath))
        {
            return false;
        }

        string actual = entityPath.Trim().Trim('/');
        if (actual.Equals(rulePath, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        const string deadLetterSuffix = "/$deadletterqueue";
        return actual.EndsWith(deadLetterSuffix, StringComparison.OrdinalIgnoreCase) &&
            actual[..^deadLetterSuffix.Length].Equals(rulePath, StringComparison.OrdinalIgnoreCase);
    }

    private double NextDoubleLocked()
    {
        ulong z = _state += 0x9E3779B97F4A7C15UL;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
        z ^= z >> 31;
        return (z >> 11) * (1.0 / (1UL << 53));
    }

    internal static async ValueTask WaitAsync(NativeFaultDecision decision, CancellationToken cancellationToken)
    {
        if (decision.Type != FaultType.Latency || decision.DelayMilliseconds <= 0)
        {
            return;
        }

        var delay = TimeSpan.FromMilliseconds(Math.Min(decision.DelayMilliseconds,
            FaultRuleValidation.MaxDelayMilliseconds));
        await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
    }

    internal static void Wait(NativeFaultDecision decision, CancellationToken cancellationToken)
    {
        if (decision.Type != FaultType.Latency || decision.DelayMilliseconds <= 0)
        {
            return;
        }

        var delay = TimeSpan.FromMilliseconds(Math.Min(decision.DelayMilliseconds,
            FaultRuleValidation.MaxDelayMilliseconds));
        Task.Delay(delay, cancellationToken).GetAwaiter().GetResult();
    }

    private sealed class ObserverRegistration(
        NativeFaultManager owner,
        Func<NativeFaultObservation, SaveFaultRule?> observer) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                owner.UnregisterObserver(observer);
            }
        }
    }

    private sealed class RuleState
    {
        internal RuleState(string id, string? entityPath, FaultOperation operation, FaultType type,
            double probability, int? maxTriggers, int delayMilliseconds, DateTimeOffset? activeFromUtc,
            DateTimeOffset? activeUntilUtc)
        {
            Id = id;
            EntityPath = entityPath;
            Operation = operation;
            Type = type;
            Probability = probability;
            MaxTriggers = maxTriggers;
            DelayMilliseconds = delayMilliseconds;
            ActiveFromUtc = activeFromUtc;
            ActiveUntilUtc = activeUntilUtc;
        }

        internal string Id { get; }
        internal string? EntityPath { get; }
        internal FaultOperation Operation { get; }
        internal FaultType Type { get; }
        internal double Probability { get; }
        internal int? MaxTriggers { get; }
        internal int DelayMilliseconds { get; }
        internal DateTimeOffset? ActiveFromUtc { get; }
        internal DateTimeOffset? ActiveUntilUtc { get; }
        internal int TriggeredCount { get; set; }

        internal FaultRule Snapshot() => new(Id, EntityPath, Operation, Type, Probability, MaxTriggers,
            DelayMilliseconds, ActiveFromUtc, ActiveUntilUtc, TriggeredCount);
    }
}
