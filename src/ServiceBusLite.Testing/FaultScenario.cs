using System.Globalization;
using System.Text;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Faults;

namespace ServiceBusLite.Testing;

/// <summary>Behavior of one ordered step in a reusable <see cref="FaultScenario"/>.</summary>
public enum FaultScenarioStepKind
{
    /// <summary>Injects a synthetic broker fault configured from a fault rule.</summary>
    InjectFault,

    /// <summary>Explicitly expects matching operations to proceed without an injected fault.</summary>
    Allow,
}

/// <summary>Why an operation observed on the scenario's target entity was classified as unexpected.</summary>
public enum FaultScenarioUnexpectedReason
{
    /// <summary>The operation did not match the currently pending scenario step.</summary>
    StepMismatch,

    /// <summary>The operation occurred after every scenario expectation had already been consumed.</summary>
    AfterCompletion,

    /// <summary>A non-scenario fault rule intercepted the operation on the target entity.</summary>
    InterceptedByOtherRule,
}

/// <summary>One ordered expectation in a reusable <see cref="FaultScenario"/>.</summary>
public sealed record FaultScenarioStep(
    FaultScenarioStepKind Kind,
    FaultOperation Operation,
    FaultType? FaultType,
    int ExpectedCount,
    double Probability = 1.0,
    int DelayMilliseconds = 0,
    DateTimeOffset? ActiveFromUtc = null,
    DateTimeOffset? ActiveUntilUtc = null,
    string? Name = null)
{
    internal SaveFaultRule ToFaultRule(string id, string entityPath)
    {
        if (Kind != FaultScenarioStepKind.InjectFault || FaultType is null)
        {
            throw new InvalidOperationException("Only fault-injection steps can be converted to a SaveFaultRule.");
        }

        return new SaveFaultRule(
            Id: id,
            EntityPath: entityPath,
            Operation: Operation,
            Type: FaultType.Value,
            Probability: Probability,
            MaxTriggers: ExpectedCount,
            DelayMilliseconds: DelayMilliseconds,
            ActiveFromUtc: ActiveFromUtc,
            ActiveUntilUtc: ActiveUntilUtc);
    }

    public override string ToString()
    {
        string prefix = string.IsNullOrEmpty(Name) ? string.Empty : $"{Name}: ";
        string operation = FaultRuleValidation.OperationLabel(Operation);
        string count = ExpectedCount.ToString(CultureInfo.InvariantCulture);

        if (Kind == FaultScenarioStepKind.Allow)
        {
            return $"{prefix}allow {operation} (x{count})";
        }

        string fault = FaultRuleValidation.TypeLabel(FaultType!.Value);
        string delay = FaultType == Management.FaultType.Latency
            ? $" {FaultRuleValidation.FormatDelay(DelayMilliseconds)}ms"
            : string.Empty;
        string probability = Probability < 1.0
            ? $" p={Probability.ToString("0.###", CultureInfo.InvariantCulture)}"
            : string.Empty;
        return $"{prefix}{operation} -> {fault}{delay}{probability} (x{count})";
    }
}

/// <summary>
/// Named, immutable, reusable sequence of fault rules and pass-through expectations that can be
/// applied to any opt-in <see cref="ServiceBusLiteHost"/> and target entity.
/// </summary>
public sealed class FaultScenario
{
    private const int MaxNameLength = 128;

    private FaultScenario(string name, FaultScenarioStep[] steps)
    {
        Name = name;
        Steps = Array.AsReadOnly(steps);
    }

    /// <summary>Human-readable scenario identifier included in diagnostic and failure reports.</summary>
    public string Name { get; }

    /// <summary>Ordered steps executed sequentially against a scoped target entity.</summary>
    public IReadOnlyList<FaultScenarioStep> Steps { get; }

    /// <summary>Creates an empty named scenario builder that can be extended fluently.</summary>
    public static FaultScenario Create(string name) => new(ValidateName(name), []);

    /// <summary>Creates a reusable scenario from an ordered sequence of existing fault rules.</summary>
    public static FaultScenario FromRules(string name, IEnumerable<SaveFaultRule> rules)
    {
        ArgumentNullException.ThrowIfNull(rules);
        FaultScenario scenario = Create(name);
        foreach (SaveFaultRule rule in rules)
        {
            scenario = scenario.AddRule(rule);
        }

        if (scenario.Steps.Count == 0)
        {
            throw new ArgumentException("A fault scenario created from rules must contain at least one rule.", nameof(rules));
        }

        return scenario;
    }

    /// <summary>Appends a fault-injection step and returns a new immutable scenario.</summary>
    public FaultScenario InjectFault(
        FaultOperation operation,
        FaultType type,
        int count = 1,
        double probability = 1.0,
        int delayMilliseconds = 0,
        DateTimeOffset? activeFromUtc = null,
        DateTimeOffset? activeUntilUtc = null,
        string? stepName = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(count, 1);
        string? normalizedStepName = ValidateStepName(stepName);
        var candidate = new SaveFaultRule(
            Id: null,
            EntityPath: null,
            Operation: operation,
            Type: type,
            Probability: probability,
            MaxTriggers: count,
            DelayMilliseconds: delayMilliseconds,
            ActiveFromUtc: activeFromUtc,
            ActiveUntilUtc: activeUntilUtc);
        FaultRuleValidation.Validate(candidate);
        if (probability <= 0)
        {
            throw new ArgumentException(
                "Fault scenario steps require Probability greater than 0 and at most 1.",
                nameof(probability));
        }

        return Append(new FaultScenarioStep(
            FaultScenarioStepKind.InjectFault,
            operation,
            type,
            count,
            probability,
            delayMilliseconds,
            activeFromUtc,
            activeUntilUtc,
            normalizedStepName));
    }

    /// <summary>Appends a synthetic latency step and returns a new immutable scenario.</summary>
    public FaultScenario Delay(
        FaultOperation operation,
        int delayMilliseconds,
        int count = 1,
        double probability = 1.0,
        DateTimeOffset? activeFromUtc = null,
        DateTimeOffset? activeUntilUtc = null,
        string? stepName = null) =>
        InjectFault(
            operation,
            FaultType.Latency,
            count,
            probability,
            delayMilliseconds,
            activeFromUtc,
            activeUntilUtc,
            stepName);

    /// <summary>
    /// Appends one step built from an existing <see cref="SaveFaultRule"/>.
    /// <see cref="SaveFaultRule.EntityPath"/> must be omitted or <c>*</c> because the scenario is
    /// scoped to a target entity when started on a host. <see cref="SaveFaultRule.MaxTriggers"/>
    /// defaults to <c>1</c> when omitted.
    /// </summary>
    public FaultScenario AddRule(SaveFaultRule rule, string? stepName = null)
    {
        ArgumentNullException.ThrowIfNull(rule);
        FaultRuleValidation.Validate(rule);
        if (FaultRuleValidation.NormalizeEntityPath(rule.EntityPath) is not null)
        {
            throw new ArgumentException(
                "Fault scenario rules must not hardcode EntityPath; specify the target entity when starting the scenario.",
                nameof(rule));
        }

        if (rule.Probability <= 0)
        {
            throw new ArgumentException(
                "Fault scenario rules require Probability greater than 0 and at most 1.",
                nameof(rule));
        }

        int count = rule.MaxTriggers ?? 1;
        string? effectiveName = ValidateStepName(stepName ?? (string.IsNullOrEmpty(rule.Id) ? null : rule.Id));
        return Append(new FaultScenarioStep(
            FaultScenarioStepKind.InjectFault,
            rule.Operation,
            rule.Type,
            count,
            rule.Probability,
            rule.DelayMilliseconds,
            rule.ActiveFromUtc,
            rule.ActiveUntilUtc,
            effectiveName));
    }

    /// <summary>
    /// Appends an explicit pass-through expectation (for example, allowing a retry after prior
    /// faults) and returns a new immutable scenario.
    /// </summary>
    public FaultScenario Allow(FaultOperation operation, int count = 1, string? stepName = null)
    {
        if (!Enum.IsDefined(operation))
        {
            throw new ArgumentException("Operation is invalid.", nameof(operation));
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(count, 1);
        string? normalizedStepName = ValidateStepName(stepName);
        return Append(new FaultScenarioStep(
            FaultScenarioStepKind.Allow,
            operation,
            FaultType: null,
            ExpectedCount: count,
            Name: normalizedStepName));
    }

    public override string ToString() =>
        $"FaultScenario '{Name}' ({Steps.Count} {(Steps.Count == 1 ? "step" : "steps")})";

    private FaultScenario Append(FaultScenarioStep step)
    {
        var updated = new FaultScenarioStep[Steps.Count + 1];
        for (int index = 0; index < Steps.Count; index++)
        {
            updated[index] = Steps[index];
        }

        updated[^1] = step;
        return new FaultScenario(Name, updated);
    }

    private static string ValidateName(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        string trimmed = name.Trim();
        if (trimmed.Length > MaxNameLength || trimmed.Any(char.IsControl))
        {
            throw new ArgumentException(
                $"Scenario name must be between 1 and {MaxNameLength} non-control characters.",
                nameof(name));
        }

        return trimmed;
    }

    private static string? ValidateStepName(string? stepName)
    {
        if (stepName is null)
        {
            return null;
        }

        string trimmed = stepName.Trim();
        if (trimmed.Length == 0 || trimmed.Length > MaxNameLength || trimmed.Any(char.IsControl))
        {
            throw new ArgumentException(
                $"Step name must be null or between 1 and {MaxNameLength} non-control characters.",
                nameof(stepName));
        }

        return trimmed;
    }
}

/// <summary>One chronologically observed execution of a step in a <see cref="FaultScenario"/>.</summary>
public sealed record FaultScenarioTriggeredStep(
    int StepIndex,
    int Occurrence,
    DateTimeOffset TimestampUtc,
    FaultScenarioStep Step,
    FaultOperation Operation,
    string EntityPath,
    string? RuleId)
{
    /// <summary>Injected fault type, or <see langword="null"/> for an <see cref="FaultScenarioStepKind.Allow"/> step.</summary>
    public FaultType? InjectedFault => Step.FaultType;

    /// <summary>Whether this observation injected a synthetic fault.</summary>
    public bool WasFaultInjected => Step.Kind == FaultScenarioStepKind.InjectFault;

    public override string ToString()
    {
        string stepNumber = (StepIndex + 1).ToString(CultureInfo.InvariantCulture);
        string occurrence = Occurrence.ToString(CultureInfo.InvariantCulture);
        string expected = Step.ExpectedCount.ToString(CultureInfo.InvariantCulture);
        string operation = FaultRuleValidation.OperationLabel(Operation);
        if (!WasFaultInjected)
        {
            return $"Step {stepNumber} [{occurrence}/{expected}]: allow {operation} on '{EntityPath}'";
        }

        string fault = FaultRuleValidation.TypeLabel(Step.FaultType!.Value);
        string ruleSuffix = string.IsNullOrEmpty(RuleId) ? string.Empty : $" (rule '{RuleId}')";
        return $"Step {stepNumber} [{occurrence}/{expected}]: {operation} -> {fault} on '{EntityPath}'{ruleSuffix}";
    }
}

/// <summary>Unconsumed expectation remaining for one step in a <see cref="FaultScenario"/>.</summary>
public sealed record FaultScenarioRemainingStep(
    int StepIndex,
    FaultScenarioStep Step,
    int TriggeredCount,
    int RemainingCount)
{
    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"Step {StepIndex + 1}: {Step} ({TriggeredCount}/{Step.ExpectedCount} triggered, {RemainingCount} remaining)");
}

/// <summary>An operation observed on the target entity that did not match the pending scenario step.</summary>
public sealed record FaultScenarioUnexpectedOperation(
    DateTimeOffset TimestampUtc,
    FaultOperation Operation,
    string EntityPath,
    FaultScenarioUnexpectedReason Reason,
    int? ExpectedStepIndex,
    FaultScenarioStep? ExpectedStep,
    string Detail)
{
    public override string ToString() =>
        $"{FaultRuleValidation.OperationLabel(Operation)} on '{EntityPath}' ({Reason}): {Detail}";
}

/// <summary>
/// Immutable diagnostic snapshot of a <see cref="FaultScenarioRun"/>, reporting triggered steps,
/// remaining expectations, and unexpected operations on the target entity.
/// </summary>
public sealed record FaultScenarioReport(
    string ScenarioName,
    string TargetEntity,
    bool IsActive,
    bool IsCancelled,
    IReadOnlyList<FaultScenarioTriggeredStep> TriggeredSteps,
    IReadOnlyList<FaultScenarioRemainingStep> RemainingExpectations,
    IReadOnlyList<FaultScenarioUnexpectedOperation> UnexpectedOperations)
{
    /// <summary>Whether every scenario step reached its expected trigger count.</summary>
    public bool IsCompleted => RemainingExpectations.Count == 0;

    /// <summary>Whether any scenario expectations remain unconsumed.</summary>
    public bool HasUnconsumedSteps => RemainingExpectations.Count > 0;

    /// <summary>Whether any unexpected operations were observed on the target entity.</summary>
    public bool HasUnexpectedOperations => UnexpectedOperations.Count > 0;

    /// <summary>Formats a human-readable summary suitable for test failure output.</summary>
    public string FormatReport()
    {
        string status = (HasUnconsumedSteps, HasUnexpectedOperations, IsCancelled) switch
        {
            (_, _, true) => "was cancelled",
            (true, true, false) => "has unconsumed expectations and unexpected operations",
            (true, false, false) => "has unconsumed expectations",
            (false, true, false) => "completed with unexpected operations",
            (false, false, false) => "completed",
        };

        var builder = new StringBuilder();
        builder.Append(CultureInfo.InvariantCulture, $"Fault scenario '{ScenarioName}' on '{TargetEntity}' {status}.");

        builder.AppendLine();
        builder.Append(CultureInfo.InvariantCulture, $"  Triggered steps ({TriggeredSteps.Count}):");
        if (TriggeredSteps.Count == 0)
        {
            builder.Append(" none");
        }
        else
        {
            foreach (FaultScenarioTriggeredStep triggered in TriggeredSteps)
            {
                builder.AppendLine();
                builder.Append(CultureInfo.InvariantCulture, $"    - {triggered}");
            }
        }

        builder.AppendLine();
        builder.Append(CultureInfo.InvariantCulture, $"  Remaining expectations ({RemainingExpectations.Count}):");
        if (RemainingExpectations.Count == 0)
        {
            builder.Append(" none");
        }
        else
        {
            foreach (FaultScenarioRemainingStep remaining in RemainingExpectations)
            {
                builder.AppendLine();
                builder.Append(CultureInfo.InvariantCulture, $"    - {remaining}");
            }
        }

        builder.AppendLine();
        builder.Append(CultureInfo.InvariantCulture, $"  Unexpected operations ({UnexpectedOperations.Count}):");
        if (UnexpectedOperations.Count == 0)
        {
            builder.Append(" none");
        }
        else
        {
            foreach (FaultScenarioUnexpectedOperation unexpected in UnexpectedOperations)
            {
                builder.AppendLine();
                builder.Append(CultureInfo.InvariantCulture, $"    - {unexpected}");
            }
        }

        return builder.ToString();
    }

    public override string ToString() => FormatReport();
}

/// <summary>
/// Thrown when a <see cref="FaultScenarioRun"/> teardown verification fails due to unconsumed
/// expectations or disallowed unexpected operations.
/// </summary>
public sealed class FaultScenarioException : InvalidOperationException
{
    public FaultScenarioException(FaultScenarioReport report)
        : base(FormatRequiredReport(report))
    {
        Report = report;
    }

    public FaultScenarioException(FaultScenarioReport report, string message)
        : base(message)
    {
        ArgumentNullException.ThrowIfNull(report);
        Report = report;
    }

    /// <summary>Structured report detailing triggered steps, remaining expectations, and unexpected operations.</summary>
    public FaultScenarioReport Report { get; }

    private static string FormatRequiredReport(FaultScenarioReport report)
    {
        ArgumentNullException.ThrowIfNull(report);
        return report.FormatReport();
    }
}

/// <summary>
/// Active execution of a <see cref="FaultScenario"/> scoped to one host and target entity.
/// Disposing removes every fault rule and observer installed by the scenario.
/// </summary>
public sealed class FaultScenarioRun : IDisposable, IAsyncDisposable
{
    private readonly NativeFaultManager _faults;
    private readonly string _normalizedTargetEntity;
    private readonly string _runPrefix;
    private readonly Action _onReleased;
    private readonly bool _verifyOnDispose;
    private readonly bool _allowUnexpectedOperations;
    private readonly CancellationToken _cancellationToken;
    private readonly Lock _gate = new();
    private readonly List<string> _installedRuleIds = [];
    private readonly List<FaultScenarioTriggeredStep> _triggered = [];
    private readonly List<FaultScenarioUnexpectedOperation> _unexpected = [];
    private readonly IDisposable _observerRegistration;
    private readonly CancellationTokenRegistration _cancellationRegistration;

    private int _stepIndex;
    private int _currentStepTriggered;
    private string? _activeRuleId;
    private bool _active = true;
    private bool _cancelled;
    private int _deactivated;
    private int _disposed;

    internal FaultScenarioRun(
        NativeFaultManager faults,
        FaultScenario scenario,
        string targetEntity,
        string normalizedTargetEntity,
        Action onReleased,
        bool verifyOnDispose,
        bool allowUnexpectedOperations,
        CancellationToken cancellationToken)
    {
        _faults = faults;
        Scenario = scenario;
        TargetEntity = targetEntity;
        _normalizedTargetEntity = normalizedTargetEntity;
        _onReleased = onReleased;
        _verifyOnDispose = verifyOnDispose;
        _allowUnexpectedOperations = allowUnexpectedOperations;
        _cancellationToken = cancellationToken;
        _runPrefix = $"scn-{Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture)[..12]}";

        SaveFaultRule? initialRule;
        lock (_gate)
        {
            initialRule = PrepareActiveRuleLocked();
        }

        IDisposable? observerRegistration = null;
        try
        {
            observerRegistration = _faults.RegisterObserver(OnObservation, initialRule);
            if (cancellationToken.CanBeCanceled)
            {
                _cancellationRegistration = cancellationToken.Register(
                    static state => ((FaultScenarioRun)state!).Deactivate(fromCancellation: true),
                    this);
            }

            _observerRegistration = observerRegistration;
        }
        catch
        {
            observerRegistration?.Dispose();
            _faults.RemoveRules(_installedRuleIds);
            throw;
        }
    }

    /// <summary>The reusable scenario definition being executed.</summary>
    public FaultScenario Scenario { get; }

    /// <summary>The target queue, topic, or subscription path this run is scoped to.</summary>
    public string TargetEntity { get; }

    /// <summary>Whether this scenario run is still active on the host.</summary>
    public bool IsActive
    {
        get
        {
            lock (_gate)
            {
                return _active;
            }
        }
    }

    /// <summary>Whether every step in the scenario has reached its expected trigger count.</summary>
    public bool IsCompleted
    {
        get
        {
            lock (_gate)
            {
                return _stepIndex >= Scenario.Steps.Count;
            }
        }
    }

    /// <summary>Whether this scenario run was cleaned up due to cancellation.</summary>
    public bool IsCancelled
    {
        get
        {
            lock (_gate)
            {
                return _cancelled;
            }
        }
    }

    /// <summary>Returns an immutable snapshot of triggered steps, remaining expectations, and unexpected operations.</summary>
    public FaultScenarioReport GetReport()
    {
        lock (_gate)
        {
            var remaining = new List<FaultScenarioRemainingStep>();
            for (int index = _stepIndex; index < Scenario.Steps.Count; index++)
            {
                FaultScenarioStep step = Scenario.Steps[index];
                int triggered = index == _stepIndex ? _currentStepTriggered : 0;
                int left = step.ExpectedCount - triggered;
                if (left > 0)
                {
                    remaining.Add(new FaultScenarioRemainingStep(index, step, triggered, left));
                }
            }

            return new FaultScenarioReport(
                Scenario.Name,
                TargetEntity,
                _active,
                _cancelled,
                Array.AsReadOnly([.. _triggered]),
                Array.AsReadOnly([.. remaining]),
                Array.AsReadOnly([.. _unexpected]));
        }
    }

    /// <summary>
    /// Teardown check verifying that every scenario step was consumed (and optionally that no
    /// unexpected operations occurred on the target entity). Throws <see cref="FaultScenarioException"/>
    /// with a formatted failure report when verification fails.
    /// </summary>
    public FaultScenarioReport AssertCompleted(bool allowUnexpectedOperations = true)
    {
        FaultScenarioReport report = GetReport();
        if (report.HasUnconsumedSteps || (!allowUnexpectedOperations && report.HasUnexpectedOperations))
        {
            throw new FaultScenarioException(report);
        }

        return report;
    }

    /// <summary>
    /// Removes all fault rules and observers installed by this scenario run. When started with
    /// <c>verifyOnDispose: true</c> and not cancelled, runs the teardown check after cleanup.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _cancellationRegistration.Dispose();
        bool cancelled = _cancellationToken.IsCancellationRequested;
        Deactivate(fromCancellation: cancelled);
        if (_verifyOnDispose && !cancelled && !IsCancelled)
        {
            AssertCompleted(_allowUnexpectedOperations);
        }
    }

    /// <summary>Asynchronously disposes this scenario run.</summary>
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    private SaveFaultRule? OnObservation(NativeFaultObservation observation)
    {
        lock (_gate)
        {
            if (!_active || !NativeFaultManager.MatchesEntity(_normalizedTargetEntity, observation.EntityPath))
            {
                return null;
            }

            string observedEntity = string.IsNullOrWhiteSpace(observation.EntityPath)
                ? TargetEntity
                : observation.EntityPath;
            string operationLabel = FaultRuleValidation.OperationLabel(observation.Operation);

            if (_stepIndex >= Scenario.Steps.Count)
            {
                if (observation.Decision is { } extraDecision)
                {
                    _unexpected.Add(new FaultScenarioUnexpectedOperation(
                        observation.TimestampUtc,
                        observation.Operation,
                        observedEntity,
                        FaultScenarioUnexpectedReason.InterceptedByOtherRule,
                        ExpectedStepIndex: null,
                        ExpectedStep: null,
                        $"Operation '{operationLabel}' was intercepted by rule '{extraDecision.RuleId}' after all scenario expectations were consumed."));
                }
                else
                {
                    _unexpected.Add(new FaultScenarioUnexpectedOperation(
                        observation.TimestampUtc,
                        observation.Operation,
                        observedEntity,
                        FaultScenarioUnexpectedReason.AfterCompletion,
                        ExpectedStepIndex: null,
                        ExpectedStep: null,
                        $"Operation '{operationLabel}' occurred after all scenario expectations were consumed."));
                }

                return null;
            }

            FaultScenarioStep current = Scenario.Steps[_stepIndex];
            if (current.Kind == FaultScenarioStepKind.InjectFault)
            {
                if (observation.Decision is { } decision)
                {
                    if (string.Equals(decision.RuleId, _activeRuleId, StringComparison.OrdinalIgnoreCase))
                    {
                        _currentStepTriggered++;
                        _triggered.Add(new FaultScenarioTriggeredStep(
                            _stepIndex,
                            _currentStepTriggered,
                            observation.TimestampUtc,
                            current,
                            observation.Operation,
                            observedEntity,
                            decision.RuleId));
                        return AdvanceIfStepCompleteLocked();
                    }

                    _unexpected.Add(new FaultScenarioUnexpectedOperation(
                        observation.TimestampUtc,
                        observation.Operation,
                        observedEntity,
                        FaultScenarioUnexpectedReason.InterceptedByOtherRule,
                        _stepIndex,
                        current,
                        $"Operation '{operationLabel}' was intercepted by non-scenario rule '{decision.RuleId}' while waiting for step {_stepIndex + 1} ({current})."));
                    return null;
                }

                if (MatchesStepOperation(current, observation.Operation) &&
                    (current.Probability < 1.0 || !IsWithinTimeWindow(current, observation.TimestampUtc)))
                {
                    return null;
                }

                _unexpected.Add(new FaultScenarioUnexpectedOperation(
                    observation.TimestampUtc,
                    observation.Operation,
                    observedEntity,
                    FaultScenarioUnexpectedReason.StepMismatch,
                    _stepIndex,
                    current,
                    $"Operation '{operationLabel}' did not match pending step {_stepIndex + 1} ({current})."));
                return null;
            }

            if (observation.Decision is { } allowDecision)
            {
                _unexpected.Add(new FaultScenarioUnexpectedOperation(
                    observation.TimestampUtc,
                    observation.Operation,
                    observedEntity,
                    FaultScenarioUnexpectedReason.InterceptedByOtherRule,
                    _stepIndex,
                    current,
                    $"Operation '{operationLabel}' was intercepted by non-scenario rule '{allowDecision.RuleId}' while waiting for step {_stepIndex + 1} ({current})."));
                return null;
            }

            if (MatchesStepOperation(current, observation.Operation))
            {
                _currentStepTriggered++;
                _triggered.Add(new FaultScenarioTriggeredStep(
                    _stepIndex,
                    _currentStepTriggered,
                    observation.TimestampUtc,
                    current,
                    observation.Operation,
                    observedEntity,
                    RuleId: null));
                return AdvanceIfStepCompleteLocked();
            }

            _unexpected.Add(new FaultScenarioUnexpectedOperation(
                observation.TimestampUtc,
                observation.Operation,
                observedEntity,
                FaultScenarioUnexpectedReason.StepMismatch,
                _stepIndex,
                current,
                $"Operation '{operationLabel}' did not match pending step {_stepIndex + 1} ({current})."));
            return null;
        }
    }

    private SaveFaultRule? AdvanceIfStepCompleteLocked()
    {
        FaultScenarioStep current = Scenario.Steps[_stepIndex];
        if (_currentStepTriggered < current.ExpectedCount)
        {
            return null;
        }

        _stepIndex++;
        _currentStepTriggered = 0;
        _activeRuleId = null;
        return PrepareActiveRuleLocked();
    }

    private SaveFaultRule? PrepareActiveRuleLocked()
    {
        if (_stepIndex >= Scenario.Steps.Count)
        {
            return null;
        }

        FaultScenarioStep step = Scenario.Steps[_stepIndex];
        if (step.Kind != FaultScenarioStepKind.InjectFault)
        {
            return null;
        }

        string ruleId = string.Create(CultureInfo.InvariantCulture, $"{_runPrefix}-s{_stepIndex + 1}");
        _activeRuleId = ruleId;
        _installedRuleIds.Add(ruleId);
        return step.ToFaultRule(ruleId, _normalizedTargetEntity);
    }

    private void Deactivate(bool fromCancellation)
    {
        if (Interlocked.Exchange(ref _deactivated, 1) != 0)
        {
            return;
        }

        _observerRegistration.Dispose();

        string[] ruleIds;
        lock (_gate)
        {
            _active = false;
            if (fromCancellation)
            {
                _cancelled = true;
            }

            ruleIds = [.. _installedRuleIds];
        }

        _faults.RemoveRules(ruleIds);
        _onReleased();
    }

    private static bool MatchesStepOperation(FaultScenarioStep step, FaultOperation operation)
    {
        if (step.Operation != FaultOperation.Any && step.Operation != operation)
        {
            return false;
        }

        return step.FaultType is not { } faultType || NativeFaultManager.IsApplicable(faultType, operation);
    }

    private static bool IsWithinTimeWindow(FaultScenarioStep step, DateTimeOffset timestampUtc) =>
        (step.ActiveFromUtc is not { } from || timestampUtc >= from) &&
        (step.ActiveUntilUtc is not { } until || timestampUtc < until);
}
