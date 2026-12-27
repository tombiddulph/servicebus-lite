using System.Globalization;
using ServiceBusLite.Management;

namespace ServiceBusLite.Native.Clock;

/// <summary>
/// Thread-safe manual UTC clock for deterministic broker deadlines.
/// Relative timestamps (<see cref="TimeProvider.GetTimestamp"/>) and timers (<see cref="TimeProvider.CreateTimer"/>)
/// intentionally inherit <see cref="TimeProvider"/> defaults so transport, listener, receive-wait, and IPC
/// timeouts continue to run on elapsed real time.
/// </summary>
internal sealed class ManualBrokerClock(DateTimeOffset initialTime) : TimeProvider
{
    private readonly Lock _gate = new();
    private DateTimeOffset _now = initialTime.ToUniversalTime();

    public override DateTimeOffset GetUtcNow()
    {
        lock (_gate)
        {
            return _now;
        }
    }

    public DateTimeOffset Advance(TimeSpan elapsed)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(elapsed, TimeSpan.Zero);
        lock (_gate)
        {
            if (elapsed > DateTimeOffset.MaxValue - _now)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(elapsed),
                    "Advancing the broker clock by this duration would overflow DateTimeOffset.");
            }

            _now = _now.Add(elapsed);
            return _now;
        }
    }
}

/// <summary>Validated standalone manual clock startup configuration.</summary>
internal sealed record ManualClockOptions(DateTimeOffset InitialTime);

/// <summary>Parsed CLI arguments for standalone manual clock mode.</summary>
internal sealed record ManualClockCliArgs(bool Enabled, string? InitialTime);

/// <summary>Raised when standalone broker CLI flags are malformed or unknown.</summary>
internal sealed class ManualClockUsageException(string message) : Exception(message);

/// <summary>
/// Local management controller for an explicitly enabled manual broker clock.
/// Serializes forward-only clock jumps with broker deadline processing.
/// </summary>
internal sealed class NativeBrokerClockManager : IBrokerClockManager
{
    private readonly ManualBrokerClock _clock;
    private readonly Action _advanceBroker;
    private readonly Func<BrokerClockStatus> _snapshot;
    private readonly Lock _advanceGate = new();

    internal NativeBrokerClockManager(
        ManualBrokerClock clock,
        Action advanceBroker,
        Func<BrokerClockStatus>? snapshot = null
    )
    {
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(advanceBroker);
        _clock = clock;
        _advanceBroker = advanceBroker;
        _snapshot = snapshot ?? (() => new(BrokerClockMode.Manual, _clock.GetUtcNow()));
    }

    public BrokerClockStatus GetClock()
    {
        lock (_advanceGate)
        {
            return _snapshot();
        }
    }

    public BrokerClockStatus AdvanceToDeadline(DateTimeOffset target)
    {
        lock (_advanceGate)
        {
            var current = _snapshot();
            if (
                target != current.NextLock
                && target != current.NextScheduledActivation
                && target != current.NextExpiry
            )
            {
                throw new ManagementException(
                    ManagementError.StaleTarget,
                    "The selected deadline changed. Refresh and select it again."
                );
            }
            var elapsed = target - current.UtcNow;
            try
            {
                BrokerClockValidation.ValidateAdvance(elapsed);
            }
            catch (ArgumentOutOfRangeException)
            {
                throw new ManagementException(
                    ManagementError.InvalidRequest,
                    "The deadline must be in the future and within 365 days."
                );
            }
            _clock.Advance(elapsed);
            _advanceBroker();
            return _snapshot();
        }
    }

    public BrokerClockStatus Advance(TimeSpan elapsed)
    {
        BrokerClockValidation.ValidateAdvance(elapsed);
        lock (_advanceGate)
        {
            _clock.Advance(elapsed);
            _advanceBroker();
            return _snapshot();
        }
    }
}

/// <summary>Parses and validates opt-in standalone manual broker clock configuration.</summary>
internal static class ManualClockEnvironment
{
    public const string EnabledVariable = "SERVICEBUSLITE_MANUAL_CLOCK_ENABLED";
    public const string InitialTimeVariable = "SERVICEBUSLITE_MANUAL_CLOCK_INITIAL_TIME";
    public const string ManualClockArgument = "--manual-clock";
    public const string InitialTimeArgument = "--manual-clock-initial-time";

    internal static ManualClockCliArgs ParseArguments(ReadOnlySpan<string> args)
    {
        bool enabled = false;
        string? initialTime = null;
        for (int i = 0; i < args.Length; i++)
        {
            string arg = args[i];
            if (arg == ManualClockArgument)
            {
                enabled = true;
                continue;
            }

            if (arg == InitialTimeArgument)
            {
                if (i + 1 >= args.Length || string.IsNullOrWhiteSpace(args[i + 1]))
                {
                    throw new ManualClockUsageException($"{InitialTimeArgument} requires an ISO 8601 UTC timestamp.");
                }

                if (initialTime is not null)
                {
                    throw new ManualClockUsageException($"{InitialTimeArgument} may only be specified once.");
                }

                initialTime = args[++i];
                continue;
            }

            if (arg.StartsWith(InitialTimeArgument + "=", StringComparison.Ordinal))
            {
                string value = arg[(InitialTimeArgument.Length + 1)..];
                if (string.IsNullOrWhiteSpace(value))
                {
                    throw new ManualClockUsageException($"{InitialTimeArgument} requires an ISO 8601 UTC timestamp.");
                }

                if (initialTime is not null)
                {
                    throw new ManualClockUsageException($"{InitialTimeArgument} may only be specified once.");
                }

                initialTime = value;
                continue;
            }

            throw new ManualClockUsageException(
                $"Usage: ServiceBusLite.Native [{ManualClockArgument} [{InitialTimeArgument} <utc>]] | [--foundation-smoke | --listener-smoke]");
        }

        return new ManualClockCliArgs(enabled, initialTime);
    }

    internal static ManualClockOptions? Load(
        Func<string, string?> getEnvironment,
        ManualClockCliArgs cli,
        string? metadataPath,
        TimeProvider? systemClock = null)
    {
        ArgumentNullException.ThrowIfNull(getEnvironment);
        ArgumentNullException.ThrowIfNull(cli);

        bool? envEnabled = null;
        if (getEnvironment(EnabledVariable) is { } rawEnabled)
        {
            if (!bool.TryParse(rawEnabled, out bool parsedEnabled))
            {
                throw new InvalidOperationException($"Set {EnabledVariable} to true or false.");
            }

            envEnabled = parsedEnabled;
        }

        if (cli.Enabled && envEnabled == false)
        {
            throw new InvalidOperationException(
                $"Conflicting manual clock configuration: {ManualClockArgument} cannot be combined with {EnabledVariable}=false.");
        }

        bool enabled = cli.Enabled || envEnabled == true;
        string? envInitialTime = getEnvironment(InitialTimeVariable);
        if (cli.InitialTime is not null && envInitialTime is not null)
        {
            throw new InvalidOperationException(
                $"Set either {InitialTimeArgument} or {InitialTimeVariable}, not both.");
        }

        string? rawInitialTime = cli.InitialTime ?? envInitialTime;
        if (!enabled)
        {
            if (rawInitialTime is not null)
            {
                throw new InvalidOperationException(
                    $"{(cli.InitialTime is not null ? InitialTimeArgument : InitialTimeVariable)} requires {EnabledVariable}=true or {ManualClockArgument}.");
            }

            return null;
        }

        if (metadataPath is not null && !string.Equals(metadataPath, ":memory:", StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                "Manual broker clock mode is not supported with SQLite persistence (SERVICEBUSLITE_METADATA_PATH). " +
                "Unset SERVICEBUSLITE_METADATA_PATH to run in-memory, or disable manual clock mode.");
        }

        DateTimeOffset initialTime;
        if (rawInitialTime is not null)
        {
            if (string.IsNullOrWhiteSpace(rawInitialTime) ||
                !DateTimeOffset.TryParse(rawInitialTime.Trim(), CultureInfo.InvariantCulture,
                    DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out DateTimeOffset parsed))
            {
                throw new InvalidOperationException(
                    $"Manual clock initial time must be a valid ISO 8601 UTC timestamp (for example, 2026-12-26T00:00:00Z).");
            }

            DateTimeOffset utc = parsed.ToUniversalTime();
            if (utc <= DateTimeOffset.MinValue.AddDays(1) || utc > DateTimeOffset.MaxValue.AddDays(-366))
            {
                throw new InvalidOperationException("Manual clock initial time is outside the supported UTC range.");
            }

            initialTime = utc;
        }
        else
        {
            initialTime = (systemClock ?? TimeProvider.System).GetUtcNow();
        }

        return new ManualClockOptions(initialTime);
    }
}
