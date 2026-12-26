namespace ServiceBusLite.Management;

/// <summary>Clock mode used by the broker for message and entity deadlines.</summary>
public enum BrokerClockMode
{
    System,
    Manual
}

/// <summary>Snapshot of the broker's current clock mode and UTC time.</summary>
public sealed record BrokerClockStatus(
    BrokerClockMode Mode,
    DateTimeOffset UtcNow);

/// <summary>Request to advance a manual broker clock forward by a bounded positive duration.</summary>
public sealed record AdvanceBrokerClockRequest(TimeSpan Elapsed);

/// <summary>Local management contract for opt-in manual broker clock control.</summary>
public interface IBrokerClockManager
{
    BrokerClockStatus GetClock();
    BrokerClockStatus Advance(TimeSpan elapsed);
}

/// <summary>Shared validation bounds for manual broker clock advances.</summary>
public static class BrokerClockValidation
{
    /// <summary>Maximum single forward advance (365 days) to prevent runaway jumps or overflow.</summary>
    public static readonly TimeSpan MaxSingleAdvance = TimeSpan.FromDays(365);

    public static void ValidateAdvance(TimeSpan elapsed)
    {
        if (elapsed <= TimeSpan.Zero || elapsed > MaxSingleAdvance)
        {
            throw new ArgumentOutOfRangeException(
                nameof(elapsed),
                $"Advance duration must be greater than zero and at most {MaxSingleAdvance.TotalDays:0} days.");
        }
    }

    public static string ModeLabel(BrokerClockMode mode) => mode switch
    {
        BrokerClockMode.Manual => "manual",
        _ => "system"
    };
}
