using System.Globalization;
using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

internal static class ReceiverDisplay
{
    public static bool IsPaused(MessageCounts? counts, EntitySummary? entity = null)
    {
        var status = counts?.Status ?? entity?.Settings?.Status;
        if (WaitingEntitiesOperations.IsPausedStatus(status))
        {
            return true;
        }

        return entity is { Id.Kind: not EntityKind.Topic, CanReceive: false };
    }

    public static bool RequiresSession(MessageCounts? counts, EntitySummary? entity = null) =>
        counts?.RequiresSession ?? entity?.RequiresSession ?? false;

    public static string? StatusLabel(MessageCounts? counts, EntitySummary? entity = null) =>
        counts?.Status ?? entity?.Settings?.Status;

    public static bool IsWaitingWithoutReceivers(EntitySummary entity, MessageCounts counts) =>
        entity.Id.Kind != EntityKind.Topic &&
        counts.Active > 0 &&
        counts.AttachedReceivers == 0;

    public static string FormatReceivers(MessageCounts counts, EntitySummary? entity = null)
    {
        if (counts.AttachedReceivers is not { } total)
        {
            return "—";
        }

        var paused = IsPaused(counts, entity);
        var sessionEnabled = RequiresSession(counts, entity);
        var sessionCount = counts.SessionReceivers ?? 0;

        if (paused)
        {
            var status = StatusLabel(counts, entity) ?? "ReceiveDisabled";
            return total == 0 ? $"0 (paused: {status})" : $"{total} (paused: {status})";
        }

        if (sessionCount > 0)
        {
            var regular = total - sessionCount;
            if (regular <= 0)
            {
                return sessionCount == 1 ? "1 session" : $"{sessionCount} sessions";
            }

            return $"{total} ({sessionCount} session)";
        }

        if (sessionEnabled)
        {
            return $"{total} (session-enabled)";
        }

        return total.ToString(CultureInfo.InvariantCulture);
    }

    public static string FormatCredit(MessageCounts counts)
    {
        if (counts.AvailableCredit is not { } credit)
        {
            return "—";
        }

        if (counts.AttachedReceivers is 0)
        {
            return "—";
        }

        return credit.ToString(CultureInfo.InvariantCulture);
    }

    public static string FormatAge(DateTimeOffset observedAt, DateTimeOffset? oldestActiveEnqueuedAt)
    {
        if (oldestActiveEnqueuedAt is not { } oldest)
        {
            return "—";
        }

        var age = observedAt - oldest;
        if (age < TimeSpan.Zero)
        {
            age = TimeSpan.Zero;
        }

        if (age < TimeSpan.FromSeconds(1))
        {
            return "<1s";
        }

        if (age < TimeSpan.FromMinutes(1))
        {
            return $"{(int)age.TotalSeconds}s";
        }

        if (age < TimeSpan.FromHours(1))
        {
            return $"{age.Minutes}m {age.Seconds}s";
        }

        if (age < TimeSpan.FromDays(1))
        {
            return $"{age.Hours}h {age.Minutes}m";
        }

        return $"{(int)age.TotalDays}d {age.Hours}h";
    }

    public static string FormatUtcTitle(DateTimeOffset? value) =>
        value is { } timestamp
            ? timestamp.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss 'UTC'", CultureInfo.InvariantCulture)
            : string.Empty;

    public static string FormatWaitingBadge(EntitySummary entity, MessageCounts counts)
    {
        var parts = new List<string>
        {
            $"{counts.Active} active",
            "no attached receivers"
        };
        if (counts.OldestActiveEnqueuedAt is not null)
        {
            parts.Add($"oldest {FormatAge(counts.ObservedAt, counts.OldestActiveEnqueuedAt)}");
        }

        if (IsPaused(counts, entity))
        {
            parts.Add($"paused ({StatusLabel(counts, entity) ?? "ReceiveDisabled"})");
        }
        else if (RequiresSession(counts, entity))
        {
            parts.Add("session-enabled");
        }

        return string.Join(" · ", parts);
    }

    public static TimeSpan? OldestActiveAge(MessageCounts? counts) =>
        counts?.OldestActiveEnqueuedAt is { } oldest
            ? (counts.ObservedAt - oldest is { } age && age > TimeSpan.Zero ? age : TimeSpan.Zero)
            : null;
}
