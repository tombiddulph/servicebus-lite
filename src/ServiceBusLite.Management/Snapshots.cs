namespace ServiceBusLite.Management;

/// <summary>Summary of a named, process-local broker snapshot.</summary>
public sealed record SnapshotInfo(
    string Name,
    DateTimeOffset CreatedAtUtc,
    int QueueCount,
    int TopicCount,
    int SubscriptionCount,
    int MessageCount);

public sealed record SnapshotRequest(string Name);

/// <summary>Restoring replaces topology and messages. Confirmation must exactly match Name.</summary>
public sealed record RestoreSnapshotRequest(string Name, string Confirmation);

public sealed record DeleteSnapshotRequest(string Name);

/// <summary>Named snapshot and restore of broker topology, messages, session state and duplicate history.</summary>
public interface ISnapshotManager
{
    Task<IReadOnlyList<SnapshotInfo>> ListSnapshotsAsync(CancellationToken cancellationToken);

    Task<SnapshotInfo> SaveSnapshotAsync(SnapshotRequest request, CancellationToken cancellationToken);

    Task RestoreSnapshotAsync(RestoreSnapshotRequest request, CancellationToken cancellationToken);

    Task DeleteSnapshotAsync(DeleteSnapshotRequest request, CancellationToken cancellationToken);
}

/// <summary>Shared name and retention bounds for snapshot APIs and the Explorer UI.</summary>
public static class SnapshotRules
{
    public const int MaxNameLength = 64;
    public const int MaxSnapshots = 32;

    public static bool IsValidName(string? name)
    {
        if (name is not { Length: >= 1 and <= MaxNameLength })
        {
            return false;
        }

        foreach (var character in name)
        {
            if (!char.IsAsciiLetterOrDigit(character) && character is not ('-' or '_'))
            {
                return false;
            }
        }

        return true;
    }
}
