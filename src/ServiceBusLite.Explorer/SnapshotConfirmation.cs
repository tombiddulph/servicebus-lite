using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

/// <summary>Restoring a snapshot requires typing its exact name, matching Explorer's destructive confirmations.</summary>
public static class SnapshotConfirmation
{
    public static bool Matches(string? snapshotName, string? typedConfirmation) =>
        SnapshotRules.IsValidName(snapshotName) && string.Equals(snapshotName, typedConfirmation, StringComparison.Ordinal);
}
