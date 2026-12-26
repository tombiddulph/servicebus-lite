using ServiceBusLite.Management;

namespace ServiceBusLite;

internal sealed partial class NativeReader : ISnapshotManager
{
    public Task<IReadOnlyList<SnapshotInfo>> ListSnapshotsAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return host.ListSnapshotsAsync(cancellationToken);
    }

    public Task<SnapshotInfo> SaveSnapshotAsync(SnapshotRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (request is null || !SnapshotRules.IsValidName(request.Name))
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Invalid snapshot name.");
        }

        return host.SaveSnapshotAsync(request.Name, cancellationToken);
    }

    public Task RestoreSnapshotAsync(RestoreSnapshotRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (request is null || !SnapshotRules.IsValidName(request.Name) || request.Confirmation != request.Name)
        {
            throw new ManagementException(ManagementError.InvalidRequest,
                "Type the exact snapshot name to confirm restore.");
        }

        return host.RestoreSnapshotAsync(request.Name, cancellationToken);
    }

    public Task DeleteSnapshotAsync(DeleteSnapshotRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (request is null || !SnapshotRules.IsValidName(request.Name))
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Invalid snapshot name.");
        }

        return host.DeleteSnapshotAsync(request.Name, cancellationToken);
    }
}
