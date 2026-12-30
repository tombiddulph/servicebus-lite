using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private readonly Lock _snapshotGate = new();
    private readonly Dictionary<string, BrokerStateSnapshot> _snapshotEntries = [with(StringComparer.Ordinal)];

    internal Task<IReadOnlyList<SnapshotInfo>> ListSnapshotsAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_snapshotGate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            IReadOnlyList<SnapshotInfo> items =
                [.. _snapshotEntries.Values.Select(entry => entry.Info).OrderBy(item => item.Name, StringComparer.Ordinal)];
            return Task.FromResult(items);
        }
    }

    internal Task<SnapshotInfo> SaveSnapshotAsync(string name, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ValidateSnapshotName(name);
        lock (_snapshotGate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!_snapshotEntries.ContainsKey(name) && _snapshotEntries.Count >= SnapshotRules.MaxSnapshots)
            {
                throw new ManagementException(ManagementError.InvalidRequest,
                    $"The snapshot limit ({SnapshotRules.MaxSnapshots}) has been reached.");
            }

            var state = CaptureBrokerState(name);
            _snapshotEntries[name] = state;
            return Task.FromResult(state.Info);
        }
    }

    internal Task RestoreSnapshotAsync(string name, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ValidateSnapshotName(name);
        lock (_snapshotGate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!_snapshotEntries.TryGetValue(name, out var state))
            {
                throw new ManagementException(ManagementError.NotFound, "Snapshot was not found.");
            }

            RestoreBrokerState(state);
        }

        return Task.CompletedTask;
    }

    internal Task DeleteSnapshotAsync(string name, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ValidateSnapshotName(name);
        lock (_snapshotGate)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!_snapshotEntries.Remove(name))
            {
                throw new ManagementException(ManagementError.NotFound, "Snapshot was not found.");
            }
        }

        return Task.CompletedTask;
    }

    private static void ValidateSnapshotName(string name)
    {
        if (!SnapshotRules.IsValidName(name))
        {
            throw new ManagementException(ManagementError.InvalidRequest,
                $"Snapshot names must be 1 to {SnapshotRules.MaxNameLength} ASCII letters, digits, hyphens, or underscores.");
        }
    }

    private BrokerStateSnapshot CaptureBrokerState(string name)
    {
        var createdAt = _clock.GetUtcNow();
        return _transactions.WithExclusiveLock(() => Store.WithMetadataLock(() =>
        {
            lock (Store.QueueSync)
            {
                using var publishers = Routing.AcquirePublisherLocks();
                var roots = _queues.GetLiveRootQueues();
                using var scope = MessageQueue.AcquireLocks(roots);
                return _queues.WithStorageExclusive(() =>
                {
                    var metadata = Store.CaptureSnapshot();
                    var states = new Dictionary<string, MessageQueueSnapshot>(StringComparer.OrdinalIgnoreCase);
                    foreach (var root in roots)
                    {
                        CaptureQueueFamily(root, states);
                    }

                    return new BrokerStateSnapshot(name, createdAt, metadata, states);
                });
            }
        }));
    }

    private static void CaptureQueueFamily(MessageQueue root, Dictionary<string, MessageQueueSnapshot> states)
    {
        states[root.StorageKey] = root.CaptureSnapshot();
        var deadLetter = root.DeadLetterQueue;
        states[deadLetter.StorageKey] = deadLetter.CaptureSnapshot();
    }

    private void RestoreBrokerState(BrokerStateSnapshot snapshot)
    {
        _transactions.WithExclusiveLock(() => Store.WithMetadataLock(() =>
        {
            lock (Store.QueueSync)
            {
                string[] deletedEntityNames;
                using (Routing.AcquirePublisherLocks())
                {
                    var roots = _queues.GetLiveRootQueues();
                    using var scope = MessageQueue.AcquireLocks(roots);
                    // Keep the live runtime intact and writers paused until the replacement commits.
                    _queues.WithStorageExclusive(() =>
                    {
                        Store.RestoreSnapshot(snapshot.Metadata, snapshot.Queues);
                        // Late link callbacks can write activity without taking a queue lock.
                        // Retire the old generation's writers before releasing the storage gate.
                        foreach (var root in roots)
                        {
                            root.ActivityWriter = null;
                        }
                        return true;
                    });

                    _transactions.RollbackAllLocked();
                    _sessions.InvalidateForRestore();
                    deletedEntityNames = _queues.DisposeRuntimeForRestore(roots);
                }

                // Invoke Registry.Delete after releasing MessageQueue._sync and Publisher.SyncRoot
                // so link-close callbacks cannot invert lock order or write stale activity.
                for (int i = 0; i < deletedEntityNames.Length; i++)
                {
                    Registry.Delete(deletedEntityNames[i]);
                }

                _queues.RebuildRuntimeAfterRestore(snapshot.Queues);
            }

            return true;
        }));
    }
}
