using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Routing;

internal sealed partial class NativeRouting
{
    private ReloadScope? _reload;

    internal ReloadScope? ActiveReload => _reload;

    // The caller holds the metadata and topology gates. Take publisher locks before
    // queue locks, as in Publish/UpdateTopic. Old and new routes can span the entire
    // namespace. Only checkpoint messages reachable from an actual backlog.
    internal sealed class ReloadScope : IDisposable
    {
        private readonly NativeRouting _routing;
        private readonly Dictionary<string, NativeTopicRuntime> _previous;
        private readonly List<Lock> _publishers = [];
        private readonly QueueLockScope _queues;
        private readonly HashSet<Guid> _lockedQueueIds = [];
        private readonly List<Lock> _addedQueues = [];
        private QueueLockScope? _drainExtraQueues;
        private readonly List<MessageQueue> _backlogs = [];
        private readonly List<MessageQueue.TransactionCheckpoint> _checkpoints = [];
        private bool _committed;
        private DiagnosticBatch? _diagnostics;
        private List<NativeEntityChange>? _changes;
        internal Action? Reschedule { get; set; }
        internal List<Action> Undo { get; } = [];
        internal List<MessageQueue> RemovedSubscriptions { get; } = [];
        internal SqliteQueueStore? Storage => _routing._sharedStorage;

        internal ReloadScope(NativeRouting routing)
        {
            _routing = routing;
            _previous = routing._topics;
            try
            {
                foreach (var topic in _previous.Values.OrderBy(topic => topic.Name, StringComparer.OrdinalIgnoreCase))
                {
                    LockPublisher(topic.Publisher);
                }

                _queues = MessageQueue.AcquireLocks(
                    routing._registry.Snapshot().Select(b => b.RootQueue)
                );
                routing._registry.BeginReload();
                routing._reload = this;
            }
            catch
            {
                _queues?.Dispose();
                ReleasePublishers();
                throw;
            }
        }

        internal void LockPublisher(NativeTopicPublisher publisher)
        {
            publisher.SyncRoot.Enter();
            _publishers.Add(publisher.SyncRoot);
        }

        internal void LockQueue(MessageQueue queue)
        {
            if (_queues.Contains(queue) || !_lockedQueueIds.Add(queue.LockId))
            {
                return;
            }

            queue.SyncRoot.Enter();
            _addedQueues.Add(queue.SyncRoot);
        }

        internal void StageOptions(MessageQueue queue, QueueOptions options)
        {
            var previous = queue.Options;
            var activity = queue.LastActivityUtc;
            var writer = queue.ActivityWriter;
            Undo.Add(() =>
            {
                queue.UpdateOptions(previous);
                queue.ActivityWriter = writer;
                queue.SeedLastActivity(activity);
            });
            queue.UpdateOptions(options);
            if (
                !string.IsNullOrEmpty(options.ForwardTo)
                && !string.Equals(
                    previous.ForwardTo,
                    options.ForwardTo,
                    StringComparison.OrdinalIgnoreCase
                )
                && queue.MetricDepth().Main != 0
            )
            {
                _backlogs.Add(queue);
            }
        }

        internal void DrainBacklogs()
        {
            if (_backlogs.Count == 0)
            {
                return;
            }

            var unlocked = new List<MessageQueue>();
            foreach (var binding in _routing._registry.Snapshot())
            {
                var root = binding.RootQueue;
                if (!_queues.Contains(root) && !_lockedQueueIds.Contains(root.LockId))
                {
                    unlocked.Add(root);
                }
            }

            if (unlocked.Count > 0)
            {
                _drainExtraQueues = MessageQueue.AcquireLocks(unlocked);
            }

            var closure = _routing.CollectForwardingClosure(
                _backlogs.Select(q => (q, (QueueOptions?)null))
            );
            // Expiring a source lock can move a delivery to its local DLQ.
            // Forwarded dead letters are already covered by the routing closure.
            var families = new HashSet<MessageQueue>();
            foreach (var source in _backlogs)
            {
                if (source.MetricDepth().States.Locked != 0)
                {
                    source.CollectTransactionTargets(families);
                }
            }
            closure.UnionWith(families);
            foreach (var queue in closure)
            {
                var checkpoint = queue.CaptureTransactionCheckpoint();
                _checkpoints.Add(checkpoint);
                var activity = queue.LastActivityUtc;
                Undo.Add(() =>
                {
                    queue.RestoreTransactionCheckpoint(checkpoint);
                    queue.SeedLastActivity(activity);
                });
            }

            _diagnostics = DiagnosticBatch.Capture(MoveBacklogs);
        }

        private void MoveBacklogs()
        {
            foreach (var queue in _backlogs)
            {
                // Restored session deliveries have an expired lock until first use.
                // Reconcile them inside the checkpoint, diagnostic and SQLite scopes.
                if (queue.MetricDepth().States.Locked != 0)
                {
                    queue.PrepareTransaction();
                }
                if (queue.MetricDepth().States.Locked != 0)
                {
                    throw new InvalidOperationException(
                        $"Cannot forward the backlog of '{queue.Name}' while messages are locked."
                    );
                }

                // DrainForwarding is best effort for startup/admin updates. A reload
                // must also reject a blocked route after a successful prefix.
                int expected = queue.MetricDepth().Main;
                if (queue.DrainForwarding() != expected)
                {
                    throw new InvalidOperationException(
                        $"The forwarding target could not accept the entire backlog of '{queue.Name}'."
                    );
                }
            }
        }

        internal void Commit()
        {
            _committed = true;
            foreach (var queue in RemovedSubscriptions)
            {
                _routing.DeleteSubscriptionQueue(queue);
            }
        }

        public void Dispose()
        {
            _routing._reload = null;
            try
            {
                if (_committed)
                {
                    // Install history and trace steps before any receiver can
                    // record delivery of the moved messages. Sinks run later.
                    _diagnostics?.Publish();
                }
                else
                {
                    for (int i = Undo.Count - 1; i >= 0; i--)
                    {
                        Undo[i]();
                    }

                    foreach (var topic in _routing._topics.Values)
                    {
                        if (!_previous.TryGetValue(topic.Name, out var original))
                        {
                            _routing.RemoveRuntime(topic, static () => true);
                            continue;
                        }

                        foreach (var pair in topic.Subscriptions)
                        {
                            if (!original.Subscriptions.ContainsKey(pair.Key))
                            {
                                _routing.DeleteSubscriptionQueue(pair.Value);
                            }
                        }
                    }

                    _routing._topics = _previous;
                    _routing._registry.RoutingVersion.Bump();
                }
            }
            finally
            {
                for (int i = _checkpoints.Count - 1; i >= 0; i--)
                {
                    _checkpoints[i].Dispose();
                }

                _changes = _routing._registry.EndReload();
                _drainExtraQueues?.Dispose();
                ReleaseAddedQueues();
                _queues.Dispose();
                ReleasePublishers();
                if (_committed)
                {
                    Reschedule?.Invoke();
                }
            }
        }

        // Synchronous observers can call back into the broker. Run them after
        // releasing the metadata, topology, publisher, queue and registry locks.
        internal void Publish()
        {
            _diagnostics?.NotifyObservers();
            _routing._registry.PublishReload(_changes!);
        }

        private void ReleaseAddedQueues()
        {
            for (int i = _addedQueues.Count - 1; i >= 0; i--)
            {
                _addedQueues[i].Exit();
            }
        }

        private void ReleasePublishers()
        {
            for (int i = _publishers.Count - 1; i >= 0; i--)
            {
                _publishers[i].Exit();
            }
        }
    }
}
