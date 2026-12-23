using ServiceBusLite.Broker;
using ServiceBusLite.Management;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private sealed partial class ManagementReader : IMessageRemoval
    {
        public IRemovalSession CreateRemovalSession() => new RemovalSession(this, host._timeProvider);

        private sealed partial class RemovalSession(ManagementReader reader, TimeProvider clock) : IRemovalSession
        {
            private sealed record Review(Guid Id, EntityId Entity, Subqueue Scope, DateTimeOffset Expiry,
                RemovalPreview Plan, Recovery? Recovery = null);

            private readonly Lock _gate = new();
            private Review? _pending;

            public RemovalReview Preview(RemovalSelection selection, CancellationToken cancellationToken) =>
                reader.WithBroker(() =>
                {
                    lock (_gate)
                    {
                        var review = _pending = Freeze(selection);
                        var plan = review.Plan;
                        return new RemovalReview(review.Id, review.Expiry, plan.Eligible, plan.Skipped, plan.Stale);
                    }
                }, cancellationToken);

            private Review Freeze(RemovalSelection selection)
            {
                _pending = null;
                if (selection is not
                    {
                        Entity.Kind: EntityKind.Queue or EntityKind.Subscription,
                        SequenceNumbers.Count: > 0 and <= MessageQueue.MaxRemovalBatchSize
                    })
                {
                    throw Invalid();
                }

                var queue = reader.Resolve(selection.Entity, selection.Subqueue);
                RemovalPreview plan;
                try { plan = queue.PreviewRemoval(selection.SequenceNumbers); }
                catch (ArgumentException) { throw Invalid(); }
                return new(Guid.NewGuid(), selection.Entity, selection.Subqueue, clock.GetUtcNow().AddMinutes(2), plan);
            }

            private Review Take(ConfirmRemoval confirmation, bool redrive)
            {
                if (confirmation is null || _pending is not { } pending || confirmation.ReviewId != pending.Id ||
                    pending.Entity != confirmation.Entity || pending.Scope != confirmation.Subqueue ||
                    (pending.Recovery is not null) != redrive || pending.Expiry <= clock.GetUtcNow())
                {
                    throw new ManagementException(ManagementError.StaleTarget, "Review the selection again.");
                }

                if (confirmation.Confirmation != pending.Entity.Name)
                {
                    throw Invalid();
                }

                _pending = null;
                return pending;
            }

            public RemovalOutcome Remove(ConfirmRemoval confirmation, CancellationToken cancellationToken) =>
                reader.WithBroker(() =>
                {
                    lock (_gate)
                    {
                        var pending = Take(confirmation, redrive: false);
                        var queue = reader.Resolve(pending.Entity, pending.Scope);
                        RequireReceive(queue);
                        using var queueScope = reader.LockQueue(queue);
                        var result = Commit(() => queue.RemoveAvailable(pending.Plan, cancellationToken));
                        return new RemovalOutcome(result.Removed, result.Skipped, result.Stale);
                    }
                }, cancellationToken);
        }
    }
}
