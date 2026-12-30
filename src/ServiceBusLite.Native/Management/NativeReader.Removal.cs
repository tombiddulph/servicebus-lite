using ServiceBusLite.Broker;
using ServiceBusLite.Management;

namespace ServiceBusLite;

internal sealed partial class NativeReader : IMessageRemoval
{
    public IRemovalSession CreateRemovalSession() => new RemovalSession(this, clock);

    private sealed partial class RemovalSession(NativeReader reader, TimeProvider clock) : IRemovalSession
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

        public RedriveReview PreviewRedrive(RemovalSelection selection, CancellationToken cancellationToken)
        {
            if (selection?.Subqueue != Subqueue.DeadLetter)
            {
                throw Invalid();
            }

            Review? review = null;
            reader.WithBroker<object?>(() =>
            {
                lock (_gate)
                {
                    review = Freeze(selection) with { Recovery = reader.RecoveryTarget(selection.Entity) };
                }
                return null;
            }, cancellationToken);
            var recovery = review!.Recovery!;
            var items = new List<RedriveItem>();
            foreach (var id in review.Plan.Skipped)
            {
                items.Add(new(id, new Dictionary<string, int>(), "Unavailable"));
            }

            foreach (var id in review.Plan.Stale)
            {
                items.Add(new(id, new Dictionary<string, int>(), "Missing"));
            }

            foreach (var item in review.Plan.Candidates)
            {
                try
                {
                    var batch = reader.WithBroker(() => reader.PrepareRecovery(recovery, item), cancellationToken);
                    var copies = batch.Where(x => x.Message.PublishTopic is null)
                        .GroupBy(x => x.Queue.Name).ToDictionary(g => g.Key, g => g.Count());
                    if (copies.Count > 0)
                    {
                        recovery.Eligible.Add(item.Sequence, item);
                    }

                    items.Add(new(item.Sequence, copies, copies.Count == 0 ? "No matching subscription" : null));
                }
                catch (ManagementException ex) when (ex.Error == ManagementError.InvalidRequest)
                {
                    items.Add(new(item.Sequence, new Dictionary<string, int>(), "Cannot encode or route"));
                }
            }

            reader.WithBroker<object?>(() =>
            {
                lock (_gate)
                {
                    _pending = review;
                }
                return null;
            }, cancellationToken);
            return new(review.Id, review.Expiry, recovery.Destination, items);
        }

        public IReadOnlyList<RedriveResult> Redrive(ConfirmRemoval confirmation, CancellationToken cancellationToken,
            Action<RedriveResult>? progress = null)
        {
            Review? taken = null;
            reader.WithBroker<object?>(() =>
            {
                lock (_gate)
                {
                    taken = Take(confirmation, redrive: true);
                }
                return null;
            }, cancellationToken);
            var review = taken!;
            var recovery = review.Recovery!;
            var results = new List<RedriveResult>();
            if (progress is null && !cancellationToken.IsCancellationRequested && recovery.Eligible.Count > 1)
            {
                var eligibleItems = new List<RemovalPreview.Candidate>(recovery.Eligible.Count);
                foreach (var sequence in review.Plan.Eligible)
                {
                    if (recovery.Eligible.TryGetValue(sequence, out var item))
                    {
                        eligibleItems.Add(item);
                    }
                }

                if (eligibleItems.Count > 1)
                {
                    var batchOutcomes = reader.RecoverBatch(review.Entity, recovery, eligibleItems, cancellationToken);
                    foreach (var sequence in review.Plan.Skipped.Concat(review.Plan.Stale).Concat(review.Plan.Eligible))
                    {
                        results.Add(batchOutcomes.TryGetValue(sequence, out var result)
                            ? result
                            : new(sequence, RedriveOutcome.Skipped));
                    }

                    return results;
                }
            }

            var stop = false;
            foreach (var sequence in review.Plan.Skipped.Concat(review.Plan.Stale).Concat(review.Plan.Eligible))
            {
                RedriveResult result;
                if (!recovery.Eligible.TryGetValue(sequence, out var item))
                {
                    result = new(sequence, RedriveOutcome.Skipped);
                }
                else if (stop || cancellationToken.IsCancellationRequested)
                {
                    result = new(sequence, RedriveOutcome.Cancelled);
                }
                else
                {
                    result = reader.Recover(review.Entity, recovery, item, cancellationToken);
                }

                stop |= result.Outcome == RedriveOutcome.Unknown;
                results.Add(result);
                progress?.Invoke(result);
            }
            return results;
        }
    }
}
