using ServiceBusLite.Broker;
using ServiceBusLite.Management;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private sealed partial class ManagementReader : IMessageRemoval
    {
        public IRemovalSession CreateRemovalSession() => new RemovalSession(this);

        private sealed class RemovalSession(ManagementReader reader) : IRemovalSession
        {
            private (Guid Id, EntityId Entity, Subqueue Scope, DateTimeOffset Expiry, RemovalPreview Plan)? _pending;

            public RemovalReview Preview(RemovalSelection selection, CancellationToken cancellationToken) =>
                reader.WithBroker(cancellationToken, () =>
                {
                    _pending = null;
                    if (selection is not
                        {
                            Entity.Kind: EntityKind.Queue or EntityKind.Subscription,
                            SequenceNumbers.Count: > 0 and <= MessageQueue.MaxRemovalBatchSize
                        })
                        throw Invalid();
                    var queue = reader.Resolve(selection.Entity, selection.Subqueue);
                    RemovalPreview plan;
                    try { plan = queue.PreviewRemoval(selection.SequenceNumbers); }
                    catch (ArgumentException) { throw Invalid(); }
                    var id = Guid.NewGuid();
                    var expiry = DateTimeOffset.UtcNow.AddMinutes(2);
                    _pending = (id, selection.Entity, selection.Subqueue, expiry, plan);
                    return new RemovalReview(id, expiry, plan.Eligible, plan.Skipped, plan.Stale);
                });

            public RemovalOutcome Remove(ConfirmRemoval confirmation, CancellationToken cancellationToken) =>
                reader.WithBroker(cancellationToken, () =>
                {
                    if (confirmation is null || _pending is not { } pending || confirmation.ReviewId != pending.Id ||
                        pending.Entity != confirmation.Entity || pending.Scope != confirmation.Subqueue ||
                        pending.Expiry <= DateTimeOffset.UtcNow)
                        throw new ManagementException(ManagementError.StaleTarget, "Review the selection again.");
                    if (confirmation.Confirmation != pending.Entity.Name)
                        throw Invalid();
                    _pending = null;
                    var queue = reader.Resolve(pending.Entity, pending.Scope);
                    var result = Commit(() => queue.RemoveAvailable(pending.Plan, cancellationToken));
                    return new RemovalOutcome(result.Removed, result.Skipped, result.Stale);
                });
        }
    }
}
