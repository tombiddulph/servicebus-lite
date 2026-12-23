using ServiceBusLite.Broker;
using ServiceBusLite.Management;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private sealed partial class ManagementReader : IRedrive
    {
        public Task<SendResult> RedriveAsync(RedriveRequest request, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (request?.Source is not { Entity.Kind: EntityKind.Queue or EntityKind.Subscription, SequenceNumber: > 0 } key ||
                request.Confirmation != key.Entity.Name || request.Replacement is not { ScheduledFor: null } replacement)
            {
                throw Invalid();
            }

            var target = request.Replacement?.Destination;
            using var operation = Telemetry.StartOperation("publish", deferTrace: true,
                targetKind: target?.Kind == EntityKind.Topic ? "topic" : "queue", targetIdentity: target?.Name);
            using var message = ManagementSend.Create(replacement);
            operation?.StartTrace(message);
            var result = WithBroker(() =>
            {
                var owner = Resolve(key.Entity);
                RequireReceive(owner);
                var path = key.Entity.Kind == EntityKind.Queue ? request.Confirmation
                    : $"{key.Entity.Topic}/Subscriptions/{request.Confirmation}";
                if (owner.Name != path)
                {
                    throw Invalid();
                }

                var source = key.Subqueue switch
                {
                    Subqueue.Main => owner,
                    Subqueue.DeadLetter => owner.DeadLetterQueue,
                    _ => throw Invalid()
                };

                var destination = replacement.Destination;
                var pending = Prepare(destination, message);

                cancellationToken.ThrowIfCancellationRequested();
                var (status, sequences) = Commit(() => source.Redrive(key.SequenceNumber, pending));
                return status switch
                {
                    RedriveStatus.Committed => new SendResult(message.Properties.MessageId,
                        destination.Kind == EntityKind.Queue && sequences.Length > 0 ? sequences[0] : null),
                    RedriveStatus.Conflict => throw new ManagementException(ManagementError.StaleTarget,
                        "Source message is no longer available. Refresh before moving it."),
                    RedriveStatus.NoMatch => throw new ManagementException(ManagementError.InvalidRequest,
                        "No subscription matched the replacement. The source was preserved."),
                    _ => throw new ManagementException(ManagementError.Unavailable, "This move cannot be committed atomically.")
                };
            }, cancellationToken);
            operation?.Succeed();
            return Task.FromResult(result);
        }
    }
}
