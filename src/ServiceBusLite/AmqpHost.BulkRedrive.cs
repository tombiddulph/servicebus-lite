using ServiceBusLite.Broker;
using ServiceBusLite.Management;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private sealed partial class ManagementReader
    {
        private sealed record Recovery(EntityId Destination, WeakReference<TopicRuntime>? Topic,
            Dictionary<long, RemovalPreview.Candidate> Eligible);

        private Recovery RecoveryTarget(EntityId source)
        {
            var queue = Resolve(source);
            var path = source.Topic is null ? source.Name : $"{source.Topic}/Subscriptions/{source.Name}";
            if (queue.Name != path)
            {
                throw Invalid();
            }

            if (source.Kind == EntityKind.Queue)
            {
                return new(source, null, []);
            }

            var topics = host._topics;
            if (!topics.TryGetValue(source.Topic!, out var topic) ||
                !ReferenceEquals(topic.Subscriptions.GetValueOrDefault(source.Name), queue))
            {
                throw new ManagementException(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");
            }
            if (topic.Configuration.Subscriptions.Sum(s => Math.Max(1, s.Rules.Count)) > 100)
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Batch recovery supports up to 100 routing rules.");
            }

            return new(new(EntityKind.Topic, source.Topic!, topic.Scheduled.InstanceId), new(topic), []);
        }

        private List<(MessageQueue Queue, Message Message, DateTimeOffset? ScheduledFor)> PrepareRecovery(
            Recovery recovery, RemovalPreview.Candidate item, Telemetry.Operation? operation = null)
        {
            if (!item.Identity.TryGetTarget(out var original) ||
                recovery.Topic is { } topic && (!topic.TryGetTarget(out var runtime) ||
                    !ReferenceEquals(runtime, host._topics.GetValueOrDefault(recovery.Destination.Name))))
            {
                throw new ManagementException(ManagementError.StaleTarget, "Delivery or routing changed.");
            }

            // Decode the stored send, before delivery annotations and DLQ properties were added.
            var bytes = original.Payload;
            Amqp.Message decoded;
            try { decoded = Amqp.Message.Decode(new Amqp.ByteBuffer(bytes, 0, bytes.Length, bytes.Length)); }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Cannot decode the stored message.");
            }
            using var message = decoded;
            message.MessageAnnotations?.Map.Remove(new Amqp.Types.Symbol("x-opt-scheduled-enqueue-time"));
            message.Properties?.ResetField(8); // absolute-expiry-time; the original TTL starts again.
            operation?.StartTrace(message);
            return Prepare(recovery.Destination, message);
        }

        private RedriveResult Recover(EntityId entity, Recovery recovery, RemovalPreview.Candidate item,
            CancellationToken cancellationToken)
        {
            var sequence = item.Sequence;
            try
            {
                return WithBroker(() =>
                {
                    var source = Resolve(entity, Subqueue.DeadLetter);
                    RequireReceive(source);
                    using var operation = Telemetry.StartOperation("publish", deferTrace: true,
                        targetKind: recovery.Destination.Kind == EntityKind.Topic ? "topic" : "queue",
                        targetIdentity: recovery.Destination.Name);
                    var batch = PrepareRecovery(recovery, item, operation);
                    var (status, numbers) = Commit(() => source.Redrive(sequence, batch, item));
                    if (status == RedriveStatus.Committed)
                    {
                        operation?.Succeed();
                    }

                    return status switch
                    {
                        RedriveStatus.Committed => new RedriveResult(sequence, RedriveOutcome.Committed,
                            recovery.Topic is null ? numbers[0] : null),
                        RedriveStatus.Conflict => new RedriveResult(sequence, RedriveOutcome.Skipped),
                        _ => new RedriveResult(sequence, RedriveOutcome.Failed)
                    };
                }, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return new(sequence, RedriveOutcome.Cancelled);
            }
            catch (ManagementException ex)
            {
                return new(sequence, ex.Error switch
                {
                    ManagementError.StaleTarget => RedriveOutcome.Skipped,
                    ManagementError.Uncertain => RedriveOutcome.Unknown,
                    _ => RedriveOutcome.Failed
                });
            }
        }

        private sealed partial class RemovalSession
        {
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
}
