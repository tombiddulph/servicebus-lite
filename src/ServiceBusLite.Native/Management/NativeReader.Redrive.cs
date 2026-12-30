using ServiceBusLite.Broker;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Routing;

namespace ServiceBusLite;

internal sealed partial class NativeReader
{
    private sealed record Recovery(EntityId Destination, WeakReference<NativeTopicRuntime>? Topic,
        Dictionary<long, RemovalPreview.Candidate> Eligible);

    public Task<SendResult> RedriveAsync(RedriveRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (request?.Source is not { Entity.Kind: EntityKind.Queue or EntityKind.Subscription, SequenceNumber: > 0 } key ||
            request.Confirmation != key.Entity.Name || request.Replacement is not { ScheduledFor: null } replacement)
        {
            throw Invalid();
        }

        var target = replacement.Destination;
        using var operation = NativeTelemetry.StartOperation("publish", deferTrace: true,
            targetKind: target?.Kind == EntityKind.Topic ? "topic" : "queue", targetIdentity: target?.Name);
        var message = EnsureMessageId(ManagementSend.Create(replacement));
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
            var pending = Prepare(destination, message, scheduledFor: null);

            cancellationToken.ThrowIfCancellationRequested();
            var (status, sequences) = Commit(() => source.Redrive(key.SequenceNumber, pending));
            return status switch
            {
                RedriveStatus.Committed => new SendResult(message.MessageId!,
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

        if (!host.Routing.TryGetTopic(source.Topic!, out var topic) ||
            !ReferenceEquals(topic.Subscriptions.GetValueOrDefault(source.Name), queue))
        {
            throw new ManagementException(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");
        }
        if (topic.Configuration.Subscriptions.Sum(subscription => Math.Max(1, subscription.Rules.Count)) > 100)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Batch recovery supports up to 100 routing rules.");
        }

        return new(new(EntityKind.Topic, source.Topic!, topic.Scheduled.InstanceId), new(topic), []);
    }

    private List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> PrepareRecovery(
        Recovery recovery, RemovalPreview.Candidate item, NativeOperation? operation = null)
    {
        if (!item.Identity.TryGetTarget(out var original) ||
            recovery.Topic is { } topic && (!topic.TryGetTarget(out var runtime) ||
                !host.Routing.TryGetTopic(recovery.Destination.Name, out var current) ||
                !ReferenceEquals(runtime, current)))
        {
            throw new ManagementException(ManagementError.StaleTarget, "Delivery or routing changed.");
        }

        // Decode the stored send, before delivery annotations and DLQ properties were added.
        Broker.Message message;
        try
        {
            message = DecodeRecoveredMessage(original.PayloadMemory);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Cannot decode the stored message.");
        }

        operation?.StartTrace(message);
        return Prepare(recovery.Destination, message, scheduledFor: null);
    }

    private static Broker.Message DecodeRecoveredMessage(ReadOnlyMemory<byte> bytes)
    {
        AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(bytes);
        AmqpAnnotationCollection? annotations = null;
        if (envelope.MessageAnnotations is { } existingAnnotations)
        {
            annotations = new AmqpAnnotationCollection(existingAnnotations.Entries.Where(entry =>
                !string.Equals(AmqpAnnotationCollection.FormatKey(entry.Key),
                    NativeTopicPublisher.ScheduledEnqueueTimeKey, StringComparison.Ordinal)));
        }

        AmqpProperties? original = envelope.Properties;
        var properties = new AmqpProperties
        {
            MessageId = original?.MessageId ?? Guid.NewGuid().ToString("N"),
            UserId = original?.UserId,
            To = original?.To,
            Subject = original?.Subject,
            ReplyTo = original?.ReplyTo,
            CorrelationId = original?.CorrelationId,
            ContentType = original?.ContentType,
            ContentEncoding = original?.ContentEncoding,
            AbsoluteExpiryTime = null,
            CreationTime = original?.CreationTime,
            GroupId = original?.GroupId,
            GroupSequence = original?.GroupSequence,
            ReplyToGroupId = original?.ReplyToGroupId,
            FieldMask = ((original?.FieldMask ?? 0) & ~(1u << 8)) | (original?.MessageId is null ? 1u : 0u)
        };
        AmqpBody body = envelope.Body.Kind switch
        {
            AmqpBodyKind.Data => AmqpBody.FromData(envelope.Body.DataSections),
            AmqpBodyKind.AmqpSequence => AmqpBody.FromSequence(envelope.Body.Sequences),
            AmqpBodyKind.AmqpValue => AmqpBody.FromValue(envelope.Body.Value),
            _ => AmqpBody.None
        };
        var content = new AmqpMessageContent
        {
            Header = envelope.Header,
            DeliveryAnnotations = envelope.DeliveryAnnotations,
            MessageAnnotations = annotations,
            Properties = properties,
            ApplicationProperties = envelope.ApplicationProperties,
            Body = body,
            Footer = envelope.Footer
        };
        return AmqpMessageCodec.DecodeSingle(AmqpMessageCodec.Encode(content));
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
                using var operation = NativeTelemetry.StartOperation("publish", deferTrace: true,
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

    private Dictionary<long, RedriveResult> RecoverBatch(
        EntityId entity,
        Recovery recovery,
        IReadOnlyList<RemovalPreview.Candidate> items,
        CancellationToken cancellationToken)
    {
        var outcomes = new Dictionary<long, RedriveResult>(items.Count);
        if (items.Count == 0)
        {
            return outcomes;
        }

        try
        {
            WithBroker<object?>(() =>
            {
                var source = Resolve(entity, Subqueue.DeadLetter);
                RequireReceive(source);

                var prepared = new List<(RemovalPreview.Candidate Candidate, IReadOnlyList<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)> Batch)>(items.Count);
                var operations = new List<NativeOperation?>(items.Count);
                try
                {
                    foreach (var item in items)
                    {
                        if (cancellationToken.IsCancellationRequested)
                        {
                            outcomes[item.Sequence] = new(item.Sequence, RedriveOutcome.Cancelled);
                            continue;
                        }

                        var operation = NativeTelemetry.StartOperation("publish", deferTrace: true,
                            targetKind: recovery.Destination.Kind == EntityKind.Topic ? "topic" : "queue",
                            targetIdentity: recovery.Destination.Name);
                        try
                        {
                            var batch = PrepareRecovery(recovery, item, operation);
                            prepared.Add((item, batch));
                            operations.Add(operation);
                        }
                        catch (ManagementException ex)
                        {
                            operation?.Dispose();
                            outcomes[item.Sequence] = new(item.Sequence, ex.Error switch
                            {
                                ManagementError.StaleTarget => RedriveOutcome.Skipped,
                                ManagementError.Uncertain => RedriveOutcome.Unknown,
                                _ => RedriveOutcome.Failed
                            });
                        }
                    }

                    if (prepared.Count > 0)
                    {
                        var batchResults = source.RedriveBatch(prepared);
                        for (var i = 0; i < batchResults.Length; i++)
                        {
                            var sequence = prepared[i].Candidate.Sequence;
                            var (status, numbers) = batchResults[i];
                            if (status == RedriveStatus.Committed)
                            {
                                operations[i]?.Succeed();
                            }

                            outcomes[sequence] = status switch
                            {
                                RedriveStatus.Committed => new RedriveResult(sequence, RedriveOutcome.Committed,
                                    recovery.Topic is null ? numbers[0] : null),
                                RedriveStatus.Conflict => new RedriveResult(sequence, RedriveOutcome.Skipped),
                                RedriveStatus.Uncertain => new RedriveResult(sequence, RedriveOutcome.Unknown),
                                RedriveStatus.Cancelled => new RedriveResult(sequence, RedriveOutcome.Cancelled),
                                _ => new RedriveResult(sequence, RedriveOutcome.Failed)
                            };
                        }
                    }
                }
                finally
                {
                    foreach (var operation in operations)
                    {
                        operation?.Dispose();
                    }
                }

                return null;
            }, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            foreach (var item in items)
            {
                outcomes.TryAdd(item.Sequence, new(item.Sequence, RedriveOutcome.Cancelled));
            }
        }
        catch (ManagementException ex)
        {
            var fallback = ex.Error switch
            {
                ManagementError.StaleTarget => RedriveOutcome.Skipped,
                ManagementError.Uncertain => RedriveOutcome.Unknown,
                _ => RedriveOutcome.Failed
            };
            foreach (var item in items)
            {
                outcomes.TryAdd(item.Sequence, new(item.Sequence, fallback));
            }
        }

        return outcomes;
    }
}
