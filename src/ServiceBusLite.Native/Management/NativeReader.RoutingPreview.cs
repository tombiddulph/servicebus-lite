using Microsoft.Azure.Amqp;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Routing;

namespace ServiceBusLite;

internal sealed partial class NativeReader
{
    public RoutingPreview Preview(SendRequest request, CancellationToken cancellationToken)
    {
        if (request?.Destination?.Kind != EntityKind.Topic)
        {
            throw Invalid();
        }

        TopicConfiguration topic = WithBroker(() =>
        {
            Resolve(request.Destination);
            if (!host.Routing.TryGetTopic(request.Destination.Name, out var runtime) ||
                runtime.Scheduled.InstanceId != request.Destination.InstanceId)
            {
                throw new ManagementException(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");
            }

            return runtime.Configuration;
        }, cancellationToken);
        var observed = clock.GetUtcNow();
        var message = ManagementSend.Create(request);
        try
        {
            AmqpEnvelope envelope = AmqpMessageCodec.DecodeEnvelope(message.PayloadMemory);
            var (system, application) = NativeTopicPublisher.ReadProperties(envelope);
            var results = new List<SubscriptionResult>();
            var remaining = 500;
            foreach (SubscriptionConfiguration sub in topic.Subscriptions)
            {
                cancellationToken.ThrowIfCancellationRequested();
                remaining -= Math.Max(1, sub.Rules.Count);
                if (remaining < 0)
                {
                    throw new ManagementException(ManagementError.InvalidRequest, "Preview supports up to 500 rules.");
                }

                SubscriptionPreview preview = SubscriptionRouter.Preview(sub, system, application, store.SqlOptions);
                var rules = preview.Rules.Select(rule => new RuleResult(rule.Name, rule.IsImplicitDefault,
                    rule.CopyIndex, [.. rule.Changes.Select(change => new PropertyChange(change.Name,
                        change.ExistedBefore ? ManagementEnvelope.Property(change.Before) : null,
                        ManagementEnvelope.Property(change.After)))])).ToArray();
                results.Add(new(sub.Name, preview.CopyCount, rules));
            }

            return new(observed, results);
        }
        catch (Exception ex) when (ex is AmqpException or InvalidDataException or ArgumentException or
            InvalidOperationException or InvalidCastException or OverflowException or SqlParseException)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Cannot encode or preview this draft.");
        }
    }
}
