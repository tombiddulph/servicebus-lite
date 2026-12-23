using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Management;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private sealed partial class ManagementReader : IRoutingPreview
    {
        public RoutingPreview Preview(SendRequest request, CancellationToken cancellationToken)
        {
            if (request?.Destination?.Kind != EntityKind.Topic)
            {
                throw Invalid();
            }

            var topic = WithBroker(() =>
            {
                Resolve(request.Destination);
                return host._topics[request.Destination.Name].Configuration;
            }, cancellationToken);
            var observed = host._timeProvider.GetUtcNow();
            using var message = ManagementSend.Create(request);
            try
            {
                EncodeSend(message);
                var (system, application) = TopicEndpoint.ReadProperties(message);
                var results = new List<SubscriptionResult>();
                var remaining = 500;
                foreach (var sub in topic.Subscriptions)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    remaining -= Math.Max(1, sub.Rules.Count);
                    if (remaining < 0)
                    {
                        throw new ManagementException(ManagementError.InvalidRequest, "Preview supports up to 500 rules.");
                    }

                    var preview = SubscriptionRouter.Preview(sub, system, application, host._sqlOptions);
                    var rules = preview.Rules.Select(rule => new RuleResult(rule.Name, rule.IsImplicitDefault, rule.CopyIndex,
                        [.. rule.Changes.Select(change => new PropertyChange(change.Name,
                            change.ExistedBefore ? ManagementEnvelope.Property(change.Before) : null,
                            ManagementEnvelope.Property(change.After)))])).ToArray();
                    results.Add(new(sub.Name, preview.CopyCount, rules));
                }
                return new(observed, results);
            }
            catch (Exception ex) when (ex is Amqp.AmqpException or InvalidDataException or ArgumentException or
                InvalidOperationException or InvalidCastException or OverflowException or Broker.Filters.SqlParseException)
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Cannot encode or preview this draft.");
            }
        }
    }
}
