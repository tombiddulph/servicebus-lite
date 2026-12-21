namespace ServiceBusLite.Management;

public interface IRoutingPreview
{
    RoutingPreview Preview(SendRequest request, CancellationToken cancellationToken);
}

public sealed record RoutingPreview(DateTimeOffset ObservedAt, IReadOnlyList<SubscriptionResult> Subscriptions);
public sealed record SubscriptionResult(string Name, int Copies, IReadOnlyList<RuleResult> Rules);
public sealed record RuleResult(string Name, bool ImplicitDefault, int? CopyIndex, IReadOnlyList<PropertyChange> Changes);
public sealed record PropertyChange(string Name, PropertyValue? Before, PropertyValue After);
