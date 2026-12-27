namespace ServiceBusLite.Broker.Routing;

public sealed partial class SubscriptionRouter
{
    internal IReadOnlyList<RoutedMessage> RouteWithRules(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties,
        List<string> copyRules
    ) =>
        RouteCore(
            systemProperties,
            applicationProperties,
            (rule, index, _, _) =>
            {
                // Matching actionless rules share one copy; attribute it to the first match.
                if (index == copyRules.Count)
                {
                    copyRules.Add(rule.Name);
                }
            },
            false
        );
}
