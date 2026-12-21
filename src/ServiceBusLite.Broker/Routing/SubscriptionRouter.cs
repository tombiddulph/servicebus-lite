namespace ServiceBusLite.Broker.Routing;

public sealed class SubscriptionRouter
{
    private readonly List<Rule> _rules = [Rule.Default];

    public IReadOnlyList<Rule> Rules => _rules.AsReadOnly();

    public void AddRule(Rule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        if (_rules.Any(existing => existing.Name == rule.Name))
            throw new ArgumentException($"A rule named '{rule.Name}' already exists.", nameof(rule));
        _rules.Add(rule);
    }

    public bool RemoveRule(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var index = _rules.FindIndex(rule => rule.Name == name);
        if (index < 0)
            return false;
        _rules.RemoveAt(index);
        return true;
    }

    public IReadOnlyList<RoutedMessage> Route(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties)
    {
        ArgumentNullException.ThrowIfNull(systemProperties);
        ArgumentNullException.ThrowIfNull(applicationProperties);

        var routed = new List<RoutedMessage>();
        var actionlessRuleMatched = false;
        foreach (var rule in _rules)
        {
            if (!rule.Filter(systemProperties, applicationProperties))
                continue;
            if (rule.Action is null)
            {
                if (!actionlessRuleMatched)
                {
                    routed.Add(Copy(systemProperties, applicationProperties));
                    actionlessRuleMatched = true;
                }
                continue;
            }

            var copy = Copy(systemProperties, applicationProperties);
            rule.Action(copy.SystemProperties, copy.ApplicationProperties);
            routed.Add(copy);
        }
        return routed;
    }

    private static RoutedMessage Copy(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties) =>
        new(new(systemProperties), new(applicationProperties));
}

public sealed record RoutedMessage(
    Dictionary<string, object?> SystemProperties,
    Dictionary<string, object?> ApplicationProperties);
