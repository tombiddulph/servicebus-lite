namespace ServiceBusLite.Broker.Routing;

public sealed class SubscriptionRouter
{
    private readonly object _rulesGate = new();
    private readonly List<Rule> _rules = [Rule.Default];

    public IReadOnlyList<Rule> Rules
    {
        get
        {
            lock (_rulesGate)
                return _rules.ToArray();
        }
    }

    public void AddRule(Rule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        lock (_rulesGate)
        {
            if (_rules.Any(existing => string.Equals(existing.Name, rule.Name, StringComparison.OrdinalIgnoreCase)))
                throw new ArgumentException($"A rule named '{rule.Name}' already exists.", nameof(rule));
            _rules.Add(rule);
        }
    }

    public bool RemoveRule(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        lock (_rulesGate)
        {
            var index = _rules.FindIndex(rule => string.Equals(rule.Name, name, StringComparison.OrdinalIgnoreCase));
            if (index < 0)
                return false;
            _rules.RemoveAt(index);
            return true;
        }
    }

    public IReadOnlyList<RoutedMessage> Route(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties)
    {
        ArgumentNullException.ThrowIfNull(systemProperties);
        ArgumentNullException.ThrowIfNull(applicationProperties);

        Rule[] rules;
        lock (_rulesGate)
            rules = _rules.ToArray();

        var routed = new List<RoutedMessage>();
        var actionlessRuleMatched = false;
        foreach (var rule in rules)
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
        new(CopyProperties(systemProperties), CopyProperties(applicationProperties));

    private static Dictionary<string, object?> CopyProperties(IReadOnlyDictionary<string, object?> properties) =>
        properties.ToDictionary(
            pair => pair.Key,
            pair => pair.Value is byte[] bytes ? bytes.ToArray() : pair.Value);
}

public sealed record RoutedMessage(
    Dictionary<string, object?> SystemProperties,
    Dictionary<string, object?> ApplicationProperties);
