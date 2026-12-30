using System.Text.Json;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Broker.Routing;

public sealed partial class SubscriptionRouter
{
    private readonly Lock _rulesGate = new();
    private readonly List<Rule> _rules = [Rule.Default];
    private volatile Rule[] _rulesSnapshot = [Rule.Default];

    public SubscriptionRouter()
    {
    }

    private SubscriptionRouter(Rule[] rules)
    {
        _rules = [.. rules];
        _rulesSnapshot = rules;
    }

    public static SubscriptionRouter FromConfiguration(SubscriptionConfiguration subscription) =>
        FromConfiguration(subscription, new SqlOptions());

    public static SubscriptionRouter FromConfiguration(
        SubscriptionConfiguration subscription,
        SqlOptions sqlOptions
    ) => FromConfiguration(subscription, sqlOptions, previousRules: null);

    internal static SubscriptionRouter FromConfiguration(
        SubscriptionConfiguration subscription,
        SqlOptions sqlOptions,
        IReadOnlyDictionary<string, (RuleConfiguration Config, Rule Compiled)>? previousRules
    )
    {
        ArgumentNullException.ThrowIfNull(subscription);
        ArgumentNullException.ThrowIfNull(sqlOptions);

        if (subscription.Rules.Count == 0)
        {
            return subscription.CreateDefaultRuleWhenEmpty
                ? new SubscriptionRouter([Rule.Default])
                : new SubscriptionRouter([]);
        }

        var compiled = new Rule[subscription.Rules.Count];
        var seenNames = subscription.Rules.Count > 1
            ? new HashSet<string>(subscription.Rules.Count, StringComparer.OrdinalIgnoreCase)
            : null;
        for (int i = 0; i < subscription.Rules.Count; i++)
        {
            RuleConfiguration configuredRule = subscription.Rules[i];
            if (seenNames is not null && !seenNames.Add(configuredRule.Name))
            {
                throw new ArgumentException(
                    $"A rule named '{configuredRule.Name}' already exists.",
                    nameof(subscription)
                );
            }

            if (previousRules is not null &&
                previousRules.TryGetValue(configuredRule.Name, out (RuleConfiguration Config, Rule Compiled) cached) &&
                RuleConfigurationEquals(cached.Config, configuredRule))
            {
                compiled[i] = cached.Compiled;
                continue;
            }

            compiled[i] = CompileRule(configuredRule, sqlOptions, nameof(subscription));
        }

        return new SubscriptionRouter(compiled);
    }

    internal static Rule CompileRule(
        RuleConfiguration configuredRule,
        SqlOptions sqlOptions,
        string paramName = "rule"
    ) =>
        configuredRule.Filter switch
        {
            CorrelationRuleFilter filter => CreateCorrelationRule(configuredRule.Name, filter),
            SqlRuleFilter => CreateSqlRule(configuredRule, sqlOptions),
            _ => throw new ArgumentException(
                $"Rule '{configuredRule.Name}' has an unsupported filter type '{configuredRule.Filter.GetType().Name}'.",
                paramName
            ),
        };

    internal static bool RuleConfigurationEquals(RuleConfiguration left, RuleConfiguration right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (!string.Equals(left.Name, right.Name, StringComparison.Ordinal) ||
            !string.Equals(left.ActionExpression, right.ActionExpression, StringComparison.Ordinal))
        {
            return false;
        }

        return (left.Filter, right.Filter) switch
        {
            (SqlRuleFilter sqlLeft, SqlRuleFilter sqlRight) =>
                string.Equals(sqlLeft.Expression, sqlRight.Expression, StringComparison.Ordinal),
            (CorrelationRuleFilter corrLeft, CorrelationRuleFilter corrRight) =>
                CorrelationRuleFilterEquals(corrLeft, corrRight),
            _ => false,
        };
    }

    private static bool CorrelationRuleFilterEquals(CorrelationRuleFilter left, CorrelationRuleFilter right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (!string.Equals(left.CorrelationId, right.CorrelationId, StringComparison.Ordinal) ||
            !string.Equals(left.ContentType, right.ContentType, StringComparison.Ordinal) ||
            !string.Equals(left.Label, right.Label, StringComparison.Ordinal) ||
            !string.Equals(left.MessageId, right.MessageId, StringComparison.Ordinal) ||
            !string.Equals(left.ReplyTo, right.ReplyTo, StringComparison.Ordinal) ||
            !string.Equals(left.ReplyToSessionId, right.ReplyToSessionId, StringComparison.Ordinal) ||
            !string.Equals(left.SessionId, right.SessionId, StringComparison.Ordinal) ||
            !string.Equals(left.To, right.To, StringComparison.Ordinal) ||
            left.Properties.Count != right.Properties.Count)
        {
            return false;
        }

        foreach (KeyValuePair<string, JsonElement> pair in left.Properties)
        {
            if (!right.Properties.TryGetValue(pair.Key, out JsonElement value) ||
                !JsonElement.DeepEquals(pair.Value, value))
            {
                return false;
            }
        }

        return true;
    }

    public IReadOnlyList<Rule> Rules => _rulesSnapshot;

    internal Rule[] RulesSnapshot => _rulesSnapshot;

    public void AddRule(Rule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        lock (_rulesGate)
        {
            for (int i = 0; i < _rules.Count; i++)
            {
                if (string.Equals(_rules[i].Name, rule.Name, StringComparison.OrdinalIgnoreCase))
                {
                    throw new ArgumentException(
                        $"A rule named '{rule.Name}' already exists.",
                        nameof(rule)
                    );
                }
            }

            _rules.Add(rule);
            _rulesSnapshot = [.. _rules];
        }
    }

    public bool RemoveRule(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        lock (_rulesGate)
        {
            int index = -1;
            for (int i = 0; i < _rules.Count; i++)
            {
                if (string.Equals(_rules[i].Name, name, StringComparison.OrdinalIgnoreCase))
                {
                    index = i;
                    break;
                }
            }

            if (index < 0)
            {
                return false;
            }

            _rules.RemoveAt(index);
            _rulesSnapshot = [.. _rules];
            return true;
        }
    }

    public IReadOnlyList<RoutedMessage> Route(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties
    )
    {
        ArgumentNullException.ThrowIfNull(systemProperties);
        ArgumentNullException.ThrowIfNull(applicationProperties);

        Rule[] rules = _rulesSnapshot;
        if (rules.Length == 0)
        {
            return [];
        }

        List<RoutedMessage>? routed = null;
        int actionlessIndex = -1;
        for (int i = 0; i < rules.Length; i++)
        {
            Rule rule = rules[i];
            if (!rule.Filter(systemProperties, applicationProperties))
            {
                continue;
            }

            if (rule.Action is null)
            {
                if (actionlessIndex < 0)
                {
                    routed ??= [];
                    actionlessIndex = routed.Count;
                    routed.Add(Copy(systemProperties, applicationProperties));
                }

                continue;
            }

            routed ??= [];
            RoutedMessage copy = Copy(
                systemProperties,
                applicationProperties,
                hasAction: true,
                systemPropertiesModified: rule.ModifiesSystemProperties
            );
            rule.Action(copy.SystemProperties, copy.ApplicationProperties);
            routed.Add(copy);
        }

        return routed ?? (IReadOnlyList<RoutedMessage>)[];
    }

    private List<RoutedMessage> RouteCore(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties,
        Action<Rule, int?, RoutedMessage?, SqlFilterEvaluation?>? evaluated,
        bool explain
    )
    {
        ArgumentNullException.ThrowIfNull(systemProperties);
        ArgumentNullException.ThrowIfNull(applicationProperties);

        Rule[] rules = _rulesSnapshot;
        var routed = new List<RoutedMessage>();
        int actionlessIndex = -1;
        for (int i = 0; i < rules.Length; i++)
        {
            Rule rule = rules[i];
            SqlFilterEvaluation? explanation = explain
                ? rule.SqlFilter?.Explain(systemProperties, applicationProperties)
                : null;
            bool matched = explanation is null
                ? rule.Filter(systemProperties, applicationProperties)
                : explanation.Result == true;
            if (!matched)
            {
                evaluated?.Invoke(rule, null, null, explanation);
                continue;
            }

            if (rule.Action is null)
            {
                if (actionlessIndex < 0)
                {
                    actionlessIndex = routed.Count;
                    routed.Add(Copy(systemProperties, applicationProperties));
                }

                evaluated?.Invoke(rule, actionlessIndex, routed[actionlessIndex], explanation);
                continue;
            }

            RoutedMessage copy = Copy(
                systemProperties,
                applicationProperties,
                hasAction: true,
                systemPropertiesModified: rule.ModifiesSystemProperties
            );
            rule.Action(copy.SystemProperties, copy.ApplicationProperties);
            routed.Add(copy);
            evaluated?.Invoke(rule, routed.Count - 1, copy, explanation);
        }

        return routed;
    }

    private static RoutedMessage Copy(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties,
        bool hasAction = false,
        bool systemPropertiesModified = false
    ) =>
        new(CopyProperties(systemProperties), CopyProperties(applicationProperties))
        {
            HasAction = hasAction,
            SystemPropertiesModified = systemPropertiesModified,
        };

    private static Dictionary<string, object?> CopyProperties(
        IReadOnlyDictionary<string, object?> properties
    )
    {
        if (properties is CaseInsensitivePropertyDictionary fast)
        {
            return fast.CloneToDictionary(cloneBytes: true);
        }

        if (properties is Dictionary<string, object?> dict)
        {
            if (dict.Count == 0)
            {
                return [with(StringComparer.Ordinal)];
            }

            var copy = new Dictionary<string, object?>(dict.Count, StringComparer.Ordinal);
            foreach (KeyValuePair<string, object?> pair in dict)
            {
                copy.Add(pair.Key, pair.Value is byte[] bytes ? bytes.ToArray() : pair.Value);
            }

            return copy;
        }

        var result = new Dictionary<string, object?>(properties.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, object?> pair in properties)
        {
            result.Add(pair.Key, pair.Value is byte[] bytes ? bytes.ToArray() : pair.Value);
        }

        return result;
    }

    private static Rule CreateCorrelationRule(string name, CorrelationRuleFilter configured)
    {
        Dictionary<string, object?> appProps;
        if (configured.Properties.Count == 0)
        {
            appProps = [];
        }
        else
        {
            appProps = new Dictionary<string, object?>(configured.Properties.Count, StringComparer.Ordinal);
            foreach (KeyValuePair<string, JsonElement> pair in configured.Properties)
            {
                appProps.Add(pair.Key, Scalar(pair.Value));
            }
        }

        var filter = new CorrelationFilter
        {
            CorrelationId = configured.CorrelationId,
            ContentType = configured.ContentType,
            Label = configured.Label,
            MessageId = configured.MessageId,
            ReplyTo = configured.ReplyTo,
            ReplyToSessionId = configured.ReplyToSessionId,
            SessionId = configured.SessionId,
            To = configured.To,
            ApplicationProperties = appProps,
        };
        return new Rule(name, filter.Matches)
        {
            CorrelationFilter = filter,
        };
    }

    private static Rule CreateSqlRule(RuleConfiguration configured, SqlOptions sqlOptions)
    {
        var filter = SqlFilter.Parse(((SqlRuleFilter)configured.Filter).Expression, sqlOptions);
        SqlAction? action = configured.ActionExpression is null
            ? null
            : SqlAction.Parse(configured.ActionExpression, sqlOptions);
        return new Rule(
            configured.Name,
            filter.Matches,
            action is null
                ? null
                : action.ApplyInPlace
        )
        {
            ActionExpression = configured.ActionExpression,
            ModifiesSystemProperties = action?.ModifiesSystemProperties == true,
            SqlFilter = filter,
            SqlAction = action,
        };
    }

    private static object? Scalar(JsonElement value) =>
        value.ValueKind switch
        {
            JsonValueKind.String => value.GetString(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.Number when value.TryGetInt32(out int integer) => integer,
            JsonValueKind.Number when value.TryGetInt64(out long integer) => integer,
            JsonValueKind.Number when value.TryGetDecimal(out decimal number) => number,
            JsonValueKind.Number => value.GetDouble(),
            JsonValueKind.Null => null,
            _ => throw new ArgumentException(
                $"Correlation property value '{value.ValueKind}' is not a JSON scalar."
            ),
        };
}

public sealed record RoutedMessage(
    Dictionary<string, object?> SystemProperties,
    Dictionary<string, object?> ApplicationProperties
)
{
    internal bool HasAction { get; init; }
    internal bool SystemPropertiesModified { get; init; }
}
