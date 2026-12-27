using System.Text.Json;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Broker.Routing;

public sealed partial class SubscriptionRouter
{
    private readonly Lock _rulesGate = new();
    private readonly List<Rule> _rules = [Rule.Default];

    public static SubscriptionRouter FromConfiguration(SubscriptionConfiguration subscription) =>
        FromConfiguration(subscription, new SqlOptions());

    public static SubscriptionRouter FromConfiguration(
        SubscriptionConfiguration subscription,
        SqlOptions sqlOptions
    )
    {
        ArgumentNullException.ThrowIfNull(subscription);
        ArgumentNullException.ThrowIfNull(sqlOptions);

        var router = new SubscriptionRouter();
        if (subscription.Rules.Count > 0 || !subscription.CreateDefaultRuleWhenEmpty)
        {
            router.RemoveRule(Rule.DefaultName);
        }

        foreach (RuleConfiguration configuredRule in subscription.Rules)
        {
            Rule rule = configuredRule.Filter switch
            {
                CorrelationRuleFilter filter => CreateCorrelationRule(configuredRule.Name, filter),
                SqlRuleFilter filter => CreateSqlRule(configuredRule, sqlOptions),
                _ => throw new ArgumentException(
                    $"Rule '{configuredRule.Name}' has an unsupported filter type '{configuredRule.Filter.GetType().Name}'.",
                    nameof(subscription)
                ),
            };
            router.AddRule(rule);
        }

        return router;
    }

    public IReadOnlyList<Rule> Rules
    {
        get
        {
            lock (_rulesGate)
            {
                return [.. _rules];
            }
        }
    }

    public void AddRule(Rule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        lock (_rulesGate)
        {
            if (
                _rules.Any(existing =>
                    string.Equals(existing.Name, rule.Name, StringComparison.OrdinalIgnoreCase)
                )
            )
            {
                throw new ArgumentException(
                    $"A rule named '{rule.Name}' already exists.",
                    nameof(rule)
                );
            }

            _rules.Add(rule);
        }
    }

    public bool RemoveRule(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        lock (_rulesGate)
        {
            var index = _rules.FindIndex(rule =>
                string.Equals(rule.Name, name, StringComparison.OrdinalIgnoreCase)
            );
            if (index < 0)
            {
                return false;
            }

            _rules.RemoveAt(index);
            return true;
        }
    }

    public IReadOnlyList<RoutedMessage> Route(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties
    ) => RouteCore(systemProperties, applicationProperties, null, false);

    private List<RoutedMessage> RouteCore(
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties,
        Action<Rule, int?, RoutedMessage?, SqlFilterEvaluation?>? evaluated,
        bool explain
    )
    {
        ArgumentNullException.ThrowIfNull(systemProperties);
        ArgumentNullException.ThrowIfNull(applicationProperties);

        Rule[] rules;
        lock (_rulesGate)
        {
            rules = [.. _rules];
        }

        var routed = new List<RoutedMessage>();
        int actionlessIndex = -1;
        foreach (var rule in rules)
        {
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

            var copy = Copy(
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
    ) =>
        properties.ToDictionary(
            pair => pair.Key,
            pair => pair.Value is byte[] bytes ? bytes.ToArray() : pair.Value
        );

    private static Rule CreateCorrelationRule(string name, CorrelationRuleFilter configured)
    {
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
            ApplicationProperties = configured.Properties.ToDictionary(
                pair => pair.Key,
                pair => Scalar(pair.Value),
                StringComparer.Ordinal
            ),
        };
        return new Rule(name, filter.Matches);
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
                : (system, application) =>
                {
                    (
                        Dictionary<string, object?> changedSystem,
                        Dictionary<string, object?> changedUser
                    ) = action.ApplyAll(system, application);
                    if (action.ModifiesSystemProperties)
                    {
                        system.Clear();
                        foreach (var pair in changedSystem)
                        {
                            system.Add(pair.Key, pair.Value);
                        }
                    }
                    application.Clear();
                    foreach (var pair in changedUser)
                    {
                        application.Add(pair.Key, pair.Value);
                    }
                }
        )
        {
            ActionExpression = configured.ActionExpression,
            ModifiesSystemProperties = action?.ModifiesSystemProperties == true,
            SqlFilter = filter,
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
