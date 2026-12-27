using System.Collections;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Broker.Routing;

public sealed record SubscriptionPreview(
    string SubscriptionName,
    IReadOnlyList<RulePreview> Rules,
    IReadOnlyList<RoutedMessage> Copies
)
{
    public int CopyCount => Copies.Count;
}

/// <summary>
/// CopyIndex is zero-based and shared by matching actionless rules. A missing index means
/// no match, including SQL unknown. FilterReads records lookups, not reasons for a match.
/// </summary>
public sealed record RulePreview(
    string Name,
    bool IsImplicitDefault,
    bool HasAction,
    int? CopyIndex,
    IReadOnlyList<FilterPropertyRead> FilterReads,
    IReadOnlyList<ApplicationPropertyChange> Changes,
    string? ActionExpression = null,
    SqlFilterEvaluation? Explanation = null
)
{
    public bool Matched => CopyIndex.HasValue;
}

public sealed record FilterPropertyRead(string Name, bool Exists, object? Value);

public sealed record ApplicationPropertyChange(
    string Name,
    bool ExistedBefore,
    object? Before,
    object? After
);

public sealed partial class SubscriptionRouter
{
    /// <summary>
    /// Evaluate an existing or proposed subscription (including its effective default) in isolation.
    /// Supply the broker's SQL options to apply the same configured limits.
    /// </summary>
    public static SubscriptionPreview Preview(
        SubscriptionConfiguration subscription,
        IReadOnlyDictionary<string, object?> systemProperties,
        IReadOnlyDictionary<string, object?> applicationProperties,
        SqlOptions? sqlOptions = null,
        bool explain = false
    )
    {
        ArgumentNullException.ThrowIfNull(systemProperties);
        ArgumentNullException.ThrowIfNull(applicationProperties);
        var router = FromConfiguration(subscription, sqlOptions ?? new SqlOptions());
        var rules = new List<RulePreview>();
        var reads = new List<FilterPropertyRead>();
        var before = CopyProperties(applicationProperties);
        var copies = router.RouteCore(
            new FilterProperties(systemProperties, "sys", reads),
            new FilterProperties(applicationProperties, "user", reads),
            (rule, index, copy, explanation) =>
            {
                rules.Add(
                    new RulePreview(
                        rule.Name,
                        rule == Rule.Default,
                        rule.Action is not null,
                        index,
                        [.. reads],
                        copy is not null && rule.Action is not null
                            ? Changes(before, copy.ApplicationProperties)
                            : [],
                        rule.ActionExpression,
                        explanation
                    )
                );
                reads.Clear();
            },
            explain
        );
        return new SubscriptionPreview(subscription.Name, rules, copies);
    }

    // Reports added, updated (including SET to null), and removed application properties.
    private static List<ApplicationPropertyChange> Changes(
        Dictionary<string, object?> before,
        Dictionary<string, object?> after
    )
    {
        var changes = new List<ApplicationPropertyChange>();
        foreach (var (name, value) in after)
        {
            bool existed = before.TryGetValue(name, out var original);
            if (existed && CorrelationFilter.ValuesEqual(original, value))
            {
                continue;
            }

            changes.Add(
                new(name, existed, original is byte[] bytes ? bytes.ToArray() : original, value)
            );
        }

        foreach (var (name, original) in before)
        {
            if (!after.ContainsKey(name))
            {
                changes.Add(
                    new(name, true, original is byte[] bytes ? bytes.ToArray() : original, null)
                );
            }
        }

        return changes;
    }

    private sealed class FilterProperties(
        IReadOnlyDictionary<string, object?> properties,
        string scope,
        List<FilterPropertyRead> reads
    ) : IReadOnlyDictionary<string, object?>
    {
        public bool TryGetValue(string key, out object? value)
        {
            bool exists = properties.TryGetValue(key, out value);
            if (!exists)
            {
                foreach (KeyValuePair<string, object?> pair in properties)
                {
                    if (string.Equals(pair.Key, key, StringComparison.OrdinalIgnoreCase))
                    {
                        exists = true;
                        value = pair.Value;
                        break;
                    }
                }
            }

            reads.Add(
                new($"{scope}.{key}", exists, value is byte[] bytes ? bytes.ToArray() : value)
            );
            return exists;
        }

        public object? this[string key] => properties[key];
        public int Count => properties.Count;
        public IEnumerable<string> Keys => properties.Keys;
        public IEnumerable<object?> Values => properties.Values;

        public bool ContainsKey(string key) => properties.ContainsKey(key);

        public IEnumerator<KeyValuePair<string, object?>> GetEnumerator() =>
            properties.GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
