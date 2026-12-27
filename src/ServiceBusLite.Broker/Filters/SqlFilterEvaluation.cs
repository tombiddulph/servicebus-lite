using System.Collections;

namespace ServiceBusLite.Broker.Filters;

/// <summary>A comparison observed during a filter evaluation. No operand values are retained.</summary>
public sealed record SqlComparisonEvaluation(
    string? LeftProperty,
    string Operator,
    string? RightProperty,
    bool? Result,
    string? Reason
);

/// <summary>A single filter evaluation and its bounded comparison observations.</summary>
public sealed record SqlFilterEvaluation(
    bool? Result,
    IReadOnlyList<SqlComparisonEvaluation> Comparisons,
    bool Truncated
);

internal sealed class SqlEvaluationTrace(IReadOnlyDictionary<string, object?> system)
    : IReadOnlyDictionary<string, object?>
{
    private const int MaxComparisons = 64;
    private readonly List<SqlComparisonEvaluation> _comparisons = [];

    public IReadOnlyList<SqlComparisonEvaluation> Comparisons => _comparisons;
    public bool Truncated { get; private set; }

    public void Add(Operand left, string op, Operand right, Resolved l, Resolved r, bool? result)
    {
        if (_comparisons.Count == MaxComparisons)
        {
            Truncated = true;
            return;
        }

        string? reason =
            (!l.Exists && left.IsProperty) || (!r.Exists && right.IsProperty) ? "missing"
            : !l.Exists || !r.Exists ? "unknown"
            : l.Value is null || r.Value is null ? "null"
            : !Compatible(l.Value, r.Value) ? "incompatible-types"
            : result is null ? "unknown"
            : null;
        _comparisons.Add(
            new SqlComparisonEvaluation(PropertyName(left), op, PropertyName(right), result, reason)
        );
    }

    private static string? PropertyName(Operand operand) =>
        operand.IsProperty ? $"{operand.Source}.{operand.Name}" : null;

    private static bool Compatible(object left, object right) =>
        SqlExpressions.IsNumeric(left) && SqlExpressions.IsNumeric(right)
        || left is string && right is string
        || left is bool && right is bool
        || left is DateTime or DateTimeOffset && right is DateTime or DateTimeOffset
        || left is Guid && right is Guid
        || left is TimeSpan && right is TimeSpan
        || left is Uri && right is Uri;

    public object? this[string key] => system[key];
    public IEnumerable<string> Keys => system.Keys;
    public IEnumerable<object?> Values => system.Values;
    public int Count => system.Count;

    public bool ContainsKey(string key) => system.ContainsKey(key);

    public bool TryGetValue(string key, out object? value) => system.TryGetValue(key, out value);

    public IEnumerator<KeyValuePair<string, object?>> GetEnumerator() => system.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
