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
    bool Truncated,
    IReadOnlyList<SqlPredicateEvaluation> Predicates,
    string Expression
);

/// <summary>A postorder predicate or logical operation, with offsets in the filter expression.</summary>
public sealed record SqlPredicateEvaluation(
    string Kind,
    int Start,
    int End,
    bool? Result,
    IReadOnlyList<SqlPropertyObservation> Properties
);

public sealed record SqlPropertyObservation(string Name, string State);

internal sealed class SqlEvaluationTrace(IReadOnlyDictionary<string, object?> system)
    : IReadOnlyDictionary<string, object?>
{
    private const int MaxComparisons = 64;
    private readonly List<SqlComparisonEvaluation> _comparisons = [];
    private readonly List<SqlPredicateEvaluation> _predicates = [];
    private readonly List<SqlPropertyObservation> _reads = [];

    public IReadOnlyDictionary<string, object?> Underlying => system;
    public IReadOnlyList<SqlComparisonEvaluation> Comparisons => _comparisons;
    public IReadOnlyList<SqlPredicateEvaluation> Predicates => _predicates;
    public bool Truncated { get; private set; }
    public int ReadCount => _reads.Count;

    public void AddRead(string scope, string name, Resolved value)
    {
        if (_reads.Count >= 128)
        {
            Truncated = true;
            return;
        }
        _reads.Add(
            new SqlPropertyObservation(
                LimitName(scope, name),
                !value.Exists ? "missing"
                    : value.Value is null ? "null"
                    : "present"
            )
        );
    }

    public void AddPredicate(string kind, int start, int end, bool? result, int readStart)
    {
        if (_predicates.Count == MaxComparisons)
        {
            Truncated = true;
            return;
        }
        int count = _reads.Count - readStart;
        if (count > 16)
        {
            Truncated = true;
        }
        _predicates.Add(
            new SqlPredicateEvaluation(
                kind,
                start,
                end,
                result,
                [.. _reads.Skip(readStart).Take(16)]
            )
        );
    }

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

    private string? PropertyName(Operand operand) =>
        operand.IsProperty ? LimitName(operand.Source!, operand.Name!) : null;

    private string LimitName(string scope, string name)
    {
        int available = 256 - scope.Length - 1;
        if (name.Length <= available)
        {
            return $"{scope}.{name}";
        }
        Truncated = true;
        return $"{scope}.{name[..available]}";
    }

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

internal sealed class SqlTraceProperties(
    IReadOnlyDictionary<string, object?> properties,
    SqlEvaluationTrace trace
) : IReadOnlyDictionary<string, object?>
{
    public IReadOnlyDictionary<string, object?> Underlying => properties;
    public SqlEvaluationTrace Trace => trace;
    public object? this[string key] => properties[key];
    public IEnumerable<string> Keys => properties.Keys;
    public IEnumerable<object?> Values => properties.Values;
    public int Count => properties.Count;

    public bool ContainsKey(string key) => properties.ContainsKey(key);

    public bool TryGetValue(string key, out object? value) =>
        properties.TryGetValue(key, out value);

    public IEnumerator<KeyValuePair<string, object?>> GetEnumerator() => properties.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
