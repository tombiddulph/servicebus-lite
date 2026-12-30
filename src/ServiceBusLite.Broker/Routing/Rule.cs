using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Broker.Routing;

public sealed class Rule
{
    public const string DefaultName = "$Default";

    public string Name { get; }
    public Func<
        IReadOnlyDictionary<string, object?>,
        IReadOnlyDictionary<string, object?>,
        bool
    > Filter { get; }
    public Action<Dictionary<string, object?>, Dictionary<string, object?>>? Action { get; }
    internal string? ActionExpression { get; init; }
    internal bool ModifiesSystemProperties { get; init; }
    internal SqlFilter? SqlFilter { get; init; }
    internal SqlAction? SqlAction { get; init; }
    internal CorrelationFilter? CorrelationFilter { get; init; }

    public Rule(
        string name,
        Func<
            IReadOnlyDictionary<string, object?>,
            IReadOnlyDictionary<string, object?>,
            bool
        > filter,
        Action<Dictionary<string, object?>, Dictionary<string, object?>>? action = null
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(filter);
        Name = name;
        Filter = filter;
        Action = action;
    }

    public static Rule Default { get; } = new(DefaultName, static (_, _) => true);
}
