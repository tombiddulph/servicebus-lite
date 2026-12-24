namespace ServiceBusLite.Broker.Filters;

/// <summary>A property or literal resolved against the message's system and user properties.</summary>
internal readonly struct Resolved
{
    public readonly bool Exists;
    public readonly object? Value;

    public Resolved(bool exists, object? value)
    {
        Exists = exists;
        Value = value;
    }
}

/// <summary>An operand in a SQL expression: a property reference or a literal.</summary>
internal sealed class Operand
{
    /// <summary>"sys" or "user"; null when the operand is a literal.</summary>
    public string? Source { get; }

    public string? Name { get; }

    public object? Literal { get; }

    private Operand(string? source, string? name, object? literal)
    {
        Source = source;
        Name = name;
        Literal = literal;
    }

    public static Operand Property(string source, string name) => new(source, name, null);

    public static Operand LiteralValue(object? value) => new(null, null, value);

    public Resolved Resolve(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user)
    {
        if (Source is null)
        {
            return new Resolved(true, Literal);
        }

        IReadOnlyDictionary<string, object?> target = Source == "sys" ? system : user;
        if (target.TryGetValue(Name!, out var value))
        {
            return new Resolved(true, value);
        }

        foreach (KeyValuePair<string, object?> pair in target)
        {
            if (string.Equals(pair.Key, Name, StringComparison.OrdinalIgnoreCase))
            {
                return new Resolved(true, pair.Value);
            }
        }

        return new Resolved(false, null);
    }
}
