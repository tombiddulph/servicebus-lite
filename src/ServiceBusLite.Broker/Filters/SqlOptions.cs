namespace ServiceBusLite.Broker.Filters;

/// <summary>Limits enforced while parsing SQL filters and actions.</summary>
public sealed class SqlOptions
{
    /// <summary>Maximum statement length in characters. Default 1024; the supported ceiling is 4096.</summary>
    public int MaxLength { get; init; } = 1024;

    /// <summary>Maximum number of expressions (predicates and logical operators). Default 64; the supported ceiling is 256.</summary>
    public int MaxExpressions { get; init; } = 64;
}
