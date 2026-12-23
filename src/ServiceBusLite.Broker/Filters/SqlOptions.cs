using System.Globalization;

namespace ServiceBusLite.Broker.Filters;

/// <summary>Limits enforced while parsing SQL filters and actions.</summary>
public sealed class SqlOptions
{
    public const int DefaultMaxLength = 1024;
    public const int DefaultMaxExpressions = 64;
    public const int SupportedMaxLength = 4096;
    public const int SupportedMaxExpressions = 256;
    public const string MaxLengthEnvironmentVariable = "SERVICEBUSLITE_SQL_MAX_LENGTH";
    public const string MaxExpressionsEnvironmentVariable = "SERVICEBUSLITE_SQL_MAX_EXPRESSIONS";

    /// <summary>Maximum statement length in characters. Default 1024; the supported ceiling is 4096.</summary>
    public int MaxLength { get; init; } = DefaultMaxLength;

    /// <summary>Maximum number of expressions (predicates and logical operators). Default 64; the supported ceiling is 256.</summary>
    public int MaxExpressions { get; init; } = DefaultMaxExpressions;

    public static SqlOptions FromEnvironment(Func<string, string?> getEnvironmentVariable)
    {
        ArgumentNullException.ThrowIfNull(getEnvironmentVariable);
        return new SqlOptions
        {
            // Allow the SDK's built-in match-all rule, expressed as 1=1.
            MaxLength = ReadLimit(getEnvironmentVariable, MaxLengthEnvironmentVariable, DefaultMaxLength, 3, SupportedMaxLength),
            MaxExpressions = ReadLimit(getEnvironmentVariable, MaxExpressionsEnvironmentVariable, DefaultMaxExpressions, 1, SupportedMaxExpressions)
        };
    }

    private static int ReadLimit(Func<string, string?> getEnvironmentVariable, string name, int defaultValue, int minimum, int maximum)
    {
        var raw = getEnvironmentVariable(name);
        if (raw is null)
        {
            return defaultValue;
        }

        if (!int.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out var value) || value < minimum || value > maximum)
        {
            throw new InvalidOperationException($"{name} must be an integer from {minimum} to {maximum}.");
        }

        return value;
    }
}
