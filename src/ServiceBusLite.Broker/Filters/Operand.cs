using System.Globalization;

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

/// <summary>An operand in a SQL expression: a property reference, a literal, or a computed expression.</summary>
internal sealed class Operand
{
    private readonly Func<IReadOnlyDictionary<string, object?>, IReadOnlyDictionary<string, object?>, Resolved>? _eval;

    /// <summary>"sys" or "user"; null when the operand is a literal or computed expression.</summary>
    public string? Source { get; }

    public string? Name { get; }

    public object? Literal { get; }

    public bool IsLiteral => Source is null && _eval is null;

    public bool IsProperty => Source is not null && _eval is null;

    private Operand(
        string? source,
        string? name,
        object? literal,
        Func<IReadOnlyDictionary<string, object?>, IReadOnlyDictionary<string, object?>, Resolved>? eval)
    {
        Source = source;
        Name = name;
        Literal = literal;
        _eval = eval;
    }

    public static Operand Property(string source, string name) => new(source, name, null, null);

    public static Operand LiteralValue(object? value) => new(null, null, value, null);

    public static Operand Computed(
        Func<IReadOnlyDictionary<string, object?>, IReadOnlyDictionary<string, object?>, Resolved> eval)
        => new(null, null, null, eval);

    public Resolved Resolve(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user)
    {
        if (_eval is not null)
        {
            return _eval(system, user);
        }

        if (Source is null)
        {
            return new Resolved(true, Literal);
        }

        return SqlExpressions.Lookup(Source == "sys" ? system : user, Name!);
    }
}

/// <summary>Shared arithmetic, dynamic property lookup, and built-in function helpers for SQL filters and actions.</summary>
internal static class SqlExpressions
{
    public static readonly Resolved Unknown = new(false, null);

    public static Resolved Lookup(IReadOnlyDictionary<string, object?> target, string name)
    {
        if (target is CaseInsensitivePropertyDictionary fast)
        {
            return fast.TryGetValueIgnoreCase(name, out object? value)
                ? new Resolved(true, value)
                : Unknown;
        }

        if (target is Dictionary<string, object?> dict)
        {
            if (dict.TryGetValue(name, out object? value))
            {
                return new Resolved(true, value);
            }

            if (dict.Count == 0 || ReferenceEquals(dict.Comparer, StringComparer.OrdinalIgnoreCase))
            {
                return Unknown;
            }

            foreach (KeyValuePair<string, object?> pair in dict)
            {
                if (string.Equals(pair.Key, name, StringComparison.OrdinalIgnoreCase))
                {
                    return new Resolved(true, pair.Value);
                }
            }

            return Unknown;
        }

        if (target is SqlEvaluationTrace system)
        {
            Resolved resolved = LookupUnobserved(system.Underlying, name);
            system.AddRead("sys", name, resolved);
            return resolved;
        }

        if (target is SqlTraceProperties user)
        {
            Resolved resolved = LookupUnobserved(user.Underlying, name);
            user.Trace.AddRead("user", name, resolved);
            return resolved;
        }

        return LookupUnobserved(target, name);
    }

    private static Resolved LookupUnobserved(IReadOnlyDictionary<string, object?> target, string name)
    {
        if (target is CaseInsensitivePropertyDictionary fast)
        {
            return fast.TryGetValueIgnoreCase(name, out object? value)
                ? new Resolved(true, value)
                : Unknown;
        }

        if (target is Dictionary<string, object?> dict)
        {
            if (dict.TryGetValue(name, out object? value))
            {
                return new Resolved(true, value);
            }

            if (dict.Count == 0 || ReferenceEquals(dict.Comparer, StringComparer.OrdinalIgnoreCase))
            {
                return Unknown;
            }

            foreach (KeyValuePair<string, object?> pair in dict)
            {
                if (string.Equals(pair.Key, name, StringComparison.OrdinalIgnoreCase))
                {
                    return new Resolved(true, pair.Value);
                }
            }

            return Unknown;
        }

        if (target.TryGetValue(name, out object? interfaceValue))
        {
            return new Resolved(true, interfaceValue);
        }

        foreach (KeyValuePair<string, object?> pair in target)
        {
            if (string.Equals(pair.Key, name, StringComparison.OrdinalIgnoreCase))
            {
                return new Resolved(true, pair.Value);
            }
        }

        return Unknown;
    }

    public static Resolved ResolveDynamicProperty(
        Resolved name,
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user)
    {
        if (!name.Exists || name.Value is not string propName || propName.Length == 0)
        {
            return Unknown;
        }

        if (propName.StartsWith("sys.", StringComparison.OrdinalIgnoreCase))
        {
            return propName.Length == 4 ? Unknown : Lookup(system, propName[4..]);
        }

        if (propName.StartsWith("user.", StringComparison.OrdinalIgnoreCase))
        {
            return propName.Length == 5 ? Unknown : Lookup(user, propName[5..]);
        }

        return Lookup(user, propName);
    }

    public static bool IsNumeric(object value) =>
        value is byte or sbyte or short or ushort or int or uint or long or ulong or float or double or decimal;

    public static bool IsNonFinite(object value) =>
        value is double d && !double.IsFinite(d) || value is float f && !float.IsFinite(f);

    public static Resolved Unary(string op, Resolved operand)
    {
        if (!operand.Exists || operand.Value is null || !IsNumeric(operand.Value) || IsNonFinite(operand.Value))
        {
            return Unknown;
        }

        object value = operand.Value;
        if (op == "+")
        {
            return value switch
            {
                float f => new Resolved(true, (double)f),
                double d => new Resolved(true, d),
                decimal m => new Resolved(true, m),
                ulong u when u > long.MaxValue => new Resolved(true, (double)u),
                _ => new Resolved(true, Convert.ToInt64(value, CultureInfo.InvariantCulture)),
            };
        }

        switch (value)
        {
            case double d:
                return double.IsFinite(-d) ? new Resolved(true, -d) : Unknown;
            case float f:
                double df = -(double)f;
                return double.IsFinite(df) ? new Resolved(true, df) : Unknown;
            case decimal m:
                return new Resolved(true, -m);
            case ulong u when u > (ulong)long.MaxValue:
                return new Resolved(true, -(double)u);
            case long l:
                return l == long.MinValue
                    ? new Resolved(true, -(double)l)
                    : new Resolved(true, -l);
            default:
                return new Resolved(true, -Convert.ToInt64(value, CultureInfo.InvariantCulture));
        }
    }

    public static Resolved Binary(string op, Resolved left, Resolved right)
    {
        if (!left.Exists || !right.Exists || left.Value is null || right.Value is null)
        {
            return Unknown;
        }

        object a = left.Value;
        object b = right.Value;

        if (op == "+" && (a is string || b is string))
        {
            return new Resolved(true, FormatForConcat(a) + FormatForConcat(b));
        }

        if (!IsNumeric(a) || !IsNumeric(b) || IsNonFinite(a) || IsNonFinite(b))
        {
            return Unknown;
        }

        if (a is double or float || b is double or float)
        {
            return EvalDouble(op, Convert.ToDouble(a, CultureInfo.InvariantCulture), Convert.ToDouble(b, CultureInfo.InvariantCulture));
        }

        if (a is decimal || b is decimal)
        {
            return EvalDecimal(op, Convert.ToDecimal(a, CultureInfo.InvariantCulture), Convert.ToDecimal(b, CultureInfo.InvariantCulture));
        }

        if (TryToInt64(a, out long la) && TryToInt64(b, out long lb))
        {
            return EvalInt64(op, la, lb);
        }

        return EvalDouble(op, Convert.ToDouble(a, CultureInfo.InvariantCulture), Convert.ToDouble(b, CultureInfo.InvariantCulture));
    }

    private static string FormatForConcat(object value) =>
        value as string ?? Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty;

    private static bool TryToInt64(object value, out long result)
    {
        switch (value)
        {
            case byte v: result = v; return true;
            case sbyte v: result = v; return true;
            case short v: result = v; return true;
            case ushort v: result = v; return true;
            case int v: result = v; return true;
            case uint v: result = v; return true;
            case long v: result = v; return true;
            case ulong v when v <= long.MaxValue: result = (long)v; return true;
            default: result = 0; return false;
        }
    }

    private static Resolved EvalInt64(string op, long a, long b)
    {
        try
        {
            return op switch
            {
                "+" => new Resolved(true, checked(a + b)),
                "-" => new Resolved(true, checked(a - b)),
                "*" => new Resolved(true, checked(a * b)),
                "/" => b == 0
                    ? Unknown
                    : a == long.MinValue && b == -1
                        ? EvalDouble("/", a, b)
                        : new Resolved(true, a / b),
                "%" => b == 0
                    ? Unknown
                    : a == long.MinValue && b == -1
                        ? new Resolved(true, 0L)
                        : new Resolved(true, a % b),
                _ => Unknown,
            };
        }
        catch (OverflowException)
        {
            return EvalDouble(op, a, b);
        }
    }

    private static Resolved EvalDecimal(string op, decimal a, decimal b)
    {
        try
        {
            return op switch
            {
                "+" => new Resolved(true, a + b),
                "-" => new Resolved(true, a - b),
                "*" => new Resolved(true, a * b),
                "/" => b == 0m ? Unknown : new Resolved(true, a / b),
                "%" => b == 0m ? Unknown : new Resolved(true, a % b),
                _ => Unknown,
            };
        }
        catch (OverflowException)
        {
            return EvalDouble(op, (double)a, (double)b);
        }
    }

    private static Resolved EvalDouble(string op, double a, double b)
    {
        double result = op switch
        {
            "+" => a + b,
            "-" => a - b,
            "*" => a * b,
            "/" => b == 0.0 ? double.NaN : a / b,
            "%" => b == 0.0 ? double.NaN : a % b,
            _ => double.NaN,
        };
        return double.IsFinite(result) ? new Resolved(true, result) : Unknown;
    }

    public static Operand ParseFunctionCall(
        string name,
        int pos,
        Func<Operand> parseArgument,
        Func<TokKind, string, Tok> expect,
        Func<TokKind> peekKind,
        Action count)
    {
        expect(TokKind.LParen, $"'(' after {name}");
        count();

        if (name.Equals("NEWID", StringComparison.OrdinalIgnoreCase))
        {
            if (peekKind() != TokKind.RParen)
            {
                throw new SqlParseException("Function 'newid' does not take any arguments.", pos);
            }

            expect(TokKind.RParen, "')'");
            return Operand.Computed(static (_, _) => new Resolved(true, Guid.NewGuid().ToString()));
        }

        if (name.Equals("PROPERTY", StringComparison.OrdinalIgnoreCase)
            || name.Equals("P", StringComparison.OrdinalIgnoreCase))
        {
            if (peekKind() == TokKind.RParen)
            {
                throw new SqlParseException($"Function '{name}' expects exactly 1 argument.", pos);
            }

            Operand arg = parseArgument();
            if (peekKind() == TokKind.Comma)
            {
                throw new SqlParseException($"Function '{name}' expects exactly 1 argument.", pos);
            }

            expect(TokKind.RParen, "')'");
            return Operand.Computed((sys, usr) => ResolveDynamicProperty(arg.Resolve(sys, usr), sys, usr));
        }

        throw new SqlParseException($"Function '{name}' is not supported.", pos);
    }
}
