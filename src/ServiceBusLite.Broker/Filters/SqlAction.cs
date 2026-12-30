using System.Globalization;
using System.Xml;

namespace ServiceBusLite.Broker.Filters;

/// <summary>
/// A parsed SQL rule action: one or more <c>SET target = expr</c> or <c>REMOVE userProperty</c> clauses separated by <c>;</c>.
/// </summary>
/// <remarks>
/// Supported subset (keywords are case-insensitive; property names are case-insensitive for lookup;
/// reserved keywords must be quoted to be used as property names):
/// <list type="bullet">
/// <item>One or more <c>SET</c> or <c>REMOVE</c> clauses separated by <c>;</c> (a trailing <c>;</c> is allowed).</item>
/// <item><c>SET</c> targets are user properties (bare, quoted, or <c>user.*</c>) or writable system properties
///       (<c>sys.Label</c>/<c>sys.Subject</c>, <c>sys.CorrelationId</c>, <c>sys.To</c>, <c>sys.ReplyTo</c>,
///       <c>sys.ReplyToSessionId</c>, <c>sys.SessionId</c>, <c>sys.ContentType</c>, <c>sys.MessageId</c>,
///       <c>sys.PartitionKey</c>, <c>sys.TimeToLive</c>, <c>sys.ScheduledEnqueueTimeUtc</c>). Read-only
///       <c>sys.*</c> properties are rejected at parse time.</item>
/// <item><c>REMOVE</c> targets user properties only; <c>REMOVE sys.*</c> is rejected.</item>
/// <item>Values support literals (string, signed or unsigned number, <c>TRUE</c>, <c>FALSE</c>, <c>NULL</c>),
///       property references (<c>sys.*</c>, <c>user.*</c>, or bare), arithmetic (<c>+</c>, <c>-</c>, <c>*</c>,
///       <c>/</c>, <c>%</c>, unary <c>+</c>/<c>-</c>, parentheses), string concatenation with <c>+</c>,
///       and functions <c>newid()</c> and <c>property(name)</c> (or <c>p(name)</c>). A missing referenced
///       property or invalid division/modulo by zero evaluates to <c>null</c>.</item>
/// <item>Clauses run in order, so a later clause observes earlier <c>SET</c> and <c>REMOVE</c> clauses.</item>
/// </list>
/// Example: <c>SET user.Priority = user.Priority + 1; SET sys.Label = 'retry'; REMOVE user.Temp</c>.
/// </remarks>
public sealed class SqlAction
{
    private const int MaximumNesting = 64;

    private static readonly Dictionary<string, string> WritableSystemProperties = new(StringComparer.OrdinalIgnoreCase)
    {
        ["Label"] = "Label",
        ["Subject"] = "Subject",
        ["CorrelationId"] = "CorrelationId",
        ["To"] = "To",
        ["ReplyTo"] = "ReplyTo",
        ["ReplyToSessionId"] = "ReplyToSessionId",
        ["SessionId"] = "SessionId",
        ["ContentType"] = "ContentType",
        ["MessageId"] = "MessageId",
        ["PartitionKey"] = "PartitionKey",
        ["TimeToLive"] = "TimeToLive",
        ["ScheduledEnqueueTimeUtc"] = "ScheduledEnqueueTimeUtc",
    };

    private readonly IReadOnlyList<Clause> _clauses;

    private SqlAction(IReadOnlyList<Clause> clauses, bool modifiesSystemProperties)
    {
        _clauses = clauses;
        ModifiesSystemProperties = modifiesSystemProperties;
    }

    /// <summary>Gets whether any clause in this action assigns a writable <c>sys.*</c> property.</summary>
    public bool ModifiesSystemProperties { get; }

    public static SqlAction Parse(string expression) => Parse(expression, new SqlOptions());

    public static SqlAction Parse(string expression, SqlOptions options)
    {
        ArgumentNullException.ThrowIfNull(expression);
        ArgumentNullException.ThrowIfNull(options);

        int maxLength = Math.Min(options.MaxLength, SqlOptions.SupportedMaxLength);
        if (expression.Length > maxLength)
        {
            throw new SqlParseException(
                $"Expression length {expression.Length} exceeds the supported limit of {maxLength}.");
        }

        var parser = new Parser(Lexer.Lex(expression), options);
        return parser.ParseAction();
    }

    /// <summary>
    /// Returns the user properties with the action clauses applied, as a new dictionary.
    /// The input <paramref name="system"/> and <paramref name="user"/> are not modified.
    /// </summary>
    public Dictionary<string, object?> Apply(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user)
    {
        if (ModifiesSystemProperties)
        {
            return ApplyAll(system, user).User;
        }

        Dictionary<string, object?> updatedUser = CopyToOrdinalDictionary(user);
        ApplyUserInPlace(system, updatedUser);
        return updatedUser;
    }

    /// <summary>
    /// Returns both system and user properties with the action clauses applied, as new dictionaries.
    /// The input <paramref name="system"/> and <paramref name="user"/> are not modified.
    /// </summary>
    public (Dictionary<string, object?> System, Dictionary<string, object?> User) ApplyAll(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user)
    {
        Dictionary<string, object?> updatedSystem = CopyToOrdinalDictionary(system);
        Dictionary<string, object?> updatedUser = CopyToOrdinalDictionary(user);
        ApplyInPlace(updatedSystem, updatedUser);
        return (updatedSystem, updatedUser);
    }

    internal void ApplyInPlace(
        Dictionary<string, object?> system,
        Dictionary<string, object?> user)
    {
        for (int i = 0; i < _clauses.Count; i++)
        {
            Clause clause = _clauses[i];
            if (clause.IsRemove)
            {
                string? existingKey = FindKey(user, clause.Target);
                if (existingKey is not null)
                {
                    user.Remove(existingKey);
                }

                continue;
            }

            Resolved resolved = clause.Value!.Resolve(system, user);
            if (clause.IsSystemTarget)
            {
                ApplySystemProperty(system, clause.Target, resolved.Value);
            }
            else
            {
                string? existingKey = FindKey(user, clause.Target);
                user[existingKey ?? clause.Target] = resolved.Value;
            }
        }
    }

    internal void ApplyUserInPlace(
        IReadOnlyDictionary<string, object?> system,
        Dictionary<string, object?> user)
    {
        for (int i = 0; i < _clauses.Count; i++)
        {
            Clause clause = _clauses[i];
            if (clause.IsRemove)
            {
                string? existingKey = FindKey(user, clause.Target);
                if (existingKey is not null)
                {
                    user.Remove(existingKey);
                }

                continue;
            }

            Resolved resolved = clause.Value!.Resolve(system, user);
            string? existingKey2 = FindKey(user, clause.Target);
            user[existingKey2 ?? clause.Target] = resolved.Value;
        }
    }

    private static Dictionary<string, object?> CopyToOrdinalDictionary(IReadOnlyDictionary<string, object?> source)
    {
        if (source is CaseInsensitivePropertyDictionary fast)
        {
            return fast.CloneToDictionary(cloneBytes: false);
        }

        if (source is Dictionary<string, object?> dict)
        {
            var copy = new Dictionary<string, object?>(dict.Count, StringComparer.Ordinal);
            foreach (KeyValuePair<string, object?> pair in dict)
            {
                copy.Add(pair.Key, pair.Value);
            }

            return copy;
        }

        var result = new Dictionary<string, object?>(source.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, object?> pair in source)
        {
            result[pair.Key] = pair.Value;
        }

        return result;
    }

    private static string? FindKey(Dictionary<string, object?> map, string target)
    {
        if (map.ContainsKey(target))
        {
            return target;
        }

        foreach (string key in map.Keys)
        {
            if (string.Equals(key, target, StringComparison.OrdinalIgnoreCase))
            {
                return key;
            }
        }

        return null;
    }

    private static void ApplySystemProperty(Dictionary<string, object?> system, string canonicalName, object? value)
    {
        switch (canonicalName)
        {
            case "Label":
            case "Subject":
                if (value is null)
                {
                    system.Remove("Label");
                    system.Remove("Subject");
                }
                else
                {
                    string text = ConvertToString(value);
                    system["Label"] = text;
                    system["Subject"] = text;
                }
                break;

            case "TimeToLive":
                if (value is null)
                {
                    system.Remove("TimeToLive");
                }
                else if (TryConvertTimeSpan(value, out TimeSpan ttl))
                {
                    system["TimeToLive"] = ttl;
                }
                break;

            case "ScheduledEnqueueTimeUtc":
                if (value is null)
                {
                    system.Remove("ScheduledEnqueueTimeUtc");
                }
                else if (TryConvertUtcDateTime(value, out DateTime utc))
                {
                    system["ScheduledEnqueueTimeUtc"] = utc;
                }
                break;

            default:
                if (value is null)
                {
                    system.Remove(canonicalName);
                }
                else
                {
                    system[canonicalName] = ConvertToString(value);
                }
                break;
        }
    }

    private static string ConvertToString(object value) =>
        value as string ?? Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty;

    private static bool TryConvertTimeSpan(object value, out TimeSpan result)
    {
        if (value is TimeSpan ts)
        {
            result = ts;
            return true;
        }

        if (value is string s)
        {
            if (TimeSpan.TryParse(s, CultureInfo.InvariantCulture, out result))
            {
                return true;
            }

            try
            {
                result = XmlConvert.ToTimeSpan(s);
                return true;
            }
            catch (FormatException)
            {
                result = default;
                return false;
            }
        }

        result = default;
        return false;
    }

    private static bool TryConvertUtcDateTime(object value, out DateTime result)
    {
        switch (value)
        {
            case DateTime dt:
                result = dt.Kind == DateTimeKind.Utc
                    ? dt
                    : dt.Kind == DateTimeKind.Local
                        ? dt.ToUniversalTime()
                        : DateTime.SpecifyKind(dt, DateTimeKind.Utc);
                return true;
            case DateTimeOffset dto:
                result = dto.UtcDateTime;
                return true;
            case string s when DateTimeOffset.TryParse(
                s,
                CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
                out DateTimeOffset parsed):
                result = parsed.UtcDateTime;
                return true;
            default:
                result = default;
                return false;
        }
    }

    private sealed class Parser
    {
        private readonly List<Tok> _tokens;
        private readonly int _maxExpressions;
        private int _index;
        private int _count;
        private int _nesting;

        public Parser(List<Tok> tokens, SqlOptions options)
        {
            _tokens = tokens;
            _maxExpressions = Math.Min(options.MaxExpressions, SqlOptions.SupportedMaxExpressions);
        }

        private Tok Cur => _tokens[_index];

        private Tok Advance() => _tokens[_index++];

        private void Count()
        {
            if (++_count > _maxExpressions)
            {
                throw new SqlParseException(
                    $"Expression count exceeds the supported limit of {_maxExpressions}.");
            }
        }

        private Tok Expect(TokKind kind, string what)
        {
            if (Cur.Kind != kind)
            {
                throw new SqlParseException($"Expected {what}.", Cur.Pos);
            }

            return Advance();
        }

        public SqlAction ParseAction()
        {
            var clauses = new List<Clause>();
            bool modifiesSystem = false;

            while (true)
            {
                while (Cur.Kind == TokKind.Semicolon)
                {
                    Advance();
                }

                if (Cur.Kind == TokKind.End)
                {
                    break;
                }

                Tok keyword = Cur;
                if (keyword.Kind != TokKind.Identifier)
                {
                    throw new SqlParseException("Expected 'SET' or 'REMOVE'.", keyword.Pos);
                }

                if (keyword.Text.Equals("SET", StringComparison.OrdinalIgnoreCase))
                {
                    Advance();
                    Count();
                    (bool isSystem, string target) = ParseTarget(allowSystem: true);
                    if (isSystem)
                    {
                        modifiesSystem = true;
                    }

                    if (Cur.Kind != TokKind.Operator || Cur.Text != "=")
                    {
                        throw new SqlParseException("Expected '=' after the target property.", Cur.Pos);
                    }

                    Advance();
                    Operand value = ParseAdditive();
                    clauses.Add(new Clause(isRemove: false, isSystem, target, value));
                }
                else if (keyword.Text.Equals("REMOVE", StringComparison.OrdinalIgnoreCase))
                {
                    Advance();
                    Count();
                    (_, string target) = ParseTarget(allowSystem: false);
                    clauses.Add(new Clause(isRemove: true, isSystemTarget: false, target, value: null));
                }
                else
                {
                    throw new SqlParseException("Expected 'SET' or 'REMOVE'.", keyword.Pos);
                }

                if (Cur.Kind is not TokKind.Semicolon and not TokKind.End)
                {
                    throw new SqlParseException("Expected ';' between action clauses.", Cur.Pos);
                }
            }

            if (clauses.Count == 0)
            {
                throw new SqlParseException("Expected 'SET' or 'REMOVE'.", 0);
            }

            return new SqlAction(clauses, modifiesSystem);
        }

        private (bool IsSystem, string Name) ParseTarget(bool allowSystem)
        {
            Tok first = Cur;

            if (first.Kind == TokKind.QuotedIdentifier)
            {
                Advance();
                if (Cur.Kind == TokKind.Dot)
                {
                    throw new SqlParseException("Unexpected '.' after quoted identifier.", Cur.Pos);
                }

                return (false, first.Text);
            }

            if (first.Kind != TokKind.Identifier)
            {
                throw new SqlParseException("Expected a property name.", first.Pos);
            }

            Advance();

            if (Cur.Kind == TokKind.Dot)
            {
                if (first.Text.Equals("sys", StringComparison.OrdinalIgnoreCase))
                {
                    if (!allowSystem)
                    {
                        throw new SqlParseException(
                            "REMOVE supports user properties only; 'sys.*' properties cannot be removed.",
                            first.Pos);
                    }

                    Advance(); // '.'
                    if (Cur.Kind is not (TokKind.QuotedIdentifier or TokKind.Identifier))
                    {
                        throw new SqlParseException("Expected a property name after 'sys.'.", first.Pos);
                    }

                    Tok sysName = Cur;
                    if (sysName.Kind == TokKind.Identifier && Lexer.IsReservedKeyword(sysName.Text))
                    {
                        throw new SqlParseException(
                            $"Reserved keyword '{sysName.Text}' cannot be used as an unquoted property name.",
                            sysName.Pos);
                    }

                    if (!WritableSystemProperties.TryGetValue(sysName.Text, out string? canonical))
                    {
                        throw new SqlParseException(
                            $"System property 'sys.{sysName.Text}' is read-only or not supported in SET.",
                            sysName.Pos);
                    }

                    Advance();
                    return (true, canonical);
                }

                if (!first.Text.Equals("user", StringComparison.OrdinalIgnoreCase))
                {
                    throw new SqlParseException(
                        allowSystem
                            ? $"Unknown property scope '{first.Text}'; expected 'sys' or 'user'."
                            : $"Unknown property scope '{first.Text}'; expected 'user'.",
                        first.Pos);
                }

                Advance(); // '.'
                if (Cur.Kind is not (TokKind.QuotedIdentifier or TokKind.Identifier))
                {
                    throw new SqlParseException("Expected a property name after 'user.'.", first.Pos);
                }

                Tok name = Cur;
                if (name.Kind == TokKind.Identifier && Lexer.IsReservedKeyword(name.Text))
                {
                    throw new SqlParseException(
                        $"Reserved keyword '{name.Text}' cannot be used as an unquoted property name.",
                        name.Pos);
                }

                Advance();
                return (false, name.Text);
            }

            if (Lexer.IsReservedKeyword(first.Text))
            {
                throw new SqlParseException(
                    $"Reserved keyword '{first.Text}' cannot be used as an unquoted property name.",
                    first.Pos);
            }

            return (false, first.Text);
        }

        private Operand ParseAdditive()
        {
            Operand left = ParseMultiplicative();
            while (Cur.Kind == TokKind.Operator && Cur.Text is "+" or "-")
            {
                string op = Advance().Text;
                Count();
                Operand right = ParseMultiplicative();
                Operand l = left, r = right;
                left = Operand.Computed((sys, usr) => SqlExpressions.Binary(op, l.Resolve(sys, usr), r.Resolve(sys, usr)));
            }

            return left;
        }

        private Operand ParseMultiplicative()
        {
            Operand left = ParseUnary();
            while (Cur.Kind == TokKind.Operator && Cur.Text is "*" or "/" or "%")
            {
                string op = Advance().Text;
                Count();
                Operand right = ParseUnary();
                Operand l = left, r = right;
                left = Operand.Computed((sys, usr) => SqlExpressions.Binary(op, l.Resolve(sys, usr), r.Resolve(sys, usr)));
            }

            return left;
        }

        private Operand ParseUnary()
        {
            if (Cur.Kind == TokKind.Operator && Cur.Text is "+" or "-")
            {
                Tok sign = Advance();
                if (Cur.Kind == TokKind.Number)
                {
                    Tok num = Advance();
                    return Operand.LiteralValue(Lexer.ParseSignedNumber(sign.Text, num));
                }

                if (Cur.Kind == TokKind.Operator && Cur.Text is "+" or "-")
                {
                    throw new SqlParseException("Expected an expression after unary sign.", Cur.Pos);
                }

                Operand inner = ParsePrimary();
                return Operand.Computed((sys, usr) => SqlExpressions.Unary(sign.Text, inner.Resolve(sys, usr)));
            }

            return ParsePrimary();
        }

        private Operand ParsePrimary()
        {
            if (Cur.Kind == TokKind.LParen)
            {
                int parenPos = Cur.Pos;
                if (++_nesting > MaximumNesting)
                {
                    throw new SqlParseException(
                        $"Parenthesis nesting exceeds the supported limit of {MaximumNesting}.",
                        parenPos);
                }

                Advance();
                try
                {
                    Operand inner = ParseAdditive();
                    Expect(TokKind.RParen, "')'");
                    return inner;
                }
                finally
                {
                    _nesting--;
                }
            }

            Tok t = Advance();

            switch (t.Kind)
            {
                case TokKind.String:
                    return Operand.LiteralValue(t.Text);
                case TokKind.Number:
                    return Operand.LiteralValue(t.Number);
                case TokKind.QuotedIdentifier:
                    if (Cur.Kind == TokKind.Dot)
                    {
                        throw new SqlParseException("Unexpected '.' after quoted identifier.", Cur.Pos);
                    }

                    return Operand.Property("user", t.Text);
                case TokKind.Identifier:
                    if (t.Text.Equals("NULL", StringComparison.OrdinalIgnoreCase))
                    {
                        return Operand.LiteralValue(null);
                    }

                    if (t.Text.Equals("TRUE", StringComparison.OrdinalIgnoreCase))
                    {
                        return Operand.LiteralValue(true);
                    }

                    if (t.Text.Equals("FALSE", StringComparison.OrdinalIgnoreCase))
                    {
                        return Operand.LiteralValue(false);
                    }

                    if (Cur.Kind == TokKind.LParen)
                    {
                        return SqlExpressions.ParseFunctionCall(
                            t.Text,
                            t.Pos,
                            ParseAdditive,
                            Expect,
                            () => Cur.Kind,
                            Count);
                    }

                    if (Cur.Kind == TokKind.Dot)
                    {
                        if (!t.Text.Equals("sys", StringComparison.OrdinalIgnoreCase)
                            && !t.Text.Equals("user", StringComparison.OrdinalIgnoreCase))
                        {
                            throw new SqlParseException($"Unknown property scope '{t.Text}'; expected 'sys' or 'user'.", t.Pos);
                        }

                        Advance(); // '.'
                        if (Cur.Kind is not (TokKind.QuotedIdentifier or TokKind.Identifier))
                        {
                            throw new SqlParseException("Expected a property name.", Cur.Pos);
                        }

                        Tok name = Cur;
                        if (name.Kind == TokKind.Identifier && Lexer.IsReservedKeyword(name.Text))
                        {
                            throw new SqlParseException(
                                $"Reserved keyword '{name.Text}' cannot be used as an unquoted property name.",
                                name.Pos);
                        }

                        Advance();
                        return Operand.Property(t.Text.ToLowerInvariant(), name.Text);
                    }

                    if (Lexer.IsReservedKeyword(t.Text))
                    {
                        throw new SqlParseException(
                            $"Reserved keyword '{t.Text}' cannot be used as an unquoted property name.",
                            t.Pos);
                    }

                    return Operand.Property("user", t.Text);
                default:
                    throw new SqlParseException("Expected a literal or property value.", t.Pos);
            }
        }
    }

    private sealed class Clause
    {
        public readonly bool IsRemove;
        public readonly bool IsSystemTarget;
        public readonly string Target;
        public readonly Operand? Value;

        public Clause(bool isRemove, bool isSystemTarget, string target, Operand? value)
        {
            IsRemove = isRemove;
            IsSystemTarget = isSystemTarget;
            Target = target;
            Value = value;
        }
    }
}
