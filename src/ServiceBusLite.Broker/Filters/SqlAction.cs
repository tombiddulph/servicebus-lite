namespace ServiceBusLite.Broker.Filters;

/// <summary>
/// A parsed SQL rule action: one or more <c>SET userProperty = value</c> clauses separated by <c>;</c>.
/// </summary>
/// <remarks>
/// Supported subset (keywords are case-insensitive; property names are case-insensitive for lookup;
/// reserved keywords must be quoted to be used as property names):
/// <list type="bullet">
/// <item>One or more <c>SET</c> clauses separated by <c>;</c> (a trailing <c>;</c> is allowed).</item>
/// <item>Targets are user properties only: a bare name, a quoted name (<c>"..."</c> or <c>[...]</c>) or
///       <c>user.*</c>. Setting <c>sys.*</c> is rejected.</item>
/// <item>Values are literals (string, signed or unsigned number, <c>TRUE</c>, <c>FALSE</c>, <c>NULL</c>) or a
///       property reference (<c>sys.*</c>, <c>user.*</c>, or bare). A missing referenced property sets <c>null</c>.</item>
/// <item>Assignments run in order, so a later <c>SET</c> clause observes an earlier one.</item>
/// </list>
/// Example: <c>SET user.Priority = 1; SET user.Reason = 'retry'</c>.
/// </remarks>
public sealed class SqlAction
{

    private readonly IReadOnlyList<Assignment> _assignments;

    private SqlAction(IReadOnlyList<Assignment> assignments) => _assignments = assignments;

    public static SqlAction Parse(string expression) => Parse(expression, new SqlOptions());

    public static SqlAction Parse(string expression, SqlOptions options)
    {
        ArgumentNullException.ThrowIfNull(expression);
        ArgumentNullException.ThrowIfNull(options);

        if (expression.Length > Math.Min(options.MaxLength, SqlOptions.SupportedMaxLength))
        {
            throw new SqlParseException(
                $"Expression length {expression.Length} exceeds the supported limit of {Math.Min(options.MaxLength, SqlOptions.SupportedMaxLength)}.");
        }

        List<Tok> tokens = Lexer.Lex(expression);
        int i = 0;
        var assignments = new List<Assignment>();

        while (true)
        {
            while (tokens[i].Kind == TokKind.Semicolon)
            {
                i++;
            }

            if (tokens[i].Kind == TokKind.End)
            {
                break;
            }

            Tok set = tokens[i];
            if (set.Kind != TokKind.Identifier || !set.Text.Equals("SET", StringComparison.OrdinalIgnoreCase))
            {
                throw new SqlParseException("Expected 'SET'.", set.Pos);
            }

            i++;

            string target = ParseTarget(tokens, ref i);

            if (tokens[i].Kind != TokKind.Operator || tokens[i].Text != "=")
            {
                throw new SqlParseException("Expected '=' after the target property.", tokens[i].Pos);
            }

            i++;

            assignments.Add(new Assignment(target, ParseValue(tokens, ref i)));

            if (assignments.Count > Math.Min(options.MaxExpressions, SqlOptions.SupportedMaxExpressions))
            {
                throw new SqlParseException(
                    $"Expression count exceeds the supported limit of {Math.Min(options.MaxExpressions, SqlOptions.SupportedMaxExpressions)}.");
            }

            if (tokens[i].Kind is not TokKind.Semicolon and not TokKind.End)
            {
                throw new SqlParseException("Expected ';' between SET clauses.", tokens[i].Pos);
            }
        }

        if (assignments.Count == 0)
        {
            throw new SqlParseException("Expected 'SET'.", 0);
        }

        return new SqlAction(assignments);
    }

    /// <summary>
    /// Returns the user properties with the <c>SET</c> clauses applied, as a new dictionary.
    /// The input <paramref name="system"/> and <paramref name="user"/> are not modified.
    /// </summary>
    public Dictionary<string, object?> Apply(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user)
    {
        var result = new Dictionary<string, object?>(user.Count, StringComparer.Ordinal);
        foreach (var pair in user)
        {
            result[pair.Key] = pair.Value;
        }

        foreach (Assignment a in _assignments)
        {
            Resolved resolved = a.Value.Resolve(system, result);

            string? existingKey = null;
            if (!result.ContainsKey(a.Target))
            {
                foreach (string key in result.Keys)
                {
                    if (string.Equals(key, a.Target, StringComparison.OrdinalIgnoreCase))
                    {
                        existingKey = key;
                        break;
                    }
                }
            }

            result[existingKey ?? a.Target] = resolved.Value; // missing referenced property sets null
        }

        return result;
    }

    private static string ParseTarget(List<Tok> tokens, ref int i)
    {
        Tok first = tokens[i];

        if (first.Kind == TokKind.QuotedIdentifier)
        {
            i++;
            if (i < tokens.Count && tokens[i].Kind == TokKind.Dot)
            {
                throw new SqlParseException("Unexpected '.' after quoted identifier.", tokens[i].Pos);
            }

            return first.Text;
        }

        if (first.Kind != TokKind.Identifier)
        {
            throw new SqlParseException("Expected a property name.", first.Pos);
        }

        i++;

        if (i < tokens.Count && tokens[i].Kind == TokKind.Dot)
        {
            if (first.Text.Equals("sys", StringComparison.OrdinalIgnoreCase))
            {
                throw new SqlParseException(
                    "SET supports user properties only; 'sys.*' targets are not settable in this subset.",
                    first.Pos);
            }

            if (!first.Text.Equals("user", StringComparison.OrdinalIgnoreCase))
            {
                throw new SqlParseException($"Unknown property scope '{first.Text}'; expected 'user'.", first.Pos);
            }

            i++; // '.'
            if (i >= tokens.Count || tokens[i].Kind is not (TokKind.QuotedIdentifier or TokKind.Identifier))
            {
                throw new SqlParseException("Expected a property name after 'user.'.", first.Pos);
            }

            Tok name = tokens[i];
            if (name.Kind == TokKind.Identifier && Lexer.IsReservedKeyword(name.Text))
            {
                throw new SqlParseException($"Reserved keyword '{name.Text}' cannot be used as an unquoted property name.", name.Pos);
            }

            i++;
            return name.Text;
        }

        if (Lexer.IsReservedKeyword(first.Text))
        {
            throw new SqlParseException($"Reserved keyword '{first.Text}' cannot be used as an unquoted property name.", first.Pos);
        }

        return first.Text;
    }

    private static Operand ParseValue(List<Tok> tokens, ref int i)
    {
        Tok t = tokens[i++];

        if (t.Kind == TokKind.Operator && t.Text is "+" or "-")
        {
            if (i >= tokens.Count || tokens[i].Kind != TokKind.Number)
            {
                throw new SqlParseException("Expected a numeric literal after unary sign.", t.Pos);
            }

            Tok num = tokens[i++];
            return Operand.LiteralValue(Lexer.ParseSignedNumber(t.Text, num));
        }

        switch (t.Kind)
        {
            case TokKind.String:
                return Operand.LiteralValue(t.Text);
            case TokKind.Number:
                return Operand.LiteralValue(t.Number);
            case TokKind.QuotedIdentifier:
                if (i < tokens.Count && tokens[i].Kind == TokKind.Dot)
                {
                    throw new SqlParseException("Unexpected '.' after quoted identifier.", tokens[i].Pos);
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

                if (i < tokens.Count && tokens[i].Kind == TokKind.Dot)
                {
                    if (!t.Text.Equals("sys", StringComparison.OrdinalIgnoreCase)
                        && !t.Text.Equals("user", StringComparison.OrdinalIgnoreCase))
                    {
                        throw new SqlParseException($"Unknown property scope '{t.Text}'; expected 'sys' or 'user'.", t.Pos);
                    }

                    i++; // '.'
                    if (i >= tokens.Count || tokens[i].Kind is not (TokKind.QuotedIdentifier or TokKind.Identifier))
                    {
                        throw new SqlParseException("Expected a property name.", t.Pos);
                    }

                    Tok name = tokens[i];
                    if (name.Kind == TokKind.Identifier && Lexer.IsReservedKeyword(name.Text))
                    {
                        throw new SqlParseException($"Reserved keyword '{name.Text}' cannot be used as an unquoted property name.", name.Pos);
                    }

                    i++;
                    return Operand.Property(t.Text.ToLowerInvariant(), name.Text);
                }

                if (Lexer.IsReservedKeyword(t.Text))
                {
                    throw new SqlParseException($"Reserved keyword '{t.Text}' cannot be used as an unquoted property name.", t.Pos);
                }

                return Operand.Property("user", t.Text);
            default:
                throw new SqlParseException("Expected a literal or property value.", t.Pos);
        }
    }

    private sealed class Assignment
    {
        public readonly string Target;
        public readonly Operand Value;

        public Assignment(string target, Operand value)
        {
            Target = target;
            Value = value;
        }
    }
}
