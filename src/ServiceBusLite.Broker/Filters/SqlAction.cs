namespace ServiceBusLite.Broker.Filters;

/// <summary>
/// A parsed SQL rule action: one or more <c>SET userProperty = value</c> clauses separated by <c>;</c>.
/// </summary>
/// <remarks>
/// Supported subset (keywords are case-insensitive; property names are case-sensitive):
/// <list type="bullet">
/// <item>One or more <c>SET</c> clauses separated by <c>;</c> (a trailing <c>;</c> is allowed).</item>
/// <item>Targets are user properties only: a bare name or <c>user.*</c>. Setting <c>sys.*</c> is rejected.</item>
/// <item>Values are literals (string, number, <c>TRUE</c>, <c>FALSE</c>, <c>NULL</c>) or a property reference
///       (<c>sys.*</c>, <c>user.*</c>, or bare). A missing referenced property sets <c>null</c>.</item>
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
        var result = new Dictionary<string, object?>(user);
        foreach (Assignment a in _assignments)
        {
            Resolved resolved = a.Value.Resolve(system, user);
            result[a.Target] = resolved.Value; // missing referenced property sets null
        }
        return result;
    }

    private static string ParseTarget(List<Tok> tokens, ref int i)
    {
        if (tokens[i].Kind != TokKind.Identifier)
        {
            throw new SqlParseException("Expected a property name.", tokens[i].Pos);
        }

        Tok first = tokens[i++];

        if (i < tokens.Count && tokens[i].Kind == TokKind.Dot
            && (first.Text.Equals("sys", StringComparison.OrdinalIgnoreCase)
                || first.Text.Equals("user", StringComparison.OrdinalIgnoreCase)))
        {
            i++; // '.'
            if (first.Text.Equals("sys", StringComparison.OrdinalIgnoreCase))
            {
                throw new SqlParseException(
                    "SET supports user properties only; 'sys.*' targets are not settable in this subset.",
                    first.Pos);
            }

            if (i >= tokens.Count || tokens[i].Kind != TokKind.Identifier)
            {
                throw new SqlParseException("Expected a property name after 'user.'.", first.Pos);
            }

            return tokens[i++].Text;
        }

        return first.Text;
    }

    private static Operand ParseValue(List<Tok> tokens, ref int i)
    {
        Tok t = tokens[i++];

        switch (t.Kind)
        {
            case TokKind.String:
                return Operand.LiteralValue(t.Text);
            case TokKind.Number:
                return Operand.LiteralValue(t.Number);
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

                if (i < tokens.Count && tokens[i].Kind == TokKind.Dot
                    && (t.Text.Equals("sys", StringComparison.OrdinalIgnoreCase)
                        || t.Text.Equals("user", StringComparison.OrdinalIgnoreCase)))
                {
                    i++; // '.'
                    if (i >= tokens.Count || tokens[i].Kind != TokKind.Identifier)
                    {
                        throw new SqlParseException("Expected a property name.", t.Pos);
                    }

                    return Operand.Property(t.Text.ToLowerInvariant(), tokens[i++].Text);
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
