using System.Collections.Frozen;
using System.Globalization;
using System.Numerics;

namespace ServiceBusLite.Broker.Filters;

/// <summary>
/// A parsed SQL filter expression, evaluated against a message's system and user properties.
/// </summary>
/// <remarks>
/// Supported subset (keywords are case-insensitive; unquoted property names are case-insensitive for lookup;
/// reserved keywords must be quoted to be used as property names):
/// <list type="bullet">
/// <item>Comparisons: <c>=</c>, <c>&lt;&gt;</c>, <c>!=</c>, <c>&lt;</c>, <c>&lt;=</c>, <c>&gt;</c>, <c>&gt;=</c>
///       over strings, booleans, numbers, <see cref="DateTime"/>/<see cref="DateTimeOffset"/>,
///       <see cref="Guid"/>, <see cref="TimeSpan"/> and <see cref="Uri"/>.</item>
/// <item>Logical: <c>AND</c>, <c>OR</c>, <c>NOT</c>, and parentheses. Three-valued (SQL) logic: an unknown
///       result is not a match.</item>
/// <item>Predicates: <c>LIKE</c> (<c>%</c> matches any run, <c>_</c> matches one character, with an optional
///       <c>ESCAPE &lt;char&gt;</c>; without <c>ESCAPE</c> there is no escape character), <c>[NOT] IN (...)</c>,
///       <c>IS [NOT] NULL</c>, <c>EXISTS(property)</c>.</item>
/// <item>Arithmetic: unary <c>+</c>/<c>-</c>, binary <c>*</c>, <c>/</c>, <c>%</c>, <c>+</c>, <c>-</c>,
///       string concatenation with <c>+</c>, null propagation, and safe division/modulo by zero.</item>
/// <item>Functions: <c>newid()</c> and <c>property(name)</c> (or <c>p(name)</c>).</item>
/// <item>Properties: <c>sys.*</c> reads system properties; <c>user.*</c> or a bare name reads user properties.
///       Names may be unquoted identifiers, double-quoted (<c>"..."</c>) or bracket-delimited (<c>[...]</c>);
///       quoted names are never treated as keywords or literals.</item>
/// <item>Literals: single-quoted strings (<c>''</c> escapes a quote), signed or unsigned integers and decimals
///       (including leading-dot forms like <c>.5</c>), <c>TRUE</c>, <c>FALSE</c>, <c>NULL</c>. Numeric literals
///       are <c>long</c> or <c>double</c>.</item>
/// </list>
/// Examples: <c>sys.Label = 'urgent'</c>, <c>(user.Priority + 1) * 2 &gt;= 6 AND user.Region IN ('eu','us')</c>,
/// <c>property('my-prop') LIKE 'jo\%' ESCAPE '\' OR NOT EXISTS(user.Archived)</c>.
/// Anything outside this subset throws <see cref="SqlParseException"/>.
/// </remarks>
public sealed class SqlFilter
{
    private const int MaximumNesting = 64;

    private delegate bool? Pred(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user);

    private readonly Pred _eval;

    private readonly string _expression;

    internal SqlIndexHint IndexHint { get; }

    private SqlFilter(Pred eval, string expression, SqlIndexHint indexHint)
    {
        _eval = eval;
        _expression = expression;
        IndexHint = indexHint;
    }

    public static SqlFilter Parse(string expression) => Parse(expression, new SqlOptions());

    public static SqlFilter Parse(string expression, SqlOptions options)
    {
        ArgumentNullException.ThrowIfNull(expression);
        ArgumentNullException.ThrowIfNull(options);

        if (expression.Length > Math.Min(options.MaxLength, SqlOptions.SupportedMaxLength))
        {
            throw new SqlParseException(
                $"Expression length {expression.Length} exceeds the supported limit of {Math.Min(options.MaxLength, SqlOptions.SupportedMaxLength)}.");
        }

        var parser = new Parser(Lexer.Lex(expression), options);
        (Pred pred, SqlIndexHint indexHint) = parser.ParseRoot();
        parser.ExpectEnd();
        return new SqlFilter(pred, expression, indexHint);
    }

    /// <summary>
    /// Returns <c>true</c> when the message properties satisfy the filter. Unknown results are not a match.
    /// </summary>
    public bool Matches(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user)
        => _eval(system, user) == true;

    /// <summary>
    /// Evaluates the filter once and records bounded predicate diagnostics without recording values.
    /// </summary>
    public SqlFilterEvaluation Explain(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user
    )
    {
        ArgumentNullException.ThrowIfNull(system);
        ArgumentNullException.ThrowIfNull(user);
        var trace = new SqlEvaluationTrace(system);
        bool? result = _eval(trace, new SqlTraceProperties(user, trace));
        return new SqlFilterEvaluation(result, trace.Comparisons, trace.Truncated,
            trace.Predicates,
            _expression
        );
    }

    private sealed class Parser
    {
        private readonly List<Tok> _tokens;
        private readonly SqlOptions _options;
        private int _index;
        private int _count;
        private int _nesting;

        public Parser(List<Tok> tokens, SqlOptions options)
        {
            _tokens = tokens;
            _options = options;
        }

        private Tok Cur => _tokens[_index];

        private Tok Advance() => _tokens[_index++];

        private void Count()
        {
            if (++_count > Math.Min(_options.MaxExpressions, SqlOptions.SupportedMaxExpressions))
            {
                throw new SqlParseException(
                    $"Expression count exceeds the supported limit of {Math.Min(_options.MaxExpressions, SqlOptions.SupportedMaxExpressions)}.");
            }
        }

        private bool AtKeyword(string keyword) => AtKeyword(0, keyword);

        private bool AtKeyword(int offset, string keyword)
        {
            int j = _index + offset;
            return j < _tokens.Count
                && _tokens[j].Kind == TokKind.Identifier
                && _tokens[j].Text.Equals(keyword, StringComparison.OrdinalIgnoreCase);
        }

        private void ExpectKeyword(string keyword)
        {
            if (!AtKeyword(keyword))
            {
                throw new SqlParseException($"Expected '{keyword}'.", Cur.Pos);
            }

            Advance();
        }

        private Tok Expect(TokKind kind, string what)
        {
            if (Cur.Kind != kind)
            {
                throw new SqlParseException($"Expected {what}.", Cur.Pos);
            }

            return Advance();
        }

        public void ExpectEnd()
        {
            if (Cur.Kind != TokKind.End)
            {
                throw new SqlParseException("Unexpected input after the end of the expression.", Cur.Pos);
            }
        }

        private readonly struct Expr
        {
            public readonly Pred? Pred;
            public readonly Operand? Value;
            public readonly int Pos;
            public readonly SqlIndexHint Hint;

            public bool IsPredicate => Pred is not null;

            private Expr(Pred? pred, Operand? value, int pos, SqlIndexHint hint)
            {
                Pred = pred;
                Value = value;
                Pos = pos;
                Hint = hint;
            }

            public static Expr FromPred(Pred pred, int pos, SqlIndexHint hint = default) => new(pred, null, pos, hint);
            public static Expr FromValue(Operand value, int pos) => new(null, value, pos, default);

            public Expr WithPos(int pos) => new(Pred, Value, pos, Hint);
        }

        public (Pred Pred, SqlIndexHint Hint) ParseRoot()
        {
            Expr expr = ParseOr();
            return (RequirePredicate(expr), expr.Hint);
        }

        private static Pred RequirePredicate(Expr expr) =>
            expr.Pred ?? throw new SqlParseException("Unsupported or malformed expression.", expr.Pos);

        private static Operand RequireValue(Expr expr) =>
            expr.Value ?? throw new SqlParseException("Expected a value expression.", expr.Pos);

        private static Pred Observe(Pred predicate, string kind, int start, int end) =>
            (sys, usr) =>
            {
                if (sys is not SqlEvaluationTrace trace)
                {
                    return predicate(sys, usr);
                }

                int readStart = trace.ReadCount;
                bool? result = predicate(sys, usr);
                trace.AddPredicate(kind, start, end, result, readStart);
                return result;
            };

        private static Pred MakeOr(Pred left, Pred right, int start, int end) =>
            (sys, usr) =>
            {
                if (sys is not SqlEvaluationTrace trace)
                {
                    bool? lv = left(sys, usr);
                    return lv == true ? true : lv | right(sys, usr);
                }

                int readStart = trace.ReadCount;
                bool? result = left(sys, usr) | right(sys, usr);
                trace.AddPredicate("OR", start, end, result, readStart);
                return result;
            };

        private static Pred MakeAnd(Pred left, Pred right, int start, int end) =>
            (sys, usr) =>
            {
                if (sys is not SqlEvaluationTrace trace)
                {
                    bool? lv = left(sys, usr);
                    return lv == false ? false : lv & right(sys, usr);
                }

                int readStart = trace.ReadCount;
                bool? result = left(sys, usr) & right(sys, usr);
                trace.AddPredicate("AND", start, end, result, readStart);
                return result;
            };

        private Expr ParseOr()
        {
            Expr left = ParseAnd();
            while (AtKeyword("OR"))
            {
                Pred l = RequirePredicate(left);
                Advance();
                Count();
                Expr right = ParseAnd();
                Pred r = RequirePredicate(right);
                SqlIndexHint hint = CombineOrHint(left.Hint, right.Hint);
                left = Expr.FromPred(
                    MakeOr(l, r, left.Pos, Cur.Pos),
                    left.Pos,
                    hint
                );
            }
            return left;
        }

        private Expr ParseAnd()
        {
            Expr left = ParseNot();
            while (AtKeyword("AND"))
            {
                Pred l = RequirePredicate(left);
                Advance();
                Count();
                Expr right = ParseNot();
                Pred r = RequirePredicate(right);
                SqlIndexHint hint = CombineAndHint(left.Hint, right.Hint);
                left = Expr.FromPred(
                    MakeAnd(l, r, left.Pos, Cur.Pos),
                    left.Pos,
                    hint
                );
            }
            return left;
        }

        private Expr ParseNot()
        {
            int startPos = Cur.Pos;
            var notPositions = new List<int>();
            while (AtKeyword("NOT"))
            {
                notPositions.Add(Cur.Pos);
                Advance();
                Count();
            }

            Expr innerExpr = ParseComparison();
            if (innerExpr.IsPredicate)
            {
                innerExpr = Expr.FromPred(
                    Observe(RequirePredicate(innerExpr), "predicate", innerExpr.Pos, Cur.Pos),
                    innerExpr.Pos,
                    innerExpr.Hint
                );
            }
            if (notPositions.Count == 0)
            {
                return innerExpr;
            }

            Pred result = RequirePredicate(innerExpr);
            for (int i = notPositions.Count - 1; i >= 0; i--)
            {
                Pred inner = result;
                result = Observe((sys, usr) => !inner(sys, usr), "NOT", notPositions[i], Cur.Pos);
            }
            return Expr.FromPred(result, startPos);
        }

        private Expr ParseComparison()
        {
            Expr leftExpr = ParseAdditive();
            if (leftExpr.IsPredicate)
            {
                return leftExpr;
            }

            Operand left = leftExpr.Value!;
            int startPos = leftExpr.Pos;

            if (Cur.Kind == TokKind.Operator && IsComparison(Cur.Text))
            {
                Count();
                string op = Advance().Text;
                Operand right = ParseValue();
                SqlIndexHint hint = ExtractComparisonHint(left, op, right);
                return Expr.FromPred((sys, usr) =>
                {
                    Resolved l = left.Resolve(sys, usr);
                    Resolved r = right.Resolve(sys, usr);
                    bool? result = Compare(op, l, r);
                    if (sys is SqlEvaluationTrace trace)
                    {
                        trace.Add(left, op, right, l, r, result);
                    }
                    return result;
                }, startPos, hint);
            }

            if (AtKeyword("LIKE") || AtKeyword("NOT") && AtKeyword(1, "LIKE"))
            {
                Count();
                bool negated = false;
                if (AtKeyword("NOT")) { Advance(); negated = true; }
                ExpectKeyword("LIKE");
                int patternPos = Cur.Pos;
                Operand patternOperand = ParseValue();
                if (patternOperand.IsLiteral && patternOperand.Literal is not string and not null)
                {
                    throw new SqlParseException("Expected a string pattern after LIKE.", patternPos);
                }

                Operand? escapeOperand = null;
                if (AtKeyword("ESCAPE"))
                {
                    Advance();
                    int escPos = Cur.Pos;
                    escapeOperand = ParseValue();
                    if (escapeOperand.IsLiteral)
                    {
                        if (escapeOperand.Literal is string escLiteral)
                        {
                            if (escLiteral.Length != 1)
                            {
                                throw new SqlParseException("LIKE ESCAPE character must be a string of length 1.", escPos);
                            }
                        }
                        else if (escapeOperand.Literal is not null)
                        {
                            throw new SqlParseException("Expected a single-character escape string after ESCAPE.", escPos);
                        }
                    }
                }

                if (patternOperand.IsLiteral && patternOperand.Literal is string patternText)
                {
                    if (escapeOperand is null)
                    {
                        return Expr.FromPred((sys, usr) => Like(left.Resolve(sys, usr), patternText, null, negated), startPos);
                    }

                    if (escapeOperand.IsLiteral && escapeOperand.Literal is string escapeText)
                    {
                        ValidateLikePattern(patternText, escapeText[0]);
                        return Expr.FromPred((sys, usr) => Like(left.Resolve(sys, usr), patternText, escapeText[0], negated), startPos);
                    }
                }

                return Expr.FromPred((sys, usr) =>
                {
                    Resolved resolvedLeft = left.Resolve(sys, usr);
                    Resolved resolvedPattern = patternOperand.Resolve(sys, usr);
                    if (!resolvedLeft.Exists || resolvedLeft.Value is null
                        || !resolvedPattern.Exists || resolvedPattern.Value is null)
                    {
                        return null;
                    }

                    if (resolvedPattern.Value is not string pattern)
                    {
                        return null;
                    }

                    char? escapeChar = null;
                    if (escapeOperand is not null)
                    {
                        Resolved resolvedEscape = escapeOperand.Resolve(sys, usr);
                        if (!resolvedEscape.Exists || resolvedEscape.Value is null)
                        {
                            return null;
                        }

                        if (resolvedEscape.Value is not string escapeValue || escapeValue.Length != 1)
                        {
                            return null;
                        }

                        if (!IsValidLikePattern(pattern, escapeValue[0]))
                        {
                            return null;
                        }

                        escapeChar = escapeValue[0];
                    }

                    if (resolvedLeft.Value is not string text)
                    {
                        return negated;
                    }

                    bool match = MatchLike(text, pattern, escapeChar);
                    return negated ? !match : match;
                }, startPos);
            }

            if (AtKeyword("IN") || AtKeyword("NOT") && AtKeyword(1, "IN"))
            {
                Count();
                bool negated = false;
                if (AtKeyword("NOT")) { Advance(); negated = true; }
                ExpectKeyword("IN");
                Expect(TokKind.LParen, "'(' after IN");

                var list = new List<Operand>();
                while (true)
                {
                    list.Add(ParseValue());
                    if (Cur.Kind != TokKind.Comma)
                    {
                        break;
                    }

                    Advance();
                }

                Expect(TokKind.RParen, "')'");
                if (list.All(item => item.IsLiteral))
                {
                    var values = new List<object>(list.Count);
                    bool hasNull = false;
                    bool hasNumeric = false;
                    foreach (Operand item in list)
                    {
                        if (item.Literal is null)
                        {
                            hasNull = true;
                            continue;
                        }

                        if (SqlExpressions.IsNumeric(item.Literal))
                        {
                            hasNumeric = true;
                        }

                        values.Add(item.Literal);
                    }

                    var literals = values.ToFrozenSet(SqlLiteralComparer.Instance);
                    return Expr.FromPred((sys, usr) =>
                        InLiterals(left.Resolve(sys, usr), literals, hasNull, hasNumeric, negated), startPos);
                }

                return Expr.FromPred((sys, usr) => In(left.Resolve(sys, usr), list, negated, sys, usr), startPos);
            }

            if (AtKeyword("IS"))
            {
                Count();
                Advance();
                bool negated = false;
                if (AtKeyword("NOT")) { Advance(); negated = true; }
                ExpectKeyword("NULL");
                return Expr.FromPred((sys, usr) => IsNull(left.Resolve(sys, usr), negated), startPos);
            }

            return leftExpr;
        }

        private Operand ParseValue() => RequireValue(ParseAdditive());

        private Expr ParseAdditive()
        {
            Expr left = ParseMultiplicative();
            while (Cur.Kind == TokKind.Operator && Cur.Text is "+" or "-")
            {
                Operand l = RequireValue(left);
                string op = Advance().Text;
                Count();
                Operand r = RequireValue(ParseMultiplicative());
                left = Expr.FromValue(
                    Operand.Computed((sys, usr) => SqlExpressions.Binary(op, l.Resolve(sys, usr), r.Resolve(sys, usr))),
                    left.Pos);
            }
            return left;
        }

        private Expr ParseMultiplicative()
        {
            Expr left = ParseUnary();
            while (Cur.Kind == TokKind.Operator && Cur.Text is "*" or "/" or "%")
            {
                Operand l = RequireValue(left);
                string op = Advance().Text;
                Count();
                Operand r = RequireValue(ParseUnary());
                left = Expr.FromValue(
                    Operand.Computed((sys, usr) => SqlExpressions.Binary(op, l.Resolve(sys, usr), r.Resolve(sys, usr))),
                    left.Pos);
            }
            return left;
        }

        private Expr ParseUnary()
        {
            if (Cur.Kind == TokKind.Operator && Cur.Text is "+" or "-")
            {
                Tok sign = Advance();
                if (Cur.Kind == TokKind.Number)
                {
                    Tok num = Advance();
                    return Expr.FromValue(Operand.LiteralValue(Lexer.ParseSignedNumber(sign.Text, num)), sign.Pos);
                }

                if (Cur.Kind == TokKind.Operator && Cur.Text is "+" or "-")
                {
                    throw new SqlParseException("Expected an expression after unary sign.", Cur.Pos);
                }

                Operand inner = RequireValue(ParsePrimary());
                return Expr.FromValue(
                    Operand.Computed((sys, usr) => SqlExpressions.Unary(sign.Text, inner.Resolve(sys, usr))),
                    sign.Pos);
            }

            return ParsePrimary();
        }

        private Expr ParsePrimary()
        {
            if (Cur.Kind == TokKind.LParen)
            {
                int parenPos = Cur.Pos;
                if (++_nesting > MaximumNesting)
                {
                    throw new SqlParseException($"Parenthesis nesting exceeds the supported limit of {MaximumNesting}.", parenPos);
                }

                Advance();
                try
                {
                    Expr inner = ParseOr();
                    Expect(TokKind.RParen, "')'");
                    return inner.WithPos(parenPos);
                }
                finally
                {
                    _nesting--;
                }
            }

            if (AtKeyword("EXISTS"))
            {
                int pos = Cur.Pos;
                Count();
                Advance();
                Expect(TokKind.LParen, "'(' after EXISTS");
                Operand operand = ParsePropertyOperand();
                Expect(TokKind.RParen, "')'");
                return Expr.FromPred((sys, usr) => operand.Resolve(sys, usr).Exists, pos);
            }

            if (Cur.Kind == TokKind.Identifier)
            {
                int pos = Cur.Pos;
                string text = Cur.Text;
                if (text.Equals("NULL", StringComparison.OrdinalIgnoreCase)) { Advance(); return Expr.FromValue(Operand.LiteralValue(null), pos); }
                if (text.Equals("TRUE", StringComparison.OrdinalIgnoreCase)) { Advance(); return Expr.FromValue(Operand.LiteralValue(true), pos); }
                if (text.Equals("FALSE", StringComparison.OrdinalIgnoreCase)) { Advance(); return Expr.FromValue(Operand.LiteralValue(false), pos); }

                if (_index + 1 < _tokens.Count && _tokens[_index + 1].Kind == TokKind.LParen)
                {
                    Tok fn = Advance();
                    return Expr.FromValue(
                        SqlExpressions.ParseFunctionCall(
                            fn.Text,
                            fn.Pos,
                            ParseValue,
                            Expect,
                            () => Cur.Kind,
                            Count),
                        fn.Pos);
                }

                return Expr.FromValue(ParsePropertyOperand(), pos);
            }

            if (Cur.Kind == TokKind.QuotedIdentifier)
            {
                int pos = Cur.Pos;
                return Expr.FromValue(ParsePropertyOperand(), pos);
            }

            if (Cur.Kind == TokKind.String)
            {
                Tok t = Advance();
                return Expr.FromValue(Operand.LiteralValue(t.Text), t.Pos);
            }

            if (Cur.Kind == TokKind.Number)
            {
                Tok t = Advance();
                return Expr.FromValue(Operand.LiteralValue(t.Number), t.Pos);
            }

            throw new SqlParseException("Expected a property name or literal.", Cur.Pos);
        }

        private Operand ParsePropertyOperand()
        {
            if (Cur.Kind == TokKind.QuotedIdentifier)
            {
                Tok quoted = Advance();
                if (Cur.Kind == TokKind.Dot)
                {
                    throw new SqlParseException("Unexpected '.' after quoted identifier.", Cur.Pos);
                }

                return Operand.Property("user", quoted.Text);
            }

            if (Cur.Kind == TokKind.Identifier)
            {
                Tok first = Advance();
                if (Cur.Kind == TokKind.Dot)
                {
                    if (!first.Text.Equals("sys", StringComparison.OrdinalIgnoreCase)
                        && !first.Text.Equals("user", StringComparison.OrdinalIgnoreCase))
                    {
                        throw new SqlParseException($"Unknown property scope '{first.Text}'; expected 'sys' or 'user'.", first.Pos);
                    }

                    Advance(); // '.'
                    if (Cur.Kind == TokKind.QuotedIdentifier)
                    {
                        return Operand.Property(first.Text.ToLowerInvariant(), Advance().Text);
                    }

                    if (Cur.Kind == TokKind.Identifier)
                    {
                        if (Lexer.IsReservedKeyword(Cur.Text))
                        {
                            throw new SqlParseException($"Reserved keyword '{Cur.Text}' cannot be used as an unquoted property name.", Cur.Pos);
                        }

                        return Operand.Property(first.Text.ToLowerInvariant(), Advance().Text);
                    }

                    throw new SqlParseException("Expected a property name.", Cur.Pos);
                }

                if (Lexer.IsReservedKeyword(first.Text))
                {
                    throw new SqlParseException($"Reserved keyword '{first.Text}' cannot be used as an unquoted property name.", first.Pos);
                }

                return Operand.Property("user", first.Text);
            }

            throw new SqlParseException("Expected a property name.", Cur.Pos);
        }

        private static bool IsComparison(string op) =>
            op is "=" or "<>" or "!=" or "<" or "<=" or ">" or ">=";

        private static SqlIndexHint ExtractComparisonHint(Operand left, string op, Operand right)
        {
            if (left.IsLiteral && right.IsLiteral)
            {
                bool? constant = Compare(op, new Resolved(true, left.Literal), new Resolved(true, right.Literal));
                return constant == true
                    ? SqlIndexHint.AlwaysTrue
                    : SqlIndexHint.AlwaysFalse;
            }

            if (op != "=")
            {
                return default;
            }

            Operand prop;
            Operand literal;
            if (left.IsProperty && right.IsLiteral)
            {
                prop = left;
                literal = right;
            }
            else if (right.IsProperty && left.IsLiteral)
            {
                prop = right;
                literal = left;
            }
            else
            {
                return default;
            }

            if (prop.Source == "sys")
            {
                if (literal.Literal is string strVal &&
                    TryNormalizeIndexedSystemProperty(prop.Name!, out string canonical))
                {
                    return new SqlIndexHint(SqlIndexKind.SystemStringEquals, canonical, strVal, 0, false, false);
                }

                return default;
            }

            return literal.Literal switch
            {
                string strVal => new SqlIndexHint(SqlIndexKind.UserStringEquals, prop.Name!, strVal, 0, false, false),
                long longVal => new SqlIndexHint(SqlIndexKind.UserInt64Equals, prop.Name!, null, longVal, false, false),
                bool boolVal => new SqlIndexHint(SqlIndexKind.UserBoolEquals, prop.Name!, null, 0, boolVal, false),
                _ => default,
            };
        }

        private static bool TryNormalizeIndexedSystemProperty(string name, out string canonical)
        {
            if (name.Equals("Subject", StringComparison.OrdinalIgnoreCase) ||
                name.Equals("Label", StringComparison.OrdinalIgnoreCase))
            {
                canonical = "Subject";
                return true;
            }

            if (name.Equals("CorrelationId", StringComparison.OrdinalIgnoreCase))
            {
                canonical = "CorrelationId";
                return true;
            }

            if (name.Equals("MessageId", StringComparison.OrdinalIgnoreCase))
            {
                canonical = "MessageId";
                return true;
            }

            if (name.Equals("SessionId", StringComparison.OrdinalIgnoreCase))
            {
                canonical = "SessionId";
                return true;
            }

            if (name.Equals("ContentType", StringComparison.OrdinalIgnoreCase))
            {
                canonical = "ContentType";
                return true;
            }

            if (name.Equals("ReplyTo", StringComparison.OrdinalIgnoreCase))
            {
                canonical = "ReplyTo";
                return true;
            }

            if (name.Equals("To", StringComparison.OrdinalIgnoreCase))
            {
                canonical = "To";
                return true;
            }

            if (name.Equals("ReplyToSessionId", StringComparison.OrdinalIgnoreCase))
            {
                canonical = "ReplyToSessionId";
                return true;
            }

            if (name.Equals("PartitionKey", StringComparison.OrdinalIgnoreCase))
            {
                canonical = "PartitionKey";
                return true;
            }

            canonical = string.Empty;
            return false;
        }

        private static SqlIndexHint CombineAndHint(SqlIndexHint left, SqlIndexHint right)
        {
            if (left.Kind == SqlIndexKind.AlwaysFalse || right.Kind == SqlIndexKind.AlwaysFalse)
            {
                return SqlIndexHint.AlwaysFalse;
            }

            if (left.Kind == SqlIndexKind.AlwaysTrue)
            {
                return right;
            }

            if (right.Kind == SqlIndexKind.AlwaysTrue)
            {
                return left;
            }

            if (left.Kind != SqlIndexKind.None)
            {
                return left with { NeedsFullCheck = true };
            }

            if (right.Kind != SqlIndexKind.None)
            {
                return right with { NeedsFullCheck = true };
            }

            return default;
        }

        private static SqlIndexHint CombineOrHint(SqlIndexHint left, SqlIndexHint right)
        {
            if (left.Kind == SqlIndexKind.AlwaysTrue || right.Kind == SqlIndexKind.AlwaysTrue)
            {
                return SqlIndexHint.AlwaysTrue;
            }

            if (left.Kind == SqlIndexKind.AlwaysFalse)
            {
                return right;
            }

            if (right.Kind == SqlIndexKind.AlwaysFalse)
            {
                return left;
            }

            return default;
        }
    }

    private static bool? Compare(string op, Resolved left, Resolved right)
    {
        if (!left.Exists || !right.Exists || left.Value is null || right.Value is null)
        {
            return null; // unknown
        }

        return CompareValues(op, left.Value, right.Value);
    }

    private static bool? CompareValues(string op, object a, object b)
    {
        bool equal;
        int? order;

        if (SqlExpressions.IsNumeric(a) && SqlExpressions.IsNumeric(b))
        {
            order = CompareNumbers(a, b);
            if (order is null)
            {
                return null;
            }

            equal = order == 0;
        }
        else if (a is string sa && b is string sb)
        {
            equal = string.Equals(sa, sb, StringComparison.Ordinal);
            order = string.CompareOrdinal(sa, sb);
        }
        else if (a is bool ba && b is bool bb)
        {
            equal = ba == bb;
            order = null;
        }
        else if ((a is DateTime or DateTimeOffset) && (b is DateTime or DateTimeOffset))
        {
            order = UtcTicks(a).CompareTo(UtcTicks(b));
            equal = order == 0;
        }
        else if (a is Guid ga && b is Guid gb)
        {
            order = ga.CompareTo(gb);
            equal = order == 0;
        }
        else if (a is TimeSpan tsa && b is TimeSpan tsb)
        {
            order = tsa.CompareTo(tsb);
            equal = order == 0;
        }
        else if (a is Uri ua && b is Uri ub)
        {
            equal = ua == ub;
            order = null;
        }
        else
        {
            equal = false; // incompatible types never compare equal
            order = null;
        }

        return op switch
        {
            "=" => equal,
            "<>" or "!=" => !equal,
            "<" => order is int c ? c < 0 : null,
            "<=" => order is int c ? c <= 0 : null,
            ">" => order is int c ? c > 0 : null,
            ">=" => order is int c ? c >= 0 : null,
            _ => throw new SqlParseException($"Operator '{op}' is not supported."),
        };
    }

    private static long UtcTicks(object value) =>
        value is DateTime dt
            ? (dt.Kind == DateTimeKind.Local ? dt.ToUniversalTime().Ticks : dt.Ticks)
            : ((DateTimeOffset)value).UtcTicks;

    private static bool? In(
        Resolved operand,
        IReadOnlyList<Operand> list,
        bool negated,
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user)
    {
        if (!operand.Exists || operand.Value is null)
        {
            return null; // unknown
        }

        bool? result = false;
        foreach (Operand item in list)
        {
            bool? cmp = Compare("=", operand, item.Resolve(system, user));
            if (cmp == true)
            {
                return negated ? false : true;
            }

            if (cmp == null)
            {
                result = null;
            }
        }

        return negated ? !result : result;
    }

    private static bool? InLiterals(
        Resolved operand,
        FrozenSet<object> literals,
        bool hasNull,
        bool hasNumeric,
        bool negated)
    {
        if (!operand.Exists || operand.Value is null)
        {
            return null; // unknown
        }

        if (literals.Contains(operand.Value))
        {
            return !negated;
        }

        if (hasNull || hasNumeric && SqlExpressions.IsNonFinite(operand.Value))
        {
            return null;
        }

        return negated;
    }

    private static bool? Like(Resolved operand, string pattern, char? escapeChar, bool negated)
    {
        if (!operand.Exists || operand.Value is null)
        {
            return null; // unknown
        }

        if (operand.Value is not string s)
        {
            return negated; // a non-string never matches LIKE
        }

        bool match = MatchLike(s, pattern, escapeChar);
        return negated ? !match : match;
    }

    private static bool? IsNull(Resolved operand, bool negated)
    {
        bool isNull = !operand.Exists || operand.Value is null;
        return negated ? !isNull : isNull;
    }

    private static int? CompareNumbers(object a, object b)
    {
        if (SqlExpressions.IsNonFinite(a) || SqlExpressions.IsNonFinite(b))
        {
            return null;
        }

        if (a is long leftLong && b is long rightLong)
        {
            return leftLong.CompareTo(rightLong);
        }

        if (a is double leftDouble && b is double rightDouble)
        {
            return leftDouble.CompareTo(rightDouble);
        }

        if (a is decimal leftDecimal && b is decimal rightDecimal)
        {
            return leftDecimal.CompareTo(rightDecimal);
        }

        if (IsFloatingPoint(a, out double floatA) && IsFloatingPoint(b, out double floatB))
        {
            return floatA.CompareTo(floatB);
        }

        bool aExact = TryToExactDecimal(a, out decimal exactA);
        bool bExact = TryToExactDecimal(b, out decimal exactB);
        if (aExact && bExact)
        {
            return exactA.CompareTo(exactB);
        }

        if (aExact && IsFloatingPoint(b, out double bValue))
        {
            return CompareDecimalAndDouble(exactA, bValue);
        }

        if (bExact && IsFloatingPoint(a, out double aValue))
        {
            return -CompareDecimalAndDouble(exactB, aValue);
        }

        return null;
    }

    private static bool IsFloatingPoint(object value, out double result)
    {
        switch (value)
        {
            case double d:
                result = d;
                return true;
            case float f:
                result = f;
                return true;
            default:
                result = 0.0;
                return false;
        }
    }

    private static bool TryToExactDecimal(object value, out decimal result)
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
            case ulong v: result = v; return true;
            case decimal v: result = v; return true;
            case float f: return TryDoubleToExactDecimal(f, out result);
            case double d: return TryDoubleToExactDecimal(d, out result);
            default:
                result = 0m;
                return false;
        }
    }

    private static bool TryDoubleToExactDecimal(double d, out decimal result)
    {
        if (!double.IsFinite(d))
        {
            result = 0m;
            return false;
        }

        if (d == 0.0)
        {
            result = 0m;
            return true;
        }

        ulong bits = BitConverter.DoubleToUInt64Bits(d);
        bool neg = (bits >> 63) != 0;
        int rawExp = (int)((bits >> 52) & 0x7FF);
        ulong frac = bits & ((1UL << 52) - 1);
        ulong mantissa = rawExp == 0 ? frac : (1UL << 52) | frac;
        int exp2 = (rawExp == 0 ? 1 : rawExp) - 1023 - 52;
        int tz = BitOperations.TrailingZeroCount(mantissa);
        mantissa >>= tz;
        exp2 += tz;

        if (exp2 >= 0)
        {
            int bitLen = 64 - BitOperations.LeadingZeroCount(mantissa) + exp2;
            if (bitLen > 96)
            {
                result = 0m;
                return false;
            }

            UInt128 scaled = (UInt128)mantissa << exp2;
            result = new decimal((int)scaled, (int)(scaled >> 32), (int)(scaled >> 64), neg, 0);
            return true;
        }

        if (exp2 >= -28)
        {
            int scale = -exp2;
            UInt128 scaled = mantissa;
            for (int k = 0; k < scale; k++)
            {
                scaled *= (UInt128)5;
            }

            if ((scaled >> 96) != UInt128.Zero)
            {
                result = 0m;
                return false;
            }

            result = new decimal((int)scaled, (int)(scaled >> 32), (int)(scaled >> 64), neg, (byte)scale);
            return true;
        }

        result = 0m;
        return false;
    }

    private static int CompareDecimalAndDouble(decimal dec, double dbl)
    {
        if (dec == 0m)
        {
            return dbl == 0.0 ? 0 : (dbl < 0.0 ? 1 : -1);
        }

        if (dbl == 0.0)
        {
            return dec < 0m ? -1 : 1;
        }

        int[] parts = decimal.GetBits(dec);
        UInt128 unscaledDec = (UInt128)(uint)parts[0]
            | ((UInt128)(uint)parts[1] << 32)
            | ((UInt128)(uint)parts[2] << 64);
        int decScale = (parts[3] >> 16) & 0xFF;
        bool decNeg = (parts[3] & int.MinValue) != 0;
        bool dblNeg = dbl < 0.0;

        ulong bits = BitConverter.DoubleToUInt64Bits(dblNeg ? -dbl : dbl);
        int rawExp = (int)((bits >> 52) & 0x7FF);
        ulong frac = bits & ((1UL << 52) - 1);
        ulong mantissa = rawExp == 0 ? frac : (1UL << 52) | frac;
        int exp2 = (rawExp == 0 ? 1 : rawExp) - 1023 - 52;
        int tz = BitOperations.TrailingZeroCount(mantissa);
        mantissa >>= tz;
        exp2 += tz;

        int topPowerOf2 = 64 - BitOperations.LeadingZeroCount(mantissa) + exp2;
        int magnitude;
        if (topPowerOf2 >= 97)
        {
            magnitude = -1; // |dbl| >= 2^96 > decimal.MaxValue >= |dec|
        }
        else if (topPowerOf2 <= -94)
        {
            magnitude = 1; // |dbl| < 2^-94 < 10^-28 <= |dec|
        }
        else if (exp2 >= 0)
        {
            BigInteger left = unscaledDec;
            BigInteger right = (new BigInteger(mantissa) << exp2) * BigInteger.Pow(10, decScale);
            magnitude = left.CompareTo(right);
        }
        else
        {
            BigInteger left = unscaledDec;
            left <<= -exp2;
            BigInteger right = new BigInteger(mantissa) * BigInteger.Pow(10, decScale);
            magnitude = left.CompareTo(right);
        }

        if (decNeg == dblNeg)
        {
            return decNeg ? -magnitude : magnitude;
        }

        return decNeg ? -1 : 1;
    }

    private static void ValidateLikePattern(string pattern, char escapeChar)
    {
        if (!IsValidLikePattern(pattern, escapeChar))
        {
            throw new SqlParseException("LIKE pattern ends with an escape character.");
        }
    }

    private static bool IsValidLikePattern(ReadOnlySpan<char> pattern, char escapeChar)
    {
        for (int i = 0; i < pattern.Length; i++)
        {
            if (pattern[i] == escapeChar)
            {
                if (i + 1 == pattern.Length)
                {
                    return false;
                }

                i++;
            }
        }

        return true;
    }

    private static bool MatchLike(ReadOnlySpan<char> input, ReadOnlySpan<char> pattern, char? escapeChar)
    {
        int inputIndex = 0;
        int patternIndex = 0;
        int starIndex = -1;
        int starInputIndex = 0;
        while (inputIndex < input.Length)
        {
            if (patternIndex < pattern.Length)
            {
                char token = pattern[patternIndex];
                if (token == '%')
                {
                    starIndex = patternIndex++;
                    starInputIndex = inputIndex;
                    continue;
                }

                bool wildcard = token == '_';
                if (escapeChar is char escape && token == escape)
                {
                    patternIndex++;
                    token = pattern[patternIndex];
                    wildcard = false;
                }

                if (wildcard || token == input[inputIndex])
                {
                    patternIndex++;
                    inputIndex++;
                    continue;
                }
            }

            if (starIndex >= 0)
            {
                patternIndex = starIndex + 1;
                inputIndex = ++starInputIndex;
                continue;
            }

            return false;
        }

        while (patternIndex < pattern.Length && pattern[patternIndex] == '%')
        {
            patternIndex++;
        }

        return patternIndex == pattern.Length;
    }

    private sealed class SqlLiteralComparer : IEqualityComparer<object>
    {
        public static readonly SqlLiteralComparer Instance = new();

        public new bool Equals(object? x, object? y)
        {
            if (x is null || y is null)
            {
                return x is null && y is null;
            }

            if (x is string && y is string || x is bool && y is bool || SqlExpressions.IsNumeric(x) && SqlExpressions.IsNumeric(y))
            {
                return CompareValues("=", x, y) == true;
            }

            if ((x is DateTime or DateTimeOffset) && (y is DateTime or DateTimeOffset)
                || x is Guid && y is Guid
                || x is TimeSpan && y is TimeSpan
                || x is Uri && y is Uri)
            {
                return CompareValues("=", x, y) == true;
            }

            return false;
        }

        public int GetHashCode(object obj)
        {
            if (obj is string text)
            {
                return StringComparer.Ordinal.GetHashCode(text);
            }

            if (obj is bool boolean)
            {
                return boolean.GetHashCode();
            }

            if (SqlExpressions.IsNumeric(obj))
            {
                if (TryToExactDecimal(obj, out decimal exact))
                {
                    return exact.GetHashCode();
                }

                double d = Convert.ToDouble(obj, CultureInfo.InvariantCulture);
                return (d == 0.0 ? 0.0 : d).GetHashCode();
            }

            if (obj is DateTime or DateTimeOffset)
            {
                return UtcTicks(obj).GetHashCode();
            }

            return obj.GetHashCode();
        }
    }
}
