using System.Collections.Frozen;
using System.Globalization;

namespace ServiceBusLite.Broker.Filters;

/// <summary>
/// A parsed SQL filter expression, evaluated against a message's system and user properties.
/// </summary>
/// <remarks>
/// Supported subset (keywords are case-insensitive; property names are case-sensitive):
/// <list type="bullet">
/// <item>Comparisons: <c>=</c>, <c>&lt;&gt;</c>, <c>!=</c>, <c>&lt;</c>, <c>&lt;=</c>, <c>&gt;</c>, <c>&gt;=</c></item>
/// <item>Logical: <c>AND</c>, <c>OR</c>, <c>NOT</c>, and parentheses. Three-valued (SQL) logic: an unknown
///       result is not a match.</item>
/// <item>Predicates: <c>LIKE</c> (<c>%</c> matches any run, <c>_</c> matches one character, <c>\</c> escapes the
///       next character), <c>[NOT] IN (...)</c>, <c>IS [NOT] NULL</c>, <c>EXISTS(property)</c>.</item>
/// <item>Properties: <c>sys.*</c> reads system properties; <c>user.*</c> or a bare name reads user properties.</item>
/// <item>Literals: single-quoted strings (<c>''</c> escapes a quote), integers, decimals, <c>TRUE</c>, <c>FALSE</c>,
///       <c>NULL</c>. Numeric literals are <c>long</c> or <c>double</c>.</item>
/// </list>
/// Examples: <c>sys.Label = 'urgent'</c>, <c>user.Priority &gt;= 3 AND user.Region IN ('eu','us')</c>,
/// <c>user.Name LIKE 'jo%' OR NOT EXISTS(user.Archived)</c>.
/// Anything outside this subset (arithmetic, functions, etc.) throws <see cref="SqlParseException"/>.
/// </remarks>
public sealed class SqlFilter
{
    private const int MaximumNesting = 64;

    private delegate bool? Pred(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user);

    private readonly Pred _eval;

    private SqlFilter(Pred eval) => _eval = eval;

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
        Pred pred = parser.ParseOr();
        parser.ExpectEnd();
        return new SqlFilter(pred);
    }

    /// <summary>
    /// Returns <c>true</c> when the message properties satisfy the filter. Unknown results are not a match.
    /// </summary>
    public bool Matches(
        IReadOnlyDictionary<string, object?> system,
        IReadOnlyDictionary<string, object?> user)
        => _eval(system, user) == true;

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

        public Pred ParseOr()
        {
            Pred left = ParseAnd();
            while (AtKeyword("OR"))
            {
                Advance();
                Count();
                Pred right = ParseAnd();
                Pred l = left, r = right;
                left = (sys, usr) => l(sys, usr) | r(sys, usr); // nullable | is SQL OR
            }
            return left;
        }

        public Pred ParseAnd()
        {
            Pred left = ParseNot();
            while (AtKeyword("AND"))
            {
                Advance();
                Count();
                Pred right = ParseNot();
                Pred l = left, r = right;
                left = (sys, usr) => l(sys, usr) & r(sys, usr); // nullable & is SQL AND
            }
            return left;
        }

        public Pred ParseNot()
        {
            int count = 0;
            while (AtKeyword("NOT"))
            {
                Advance();
                Count();
                count++;
            }
            Pred result = ParsePrimary();
            while (count-- > 0)
            {
                Pred inner = result;
                result = (sys, usr) => !inner(sys, usr); // nullable ! is SQL NOT
            }
            return result;
        }

        public Pred ParsePrimary()
        {
            if (Cur.Kind == TokKind.LParen)
            {
                if (++_nesting > MaximumNesting)
                {
                    throw new SqlParseException($"Parenthesis nesting exceeds the supported limit of {MaximumNesting}.", Cur.Pos);
                }

                Advance();
                try
                {
                    Pred inner = ParseOr();
                    Expect(TokKind.RParen, "')'");
                    return inner;
                }
                finally
                {
                    _nesting--;
                }
            }
            return ParsePredicate();
        }

        private Pred ParsePredicate()
        {
            Count();

            if (AtKeyword("EXISTS"))
            {
                Advance();
                Expect(TokKind.LParen, "'(' after EXISTS");
                Operand operand = ParsePropertyOperand();
                Expect(TokKind.RParen, "')'");
                return (sys, usr) => operand.Resolve(sys, usr).Exists;
            }

            Operand left = ParseOperand();

            if (Cur.Kind == TokKind.Operator)
            {
                string op = Advance().Text;
                if (!IsComparison(op))
                {
                    throw new SqlParseException($"Operator '{op}' is not supported.", Cur.Pos);
                }

                Operand right = ParseOperand();
                return (sys, usr) => Compare(op, left.Resolve(sys, usr), right.Resolve(sys, usr));
            }

            if (AtKeyword("LIKE") || AtKeyword("NOT") && AtKeyword(1, "LIKE"))
            {
                bool negated = false;
                if (AtKeyword("NOT")) { Advance(); negated = true; }
                ExpectKeyword("LIKE");
                string pattern = Expect(TokKind.String, "a string pattern after LIKE").Text;
                ValidateLikePattern(pattern);
                return (sys, usr) => Like(left.Resolve(sys, usr), pattern, negated);
            }

            if (AtKeyword("IN") || AtKeyword("NOT") && AtKeyword(1, "IN"))
            {
                bool negated = false;
                if (AtKeyword("NOT")) { Advance(); negated = true; }
                ExpectKeyword("IN");
                Expect(TokKind.LParen, "'(' after IN");

                var list = new List<Operand>();
                while (true)
                {
                    list.Add(ParseOperand());
                    if (Cur.Kind != TokKind.Comma)
                    {
                        break;
                    }

                    Advance();
                }

                Expect(TokKind.RParen, "')'");
                if (list.All(item => item.Source is null))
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

                        if (IsNumeric(item.Literal))
                        {
                            hasNumeric = true;
                        }

                        values.Add(item.Literal);
                    }

                    var literals = values.ToFrozenSet(SqlLiteralComparer.Instance);
                    return (sys, usr) =>
                        InLiterals(left.Resolve(sys, usr), literals, hasNull, hasNumeric, negated);
                }

                return (sys, usr) => In(left.Resolve(sys, usr), list, negated, sys, usr);
            }

            if (AtKeyword("IS"))
            {
                Advance();
                bool negated = false;
                if (AtKeyword("NOT")) { Advance(); negated = true; }
                ExpectKeyword("NULL");
                return (sys, usr) => IsNull(left.Resolve(sys, usr), negated);
            }

            throw new SqlParseException("Unsupported or malformed expression.", Cur.Pos);
        }

        private Operand ParseOperand()
        {
            if (Cur.Kind == TokKind.Identifier)
            {
                string text = Cur.Text;
                if (text.Equals("NULL", StringComparison.OrdinalIgnoreCase)) { Advance(); return Operand.LiteralValue(null); }
                if (text.Equals("TRUE", StringComparison.OrdinalIgnoreCase)) { Advance(); return Operand.LiteralValue(true); }
                if (text.Equals("FALSE", StringComparison.OrdinalIgnoreCase)) { Advance(); return Operand.LiteralValue(false); }
                return ParsePropertyOperand();
            }

            if (Cur.Kind == TokKind.String)
            {
                Tok t = Advance();
                return Operand.LiteralValue(t.Text);
            }

            if (Cur.Kind == TokKind.Number)
            {
                Tok t = Advance();
                return Operand.LiteralValue(t.Number);
            }

            throw new SqlParseException("Expected a property name or literal.", Cur.Pos);
        }

        private Operand ParsePropertyOperand()
        {
            Tok first = Expect(TokKind.Identifier, "a property name");

            if (Cur.Kind == TokKind.Dot
                && (first.Text.Equals("sys", StringComparison.OrdinalIgnoreCase)
                    || first.Text.Equals("user", StringComparison.OrdinalIgnoreCase)))
            {
                Advance(); // '.'
                Tok name = Expect(TokKind.Identifier, "a property name");
                return Operand.Property(first.Text.ToLowerInvariant(), name.Text);
            }

            return Operand.Property("user", first.Text);
        }

        private static bool IsComparison(string op) =>
            op is "=" or "<>" or "!=" or "<" or "<=" or ">" or ">=";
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

        if (IsNumeric(a) && IsNumeric(b))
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
        else
        {
            equal = false; // incompatible types never compare equal
            order = null;
        }

        return op switch
        {
            "=" => equal,
            "<>" or "!=" => !equal,
            "<" => order < 0,
            "<=" => order <= 0,
            ">" => order > 0,
            ">=" => order >= 0,
            _ => throw new SqlParseException($"Operator '{op}' is not supported."),
        };
    }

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

        if (hasNull || hasNumeric && IsNonFinite(operand.Value))
        {
            return null;
        }

        return negated;
    }

    private static bool? Like(Resolved operand, string pattern, bool negated)
    {
        if (!operand.Exists || operand.Value is null)
        {
            return null; // unknown
        }

        if (operand.Value is not string s)
        {
            return negated; // a non-string never matches LIKE
        }

        bool match = MatchLike(s, pattern);
        return negated ? !match : match;
    }

    private static bool? IsNull(Resolved operand, bool negated)
    {
        bool isNull = !operand.Exists || operand.Value is null;
        return negated ? !isNull : isNull;
    }

    private static bool IsNumeric(object value) =>
        value is byte or sbyte or short or ushort or int or uint or long or ulong or float or double or decimal;

    private static bool IsNonFinite(object value) =>
        value is double d && !double.IsFinite(d) || value is float f && !float.IsFinite(f);

    private static int? CompareNumbers(object a, object b)
    {
        if (a is long leftLong && b is long rightLong)
        {
            return leftLong.CompareTo(rightLong);
        }

        if (a is double leftDouble && b is double rightDouble && double.IsFinite(leftDouble) && double.IsFinite(rightDouble))
        {
            return leftDouble.CompareTo(rightDouble);
        }

        try
        {
            return Convert.ToDecimal(a, CultureInfo.InvariantCulture).CompareTo(Convert.ToDecimal(b, CultureInfo.InvariantCulture));
        }
        catch (OverflowException)
        {
            double da = Convert.ToDouble(a, CultureInfo.InvariantCulture);
            double db = Convert.ToDouble(b, CultureInfo.InvariantCulture);
            return double.IsFinite(da) && double.IsFinite(db) ? da.CompareTo(db) : null;
        }
    }

    private static void ValidateLikePattern(string pattern)
    {
        for (int i = 0; i < pattern.Length; i++)
        {
            if (pattern[i] == '\\')
            {
                if (i + 1 == pattern.Length)
                {
                    throw new SqlParseException("LIKE pattern ends with an escape character.");
                }

                i++;
            }
        }
    }

    private static bool MatchLike(ReadOnlySpan<char> input, ReadOnlySpan<char> pattern)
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
                if (token == '\\')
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

            if (x is string && y is string || x is bool && y is bool || IsNumeric(x) && IsNumeric(y))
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

            if (IsNumeric(obj))
            {
                try
                {
                    return Convert.ToDecimal(obj, CultureInfo.InvariantCulture).GetHashCode();
                }
                catch (OverflowException)
                {
                    return Convert.ToDouble(obj, CultureInfo.InvariantCulture).GetHashCode();
                }
            }

            return obj.GetHashCode();
        }
    }
}
