using System.Globalization;
using System.Text;

namespace ServiceBusLite.Broker.Filters;

internal enum TokKind { Identifier, QuotedIdentifier, String, Number, Operator, LParen, RParen, Comma, Semicolon, Dot, End }

internal readonly struct Tok
{
    public readonly TokKind Kind;
    public readonly string Text;    // identifier / operator text, or the unquoted string value
    public readonly object? Number; // long or double when Kind is Number
    public readonly int Pos;        // zero-based character offset

    public Tok(TokKind kind, string text, object? number, int pos)
    {
        Kind = kind;
        Text = text;
        Number = number;
        Pos = pos;
    }
}

internal static class Lexer
{
    public static List<Tok> Lex(string input)
    {
        var tokens = new List<Tok>();
        int n = input.Length;
        int i = 0;

        while (i < n)
        {
            char c = input[i];

            if (char.IsWhiteSpace(c))
            {
                i++;
                continue;
            }

            int start = i;

            if (char.IsLetter(c) || c == '_')
            {
                i++;
                while (i < n && (char.IsLetter(input[i]) || char.IsDigit(input[i]) || input[i] == '_'))
                {
                    i++;
                }

                tokens.Add(new Tok(TokKind.Identifier, input[start..i], null, start));
                continue;
            }

            if (c == '"')
            {
                i++;
                var sb = new StringBuilder();
                bool closed = false;
                while (i < n)
                {
                    if (input[i] == '"')
                    {
                        if (i + 1 < n && input[i + 1] == '"')
                        {
                            sb.Append('"');
                            i += 2;
                            continue;
                        }
                        i++;
                        closed = true;
                        break;
                    }
                    sb.Append(input[i]);
                    i++;
                }
                if (!closed)
                {
                    throw new SqlParseException("Unterminated quoted identifier.", start);
                }

                if (sb.Length == 0)
                {
                    throw new SqlParseException("Identifier cannot be empty.", start);
                }

                tokens.Add(new Tok(TokKind.QuotedIdentifier, sb.ToString(), null, start));
                continue;
            }

            if (c == '[')
            {
                i++;
                var sb = new StringBuilder();
                bool closed = false;
                while (i < n)
                {
                    if (input[i] == ']')
                    {
                        if (i + 1 < n && input[i + 1] == ']')
                        {
                            sb.Append(']');
                            i += 2;
                            continue;
                        }
                        i++;
                        closed = true;
                        break;
                    }
                    sb.Append(input[i]);
                    i++;
                }
                if (!closed)
                {
                    throw new SqlParseException("Unterminated delimited identifier.", start);
                }

                if (sb.Length == 0)
                {
                    throw new SqlParseException("Identifier cannot be empty.", start);
                }

                tokens.Add(new Tok(TokKind.QuotedIdentifier, sb.ToString(), null, start));
                continue;
            }

            if (char.IsDigit(c))
            {
                i++;
                while (i < n && char.IsDigit(input[i]))
                {
                    i++;
                }

                bool isDouble = false;
                if (i < n && input[i] == '.')
                {
                    isDouble = true;
                    i++;
                    while (i < n && char.IsDigit(input[i]))
                    {
                        i++;
                    }
                }
                if (i < n && (input[i] == 'e' || input[i] == 'E'))
                {
                    isDouble = true;
                    i++;
                    if (i < n && (input[i] == '+' || input[i] == '-'))
                    {
                        i++;
                    }

                    if (i >= n || !char.IsDigit(input[i]))
                    {
                        throw new SqlParseException("Malformed numeric literal.", start);
                    }

                    while (i < n && char.IsDigit(input[i]))
                    {
                        i++;
                    }
                }

                string text = input[start..i];
                object number;
                if (isDouble)
                {
                    if (!double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double parsed)
                        || !double.IsFinite(parsed))
                    {
                        throw new SqlParseException("Numeric literal is outside the supported finite range.", start);
                    }

                    number = parsed;
                }
                else if (long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out long l))
                {
                    number = l;
                }
                else
                {
                    if (!double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double parsed)
                        || !double.IsFinite(parsed))
                    {
                        throw new SqlParseException("Numeric literal is outside the supported finite range.", start);
                    }

                    number = parsed;
                }
                tokens.Add(new Tok(TokKind.Number, text, number, start));
                continue;
            }

            if (c == '.' && i + 1 < n && char.IsDigit(input[i + 1]))
            {
                i++; // '.'
                while (i < n && char.IsDigit(input[i]))
                {
                    i++;
                }

                if (i < n && (input[i] == 'e' || input[i] == 'E'))
                {
                    i++;
                    if (i < n && (input[i] == '+' || input[i] == '-'))
                    {
                        i++;
                    }

                    if (i >= n || !char.IsDigit(input[i]))
                    {
                        throw new SqlParseException("Malformed numeric literal.", start);
                    }

                    while (i < n && char.IsDigit(input[i]))
                    {
                        i++;
                    }
                }

                string text = input[start..i];
                if (!double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double parsed)
                    || !double.IsFinite(parsed))
                {
                    throw new SqlParseException("Numeric literal is outside the supported finite range.", start);
                }

                tokens.Add(new Tok(TokKind.Number, text, parsed, start));
                continue;
            }

            if (c == '\'')
            {
                i++;
                var sb = new StringBuilder();
                bool closed = false;
                while (i < n)
                {
                    if (input[i] == '\'')
                    {
                        if (i + 1 < n && input[i + 1] == '\'')
                        {
                            sb.Append('\'');
                            i += 2;
                            continue;
                        }
                        i++;
                        closed = true;
                        break;
                    }
                    sb.Append(input[i]);
                    i++;
                }
                if (!closed)
                {
                    throw new SqlParseException("Unterminated string literal.", start);
                }

                tokens.Add(new Tok(TokKind.String, sb.ToString(), null, start));
                continue;
            }

            if (c is '<' or '>' or '=' or '!')
            {
                bool two =
                    c == '<' && i + 1 < n && input[i + 1] is '>' or '=' ||
                    c == '>' && i + 1 < n && input[i + 1] == '=' ||
                    c == '!' && i + 1 < n && input[i + 1] == '=';

                string op;
                if (two)
                {
                    op = input.Substring(i, 2);
                    i += 2;
                }
                else if (c == '!')
                {
                    throw new SqlParseException("Unexpected character '!'.", i);
                }
                else
                {
                    op = c.ToString();
                    i++;
                }

                tokens.Add(new Tok(TokKind.Operator, op, null, start));
                continue;
            }

            if (c is '+' or '-' or '*' or '/' or '%')
            {
                tokens.Add(new Tok(TokKind.Operator, c.ToString(), null, start));
                i++;
                continue;
            }

            switch (c)
            {
                case '(':
                    tokens.Add(new Tok(TokKind.LParen, "(", null, start));
                    i++;
                    continue;
                case ')':
                    tokens.Add(new Tok(TokKind.RParen, ")", null, start));
                    i++;
                    continue;
                case ',':
                    tokens.Add(new Tok(TokKind.Comma, ",", null, start));
                    i++;
                    continue;
                case ';':
                    tokens.Add(new Tok(TokKind.Semicolon, ";", null, start));
                    i++;
                    continue;
                case '.':
                    tokens.Add(new Tok(TokKind.Dot, ".", null, start));
                    i++;
                    continue;
            }

            throw new SqlParseException($"Unexpected character '{c}'.", i);
        }

        tokens.Add(new Tok(TokKind.End, string.Empty, null, n));
        return tokens;
    }

    /// <summary>
    /// Applies a unary <c>+</c> or <c>-</c> sign to an unsigned numeric token, returning a
    /// <see cref="long"/> where possible (including <see cref="long.MinValue"/>) or a
    /// floating-point <see cref="double"/> otherwise.
    /// </summary>
    internal static object ParseSignedNumber(string sign, Tok numberToken)
    {
        string text = sign == "-" ? "-" + numberToken.Text : numberToken.Text;
        bool isInteger = !numberToken.Text.Contains('.')
            && !numberToken.Text.Contains('e', StringComparison.OrdinalIgnoreCase);

        if (isInteger
            && long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long value))
        {
            return value;
        }

        if (!double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double parsed)
            || !double.IsFinite(parsed))
        {
            throw new SqlParseException("Numeric literal is outside the supported finite range.", numberToken.Pos);
        }

        return parsed;
    }

    /// <summary>Returns <c>true</c> when <paramref name="text"/> names a reserved SQL keyword.</summary>
    internal static bool IsReservedKeyword(string text) =>
        text.Equals("AND", StringComparison.OrdinalIgnoreCase)
        || text.Equals("OR", StringComparison.OrdinalIgnoreCase)
        || text.Equals("NOT", StringComparison.OrdinalIgnoreCase)
        || text.Equals("LIKE", StringComparison.OrdinalIgnoreCase)
        || text.Equals("ESCAPE", StringComparison.OrdinalIgnoreCase)
        || text.Equals("IN", StringComparison.OrdinalIgnoreCase)
        || text.Equals("IS", StringComparison.OrdinalIgnoreCase)
        || text.Equals("NULL", StringComparison.OrdinalIgnoreCase)
        || text.Equals("TRUE", StringComparison.OrdinalIgnoreCase)
        || text.Equals("FALSE", StringComparison.OrdinalIgnoreCase)
        || text.Equals("EXISTS", StringComparison.OrdinalIgnoreCase);
}
