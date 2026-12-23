using System.Buffers;
using System.Globalization;
using System.Text;

namespace ServiceBusLite.Broker.Filters;

internal enum TokKind { Identifier, String, Number, Operator, LParen, RParen, Comma, Semicolon, Dot, End }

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
    private static readonly SearchValues<char> IdentifierStart = SearchValues.Create(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_");
    private static readonly SearchValues<char> IdentifierPart = SearchValues.Create(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_");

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

            if (IdentifierStart.Contains(c))
            {
                int partLength = input.AsSpan(start).IndexOfAnyExcept(IdentifierPart);
                i = partLength < 0 ? n : start + partLength;
                tokens.Add(new Tok(TokKind.Identifier, input[start..i], null, start));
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
}
