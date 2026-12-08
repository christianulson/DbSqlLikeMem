namespace DbSqlLikeMem;

internal sealed class SqlTokenizer
{
    private readonly string _sql;
    private readonly ISqlDialect _dialect;
    private static readonly string[] _jsonOperators = ["#>>", "->>", "#>", "->"];
    private readonly HashSet<string> _operatorSet;
    private int _pos;

    /// <summary>
    /// EN: Implements SqlTokenizer.
    /// PT-br: Implementa SqlTokenizer.
    /// </summary>
    public SqlTokenizer(string sql, ISqlDialect dialect)
    {
        _sql = sql ?? throw new ArgumentNullException(nameof(sql));
        _dialect = dialect;
        _operatorSet = [.. dialect.Operators];
    }

    /// <summary>
    /// EN: Implements Tokenize.
    /// PT-br: Implementa Tokenize.
    /// </summary>
    public IReadOnlyList<SqlToken> Tokenize()
    {
        var tokens = new List<SqlToken>(Math.Max(8, _sql.Length / 8));

        while (!Eof)
        {
            SkipWhiteSpace();
            if (Eof) break;

            var ch = Peek();

            // --- comentários: -- linha e /* bloco */
            if (TrySkipComment())
                continue;

            if (ch == '\\' && _dialect.IsStringQuote(Peek(1)))
            {
                Read(); // consume escape char before string literal
                tokens.Add(ReadString(escapedOpeningQuote: true));
                continue;
            }

            if ((ch == 'N' || ch == 'n') && _dialect.IsStringQuote(Peek(1)))
            {
                Read(); // Unicode string prefix
                tokens.Add(ReadString());
                continue;
            }

            if (ch == '_')
            {
                var savePos = _pos;
                Read();
                var identStart = _pos;
                while (!Eof && IsIdentChar(Peek())) Read();
                if (identStart < _pos && !Eof)
                {
                    if (_dialect.IsStringQuote(Peek()))
                    {
                        tokens.Add(ReadString());
                        continue;
                    }

                    if (Peek() == '\\' && _dialect.IsStringQuote(Peek(1)))
                    {
                        Read(); // consume escape char before string literal
                        tokens.Add(ReadString(escapedOpeningQuote: true));
                        continue;
                    }
                }
                _pos = savePos;
            }

            if (_dialect.IsStringQuote(ch))
            {
                tokens.Add(ReadString());
                continue;
            }

            if (RemainingSpan.StartsWith("::", StringComparison.Ordinal)
                && _operatorSet.Contains("::"))
            {
                var start = _pos;
                _pos += 2;
                tokens.Add(new SqlToken(SqlTokenKind.Operator, "::", start));
                continue;
            }

            if (TryReadSqlServerSystemVariable(out var systemVariable))
            {
                tokens.Add(systemVariable);
                continue;
            }

            if (_dialect.IsParameterPrefix(ch)
                && !(ch == '@' && Peek(1) == '@' && _operatorSet.Contains("@@")))
            {
                tokens.Add(ReadParameter());
                continue;
            }

            if (char.IsDigit(ch) || (ch == '-' && char.IsDigit(Peek(1))))
            {
                tokens.Add(ReadNumber());
                continue;
            }

            // If we see an identifier quote that the current dialect does not allow,
            // fail fast with a clear error instead of tokenizing a confusing sequence.
            if ((ch == '`' || ch == '[' || ch == '"')
                && !_dialect.TryGetIdentifierQuote(ch, out _)
                && !_dialect.IsStringQuote(ch)
                && !_dialect.AllowsParserCrossDialectQuotedIdentifiers)
                throw SqlUnsupported.NotSupported(_dialect, $"alias/identificadores com '{ch}'");

            if (IsIdentStart(ch) || IsStartOfQuotedIdentifier(ch))
            {
                tokens.Add(ReadIdentifierOrKeyword());
                continue;
            }

            if (TryReadOperator(out var op))
            {
                tokens.Add(op);
                continue;
            }

            tokens.Add(new SqlToken(SqlTokenKind.Symbol, Read().ToString(), _pos - 1));
        }

        tokens.Add(SqlToken.EOF);
        return tokens;
    }

    private bool IsStartOfQuotedIdentifier(char ch)
        => TryGetIdentifierQuote(ch, out _);

    private bool TryGetIdentifierQuote(char begin, out SqlQuotePair pair)
    {
        if (_dialect.TryGetIdentifierQuote(begin, out pair))
            return true;

        if (!_dialect.AllowsParserCrossDialectQuotedIdentifiers)
        {
            pair = default;
            return false;
        }

        // Parser em modo compatível: aceita aspas de outros dialetos para round-trip.
        if (begin == '`')
        {
            pair = new SqlQuotePair('`', '`');
            return true;
        }

        if (begin == '[')
        {
            pair = new SqlQuotePair('[', ']');
            return true;
        }

        if (begin == '"' && !_dialect.IsStringQuote(begin))
        {
            pair = new SqlQuotePair('"', '"');
            return true;
        }

        pair = default;
        return false;
    }


    private bool TryReadSqlServerSystemVariable(out SqlToken token)
    {
        token = default;

        if (!_dialect.SupportsDoubleAtIdentifierSyntax)
            return false;

        if (Peek() != '@' || Peek(1) != '@' || !IsIdentStart(Peek(2)))
            return false;

        var startPos = _pos;
        Read(); // @
        Read(); // @

        while (!Eof && IsIdentChar(Peek()))
            Read();

        token = new SqlToken(SqlTokenKind.Identifier, _sql[startPos.._pos], startPos);
        return true;
    }

    private SqlToken ReadString(bool escapedOpeningQuote = false)
    {
        // IMPORTANT: Token.Text for strings must be the logical value WITHOUT quotes.
        // Quotes are syntax and must not leak into LiteralExpr.Value.
        var quote = Read();
        var startPos = _pos - 1;

        var sb = new StringBuilder(16);

        while (!Eof)
        {
            var ch = Read();

            if (_dialect.StringEscapeStyle == SqlStringEscapeStyle.backslash && ch == '\\')
            {
                // Backslash escapes the next char (including quotes and backslashes).
                if (Eof)
                    throw new InvalidOperationException($"String não fechada. pos={startPos}");

                // Some MySQL metadata sources serialize the whole string literal with escaped
                // delimiters (for example _cp850\'$[*].name\'). In that form the escaped quote
                // closes the literal instead of being appended as content.
                if (escapedOpeningQuote && Peek() == quote)
                {
                    Read(); // consume escaped closing quote
                    return new SqlToken(SqlTokenKind.String, sb.ToString(), startPos);
                }

                sb.Append(Read());
                continue;
            }

            if (ch == quote)
            {
                if (_dialect.StringEscapeStyle != SqlStringEscapeStyle.backslash)
                {
                    // Doubled quote escape: '' inside single-quoted strings (or "" inside double-quoted strings)
                    if (!Eof && Peek() == quote)
                    {
                        Read(); // consume escaped quote
                        sb.Append(quote);
                        continue;
                    }
                }

                // end of string
                return new SqlToken(SqlTokenKind.String, sb.ToString(), startPos);
            }

            sb.Append(ch);
        }

        throw new InvalidOperationException($"String não fechada. pos={startPos}");
    }
    private SqlToken ReadNumber()
    {
        var startPos = _pos;
        if (Peek() == '-') Read();

        if (Peek() == '0' && (Peek(1) == 'x' || Peek(1) == 'X'))
        {
            Read();
            Read();

            while (!Eof && IsHexDigit(Peek()))
                Read();

            return new SqlToken(SqlTokenKind.Number, RemainingSlice(startPos), startPos);
        }

        while (!Eof && char.IsDigit(Peek())) Read();

        if (!Eof && Peek() == '.')
        {
            Read();
            while (!Eof && char.IsDigit(Peek())) Read();
        }

        return new SqlToken(SqlTokenKind.Number, RemainingSlice(startPos), startPos);
    }

    private static bool IsHexDigit(char ch)
        => (ch >= '0' && ch <= '9')
            || (ch >= 'a' && ch <= 'f')
            || (ch >= 'A' && ch <= 'F');

    private SqlToken ReadParameter()
    {
        var startPos = _pos;
        Read(); // @ : ?

        // '?' sozinho conta como um parâmetro também
        while (!Eof && IsIdentChar(Peek()))
            Read();

        return new SqlToken(SqlTokenKind.Parameter, RemainingSlice(startPos), startPos);
    }

    private SqlToken ReadIdentifierOrKeyword()
    {
        var startPos = _pos;

        if (IsStartOfQuotedIdentifier(Peek()))
        {
            var open = Read();

            if (!TryGetIdentifierQuote(open, out var pair))
                throw SqlUnsupported.NotSupported(_dialect, $"alias/identificadores com '{open}'");

            char close = pair.End;

            var start = _pos;
            var sb = new StringBuilder(Math.Max(16, _sql.Length - _pos));
            while (!Eof)
            {
                var ch = Read();
                if (ch == close)
                {
                    // Escaped close?
                    if (_dialect.AllowsDoubleQuoteIdentifiers && close == '"' && !Eof && Peek() == '"')
                    {
                        Read(); // consume escaped "
                        sb.Append('"');
                        continue;
                    }
                    if (_dialect.AllowsBacktickIdentifiers && close == '`' && !Eof && Peek() == '`')
                    {
                        Read(); // consume escaped `
                        sb.Append('`');
                        continue;
                    }
                    if (_dialect.AllowsBracketIdentifiers && close == ']' && !Eof && Peek() == ']')
                    {
                        Read(); // consume escaped ]
                        sb.Append(']');
                        continue;
                    }

                    // end
                    break;
                }

                sb.Append(ch);
            }

            if (Eof && (_pos == start))
                throw new InvalidOperationException($"Identificador quoted não fechado. quote={open}");

            var name = sb.ToString();
            // NOTE: token Text should be the logical identifier name (without delimiters).
            // Delimiters are syntax and must not leak into the AST.
            // Dialect-specific acceptance is enforced by IsStartOfQuotedIdentifier.
            return new SqlToken(SqlTokenKind.Identifier, name, startPos);
        }

        Read(); // 1o char
        while (!Eof && IsIdentChar(Peek())) Read();

        var word = _sql.Substring(startPos, _pos - startPos);

        if (_dialect.IsKeyword(word))
            return new SqlToken(SqlTokenKind.Keyword, word, startPos);

        return new SqlToken(SqlTokenKind.Identifier, word, startPos);
    }

    private bool TryReadOperator(out SqlToken token)
    {
        token = default!;

        // Greedy safeguard for tokens like "<=>" even when the dialect does not
        // explicitly list the full operator (prevents tokenizing as "<=" + ">").
        var remaining = RemainingSpan;
        if (remaining.StartsWith("<=>", StringComparison.Ordinal))
        {
            var p = _pos;
            _pos += 3;
            token = new SqlToken(SqlTokenKind.Operator, "<=>", p);
            return true;
        }

        // Compat parser: operadores JSON podem ser aceitos conforme regra do dialeto.
        if (_dialect.SupportsJsonArrowOperators || _dialect.AllowsParserCrossDialectJsonOperators)
        {
            foreach (var op in _jsonOperators)
            {
                if (remaining.StartsWith(op, StringComparison.Ordinal))
                {
                    var p = _pos;
                    _pos += op.Length;
                    token = new SqlToken(SqlTokenKind.Operator, op, p);
                    return true;
                }
            }
        }

        foreach (var op in _dialect.Operators)
        {
            if (remaining.StartsWith(op, StringComparison.Ordinal))
            {
                var p = _pos;
                _pos += op.Length;
                token = new SqlToken(SqlTokenKind.Operator, op, p);
                return true;
            }
        }

        return false;
    }

    private bool Eof => _pos >= _sql.Length;
    private char Peek(int offset = 0) => _pos + offset < _sql.Length ? _sql[_pos + offset] : '\0';
    private char Read() => _sql[_pos++];
    private ReadOnlySpan<char> RemainingSpan => _sql.AsSpan(_pos);
    private string RemainingSlice(int startPos) => _sql.AsSpan(startPos, _pos - startPos).ToString();

    private void SkipWhiteSpace()
    {
        while (!Eof && char.IsWhiteSpace(Peek()))
            _pos++;
    }

    private bool IsIdentStart(char c)
        => char.IsLetter(c) || c == '_' || (_dialect.AllowsHashIdentifiers && c == '#');

    private bool IsIdentChar(char c)
        => char.IsLetterOrDigit(c) || c == '_' || c == '$' || (_dialect.AllowsHashIdentifiers && c == '#');

    private bool TrySkipComment()
    {
        if (Eof) return false;

        // -- comentário até fim da linha
        if (Peek() == '-' && Peek(1) == '-')
        {
            _pos += 2;
            while (!Eof && Peek() != '\n') _pos++;
            return true;
        }

        // /* bloco */
        if (Peek() == '/' && Peek(1) == '*')
        {
            _pos += 2;
            while (!Eof)
            {
                if (Peek() == '*' && Peek(1) == '/')
                {
                    _pos += 2;
                    break;
                }
                _pos++;
            }
            return true;
        }

        return false;
    }
}
