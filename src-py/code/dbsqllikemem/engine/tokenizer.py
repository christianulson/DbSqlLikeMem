"""SQL tokenizer for the native engine.

The tokenizer keeps the original spelling of every token so error messages and
column aliases can preserve the user's casing.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
import re


class TokenKind(StrEnum):
    """Identify the lexical category of a token."""

    IDENTIFIER = "identifier"
    KEYWORD = "keyword"
    NUMBER = "number"
    STRING = "string"
    PARAMETER = "parameter"
    OPERATOR = "operator"
    LPAREN = "("
    RPAREN = ")"
    LBRACKET = "["
    RBRACKET = "]"
    COMMA = ","
    DOT = "."
    SEMICOLON = ";"
    EOF = "eof"


@dataclass(frozen=True, slots=True)
class Token:
    """Represent one lexical token and its source position."""

    kind: TokenKind
    value: object
    text: str
    position: int
    quoted: bool = False

    def is_keyword(self, *names: str) -> bool:
        """Return whether the token is one of the supplied keywords."""

        return self.kind is TokenKind.KEYWORD and self.text.upper() in {name.upper() for name in names}

    def is_operator(self, *names: str) -> bool:
        """Return whether the token is one of the supplied operators."""

        return self.kind is TokenKind.OPERATOR and self.text in names

    def __repr__(self) -> str:
        return f"Token({self.kind.name}, {self.text!r}, pos={self.position})"


KEYWORDS = frozenset({
    "ADD",
    "ALL",
    "ALTER",
    "AND",
    "ANY",
    "AS",
    "ASC",
    "AFTER",
    "AGAINST",
    "APPLY",
    "AUTOINCREMENT",
    "ACTION",
    "BEGIN",
    "BETWEEN",
    "BEFORE",
    "BY",
    "CACHE",
    "CASCADE",
    "CASE",
    "CAST",
    "CALL",
    "CHECK",
    "COLUMN",
    "COLUMNS",
    "COMMIT",
    "CONSTRAINT",
    "CONFLICT",
    "CONVERT",
    "CREATE",
    "CROSS",
    "CURRENT",
    "CYCLE",
    "DEFAULT",
    "DELETE",
    "DESC",
    "DISTINCT",
    "DO",
    "DROP",
    "DUPLICATE",
    "EACH",
    "ELSE",
    "END",
    "ESCAPE",
    "EXCEPT",
    "EXECUTE",
    "EXISTS",
    "FALSE",
    "FETCH",
    "FIRST",
    "FOREIGN",
    "FOR",
    "FROM",
    "FULL",
    "FUNCTION",
    "FOLLOWING",
    "GROUP",
    "GROUPS",
    "HAVING",
    "IDENTITY",
    "IF",
    "IGNORE",
    "IN",
    "INDEX",
    "INNER",
    "INSERT",
    "INTERSECT",
    "INTO",
    "IS",
    "INCREMENT",
    "INSTEAD",
    "JOIN",
    "JSON",
    "KEY",
    "LAST",
    "LESS",
    "LANGUAGE",
    "LEFT",
    "LIKE",
    "LIMIT",
    "MAXVALUE",
    "MATCH",
    "MERGE",
    "MATCHED",
    "MINVALUE",
    "NO",
    "NEXT",
    "NOT",
    "NOTHING",
    "NULL",
    "NULLS",
    "OF",
    "OFFSET",
    "ON",
    "ONLY",
    "OR",
    "ORDER",
    "OUTER",
    "OVER",
    "PARTITION",
    "PARTITIONS",
    "PATH",
    "PERCENT",
    "PIVOT",
    "PRECEDING",
    "PREVIOUS",
    "PRIMARY",
    "RECURSIVE",
    "RECREATE",
    "REFERENCES",
    "REGEXP",
    "RELEASE",
    "RENAME",
    "REPLACE",
    "RESTART",
    "RESTRICT",
    "RETURN",
    "RETURNS",
    "RETURNING",
    "RIGHT",
    "RLIKE",
    "ROLLBACK",
    "ROW",
    "ROWS",
    "SAVEPOINT",
    "SCHEMA",
    "SEQUENCE",
    "SELECT",
    "SET",
    "SKIP",
    "START",
    "TABLE",
    "TEMP",
    "TEMPORARY",
    "THAN",
    "THEN",
    "TO",
    "TOP",
    "TRANSACTION",
    "TRIGGER",
    "TRUE",
    "TRUNCATE",
    "TRY_CAST",
    "UNION",
    "UNBOUNDED",
    "UNIQUE",
    "UNPIVOT",
    "UPDATE",
    "USING",
    "VALUE",
    "VALUES",
    "VIEW",
    "WHEN",
    "WHERE",
    "WITH",
    "WITHOUT",
    "WORK",
})

_OPERATORS = (
    "<=>",
    "->>",
    ">=",
    "<=",
    "<>",
    "!=",
    "||",
    "->",
    ":=",
    "::",
    "=",
    "<",
    ">",
    "+",
    "-",
    "*",
    "/",
    "%",
    "!",
    "~",
    "&",
    "|",
    "^",
)
_OPERATOR_SET = frozenset(_OPERATORS)
_NUMBER = re.compile(
    r"(?:0[xX][0-9a-fA-F]+|(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?)"
)
_WORD_START = re.compile(r"[^\W\d]", re.UNICODE)
_WORD_PART = re.compile(r"\w", re.UNICODE)


class TokenizeError(ValueError):
    """Report invalid lexical input before statement parsing starts."""


def tokenize(
    sql: str,
    *,
    backslash_escapes: bool = False,
    double_quote_identifiers: bool = True,
    backtick_identifiers: bool = True,
    bracket_identifiers: bool = True,
    hash_comments: bool = False,
    hash_identifiers: bool = False,
) -> list[Token]:
    """Split SQL text into tokens.

    Parameters control provider-specific lexical rules. The default matches the
    ANSI/SQLite behavior; MySQL enables backslash escapes and hash comments.
    """

    tokens: list[Token] = []
    index = 0
    length = len(sql)
    positional_index = 0

    def add(kind: TokenKind, value: object, text: str, position: int, quoted: bool = False) -> None:
        tokens.append(Token(kind, value, text, position, quoted))

    while index < length:
        char = sql[index]

        if char.isspace():
            index += 1
            continue

        if sql.startswith("--", index):
            newline = sql.find("\n", index + 2)
            index = length if newline < 0 else newline + 1
            continue

        if sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            if end < 0:
                raise TokenizeError(f"Unterminated comment at position {index}")
            index = end + 2
            continue

        if hash_comments and char == "#":
            newline = sql.find("\n", index + 1)
            index = length if newline < 0 else newline + 1
            continue

        if char == "_" and (introducer := re.match(r"_[A-Za-z][A-Za-z0-9]*", sql[index:])):
            quote_index = index + len(introducer.group(0))
            if quote_index < length and sql[quote_index] in {"'", '"'}:
                start = index
                quote = sql[quote_index]
                value, index = _read_quoted(
                    sql, quote_index, quote, backslash_escapes
                )
                tokens.append(
                    Token(TokenKind.STRING, value, sql[start:index], start, True)
                )
                continue

        if char == "'" or (
            char in "NnEeXx" and index + 1 < length and sql[index + 1] == "'"
        ):
            prefix = ""
            quote_index = index
            if char != "'":
                prefix = char.upper()
                quote_index = index + 1
            value, index = _read_quoted(sql, quote_index, "'", backslash_escapes)
            if prefix == "X":
                try:
                    value = bytes.fromhex(str(value))
                except ValueError as error:
                    raise TokenizeError(f"Invalid hexadecimal literal at position {index}") from error
            tokens.append(Token(TokenKind.STRING, value, sql[quote_index:index], quote_index, True))
            continue

        if double_quote_identifiers and char == '"':
            start = index
            value, index = _read_quoted(sql, index, '"', False)
            tokens.append(Token(TokenKind.IDENTIFIER, value, sql[start:index], start, True))
            continue

        if double_quote_identifiers is False and char == '"':
            start = index
            value, index = _read_quoted(sql, index, '"', backslash_escapes)
            tokens.append(Token(TokenKind.STRING, value, sql[start:index], start, True))
            continue

        if backtick_identifiers and char == "`":
            start = index
            value, index = _read_quoted(sql, index, "`", False)
            tokens.append(Token(TokenKind.IDENTIFIER, value, sql[start:index], start, True))
            continue

        if hash_identifiers and char == "#":
            start = index
            while index < length and sql[index] == "#":
                index += 1
            while index < length and (sql[index].isalnum() or sql[index] in "_$"):
                index += 1
            text = sql[start:index]
            tokens.append(
                Token(TokenKind.IDENTIFIER, text, text, start)
            )
            continue

        if bracket_identifiers and char == "[":
            start = index
            end = index + 1
            value_chars: list[str] = []
            while end < length:
                if sql[end] == "]":
                    if end + 1 < length and sql[end + 1] == "]":
                        value_chars.append("]")
                        end += 2
                        continue
                    break
                value_chars.append(sql[end])
                end += 1
            if end >= length:
                raise TokenizeError(f"Unterminated identifier at position {start}")
            index = end + 1
            tokens.append(Token(TokenKind.IDENTIFIER, "".join(value_chars), sql[start:index], start, True))
            continue

        if char == "$":
            parameter = re.match(r"\$([1-9][0-9]*)", sql[index:])
            if parameter:
                text = parameter.group(0)
                tokens.append(Token(TokenKind.PARAMETER, int(parameter.group(1)) - 1, text, index))
                index += len(text)
                continue
            dollar = re.match(r"\$([A-Za-z_][A-Za-z_0-9]*)?\$", sql[index:])
            if dollar:
                tag = dollar.group(0)
                end = sql.find(tag, index + len(tag))
                if end < 0:
                    raise TokenizeError(f"Unterminated dollar-quoted string at position {index}")
                value = sql[index + len(tag):end]
                tokens.append(Token(TokenKind.STRING, value, sql[index:end + len(tag)], index, True))
                index = end + len(tag)
                continue

        if char == "?":
            start = index
            index += 1
            digits = ""
            while index < length and sql[index].isdigit():
                digits += sql[index]
                index += 1
            key = int(digits) - 1 if digits else positional_index
            if not digits:
                positional_index += 1
            tokens.append(Token(TokenKind.PARAMETER, key, sql[start:index], start))
            continue

        if char == "%":
            if sql.startswith("%s", index):
                tokens.append(Token(TokenKind.PARAMETER, positional_index, "%s", index))
                positional_index += 1
                index += 2
                continue
            named = re.match(r"%\(([A-Za-z_][A-Za-z_0-9]*)\)s", sql[index:])
            if named:
                text = named.group(0)
                tokens.append(Token(TokenKind.PARAMETER, named.group(1), text, index))
                index += len(text)
                continue

        if char == ":" and not sql.startswith("::", index):
            named = re.match(r":([A-Za-z_][A-Za-z_0-9]*)", sql[index:])
            if named:
                text = named.group(0)
                tokens.append(Token(TokenKind.PARAMETER, named.group(1), text, index))
                index += len(text)
                continue

        if char == "@":
            if sql.startswith("@@", index):
                system = re.match(r"@@[A-Za-z_][A-Za-z_0-9]*", sql[index:])
                if system:
                    text = system.group(0)
                    tokens.append(Token(TokenKind.IDENTIFIER, text, text, index))
                    index += len(text)
                    continue
            named = re.match(r"@([A-Za-z_][A-Za-z_0-9]*)", sql[index:])
            if named:
                text = named.group(0)
                tokens.append(Token(TokenKind.PARAMETER, named.group(1), text, index))
                index += len(text)
                continue

        number = _NUMBER.match(sql, index)
        if number:
            text = number.group(0)
            if text.lower().startswith("0x"):
                value: object = int(text, 16)
            elif "." in text or "e" in text.lower():
                value = Decimal(text)
            else:
                value = int(text)
            tokens.append(Token(TokenKind.NUMBER, value, text, index))
            index = number.end()
            continue

        if _WORD_START.match(char):
            start = index
            index += 1
            while index < length and (
                _WORD_PART.match(sql[index]) or sql[index] in "$#"
            ):
                index += 1
            text = sql[start:index]
            upper = text.upper()
            kind = TokenKind.KEYWORD if upper in KEYWORDS else TokenKind.IDENTIFIER
            tokens.append(Token(kind, text, text, start))
            continue

        matched = None
        for operator in _OPERATORS:
            if sql.startswith(operator, index):
                matched = operator
                break
        if matched is not None:
            tokens.append(Token(TokenKind.OPERATOR, matched, matched, index))
            index += len(matched)
            continue

        punctuation = {
            "(": TokenKind.LPAREN,
            ")": TokenKind.RPAREN,
            "[": TokenKind.LBRACKET,
            "]": TokenKind.RBRACKET,
            ",": TokenKind.COMMA,
            ".": TokenKind.DOT,
            ";": TokenKind.SEMICOLON,
        }
        kind = punctuation.get(char)
        if kind is not None:
            tokens.append(Token(kind, char, char, index))
            index += 1
            continue

        raise TokenizeError(f"Unexpected character {char!r} at position {index}")

    tokens.append(Token(TokenKind.EOF, None, "", length))
    return tokens


def _read_quoted(sql: str, index: int, quote: str, backslash_escapes: bool) -> tuple[str, int]:
    """Read a quoted value starting at ``index`` and return it with the new index."""

    assert sql[index] == quote
    index += 1
    length = len(sql)
    value: list[str] = []
    while index < length:
        char = sql[index]
        if char == quote:
            if index + 1 < length and sql[index + 1] == quote:
                value.append(quote)
                index += 2
                continue
            return "".join(value), index + 1
        if backslash_escapes and char == "\\" and index + 1 < length:
            escaped = sql[index + 1]
            escapes = {
                "0": "\0",
                "b": "\b",
                "n": "\n",
                "r": "\r",
                "t": "\t",
                "Z": "\x1a",
            }
            value.append(escapes.get(escaped, escaped))
            if escaped in {"%", "_"}:
                value.insert(len(value) - 1, "\\")
            index += 2
            continue
        value.append(char)
        index += 1
    raise TokenizeError(f"Unterminated quoted value at position {index}")


__all__ = ["KEYWORDS", "Token", "TokenKind", "TokenizeError", "tokenize"]
