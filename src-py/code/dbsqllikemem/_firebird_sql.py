"""Parse Firebird scalar expressions and lower temporal values to SQLite."""

import re

from sqlglot import exp
from sqlglot.parser import Parser
from sqlglot.tokens import TokenType


_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")
_CURRENT_TYPES = {"DATE": exp.CurrentDate, "TIME": exp.CurrentTime, "TIMESTAMP": exp.CurrentTimestamp}
_RELATIVE_CLOCKS = {
    "NOW": ("%Y-%m-%d %H:%M:%f", ()),
    "TODAY": ("%Y-%m-%d", ()),
    "TOMORROW": ("%Y-%m-%d", ("+1 day",)),
    "YESTERDAY": ("%Y-%m-%d", ("-1 day",)),
}
_SYSTEM_CLOCKS = {
    "CURRENT_DATE": _RELATIVE_CLOCKS["TODAY"],
    "CURRENT_TIME": ("%H:%M:%f", ()),
    "LOCALTIME": ("%H:%M:%f", ()),
    "CURRENT_TIMESTAMP": _RELATIVE_CLOCKS["NOW"],
    "LOCALTIMESTAMP": _RELATIVE_CLOCKS["NOW"],
}
_EXPRESSION_SCOPES = (exp.Select, exp.Insert, exp.Update, exp.Delete, exp.Values)


def _keyword_argument(parser: Parser, message: str) -> exp.Literal:
    keyword = parser._parse_id_var()
    if not isinstance(keyword, exp.Identifier) or keyword.quoted or _WORD.fullmatch(keyword.name) is None:
        parser.raise_error(message)
    return exp.Literal.string(keyword.name)


def _parse_crypt_hash(parser: Parser) -> exp.Anonymous:
    value = parser._parse_assignment()
    if value is None or not parser._match(TokenType.USING):
        parser.raise_error("CRYPT_HASH requires a value followed by USING")
    algorithm = _keyword_argument(parser, "CRYPT_HASH requires a hash algorithm")
    return exp.Anonymous(this="CRYPT_HASH", expressions=[value, algorithm])


def _parse_dateadd(parser: Parser) -> exp.Anonymous:
    amount = parser._parse_assignment()
    if amount is None:
        parser.raise_error("DATEADD requires an amount before the unit")
    unit = _keyword_argument(parser, "DATEADD requires a unit before TO")
    if not parser._match_text_seq("TO"):
        parser.raise_error("DATEADD requires TO")
    value = parser._parse_assignment()
    if value is None:
        parser.raise_error("DATEADD requires a date after TO")
    return exp.Anonymous(this="DATEADD", expressions=[unit, amount, value])


SPECIAL_FUNCTIONS = {"CRYPT_HASH": _parse_crypt_hash, "DATEADD": _parse_dateadd}


class FirebirdParser(Parser):
    """Recognize the spaced CURRENT forms in scalar expression positions."""

    def _parse_function_call(self, functions=None, anonymous=False, optional_parens=True, any_token=False):
        current, unit = self._curr, self._next
        if (
            optional_parens and not anonymous and current and unit
            and current.token_type not in (TokenType.STRING, TokenType.IDENTIFIER)
            and unit.token_type not in (TokenType.STRING, TokenType.IDENTIFIER)
            and current.text.upper() == "CURRENT"
            and unit.text.upper() in _CURRENT_TYPES
        ):
            self._advance(2)
            return self.expression(
                _CURRENT_TYPES[unit.text.upper()], comments=[*current.comments, *unit.comments],
            )
        return super()._parse_function_call(
            functions=functions, anonymous=anonymous, optional_parens=optional_parens, any_token=any_token,
        )


def _has_column_scope(node: exp.Expression) -> bool:
    parent = node.parent
    while parent is not None:
        if isinstance(parent, (exp.Update, exp.Delete, exp.Merge)):
            return True
        if isinstance(parent, exp.Select) and (parent.args.get("from_") or parent.args.get("joins")):
            return True
        if isinstance(parent, exp.CTE) or (
            isinstance(parent, exp.Subquery) and isinstance(parent.parent, (exp.From, exp.Join))
        ):
            return False
        parent = parent.parent
    return False


def _clock_for(node: exp.Expression):
    if isinstance(node, exp.Literal) and node.is_string:
        return _RELATIVE_CLOCKS.get(node.this.strip().upper())
    if isinstance(node, exp.Column) and len(node.parts) == 1 and isinstance(node.this, exp.Identifier):
        if node.this.quoted:
            return None
        name = node.name.upper()
        clock = _RELATIVE_CLOCKS.get(name) or _SYSTEM_CLOCKS.get(name)
        return clock if clock is not None and not _has_column_scope(node) else None
    if isinstance(node, exp.Func) and not isinstance(node, exp.Anonymous) and not any(node.args.values()):
        return _SYSTEM_CLOCKS.get(node.sql_name())
    return None


def normalize_temporal_expressions(statement: exp.Expression) -> None:
    """Translate Firebird's local clock expressions within queries and DML."""
    for node in list(statement.walk()):
        clock = _clock_for(node)
        if clock is None or node.find_ancestor(*_EXPRESSION_SCOPES) is None:
            continue
        pattern, modifiers = clock
        updated = exp.Anonymous(
            this="STRFTIME",
            expressions=[exp.Literal.string(value) for value in (pattern, "now", "localtime", *modifiers)],
        )
        if isinstance(node.parent, exp.Select) and node.arg_key == "expressions":
            if isinstance(node, exp.Column):
                updated = exp.alias_(updated, node.name, quoted=True)
            elif isinstance(node, exp.Func):
                updated = exp.alias_(updated, node.sql_name(), quoted=True)
        node.replace(updated)
