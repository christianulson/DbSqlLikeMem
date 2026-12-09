"""Parse the provider-specific SQL syntax for stored scalar function DDL."""

from dataclasses import dataclass
import re
import sqlite3

from ._sql import _FLAGS, _IDENTIFIER, _QUALIFIED, _mask, strip_comments, unquote_identifier
from .functions import FunctionDef, FunctionParameter
from .providers import Provider


_FUNCTION_WORD = re.compile(r"\bFUNCTION\b", _FLAGS)
_HEAD = re.compile(r"^\s*(CREATE|DROP|ALTER|RECREATE)(?:\s+OR\s+(REPLACE|ALTER))?\s+FUNCTION\b", _FLAGS)
_NAME = re.compile(rf"\s+({_QUALIFIED})(?=\s|\(|$)", _FLAGS)
_PARAMETER = re.compile(rf"\s*(@?{_IDENTIFIER})(?=\s|$)", _FLAGS)
_DEFAULT = re.compile(r"\bDEFAULT\b|:=|=", _FLAGS)
_IF_EXISTS = re.compile(r"\s+IF\s+EXISTS\b", _FLAGS)
_RETURNS = re.compile(r"\s*RETURNS\b", _FLAGS)
_RETURN = re.compile(r"\s*RETURN\b", _FLAGS)
_BEGIN = re.compile(r"\s*BEGIN\b", _FLAGS)
_END_BLOCK = re.compile(r"\bEND\s*$", _FLAGS)
_AS = re.compile(r"\bAS\b", _FLAGS)
_IS_OR_AS = re.compile(r"\b(?:IS|AS)\b", _FLAGS)
_INLINE_BODY = re.compile(r"\b(?:RETURN|BEGIN)\b", _FLAGS)
_PG_HEADER = re.compile(r"\b(?:AS|LANGUAGE)\b", _FLAGS)
_LANGUAGE = re.compile(r"\s*LANGUAGE\s+([A-Za-z_][A-Za-z_0-9]*)\b", _FLAGS)
_SELECT = re.compile(r"\s*SELECT\b", _FLAGS)
_BODY_LITERAL = re.compile(
    r"\s*(?:'(?P<literal>(?:''|[^'])*)'|\$(?P<tag>[A-Za-z_][A-Za-z_0-9]*)?\$(?P<body>.*?)\$(?(tag)(?P=tag)|)\$)",
    re.DOTALL,
)
_PUNCTUATION = re.compile(r"[(),]")


@dataclass(frozen=True)
class FunctionDdl:
    """Identify the function and its definition when the command creates it."""

    name: str
    definition: FunctionDef | None = None
    or_replace: bool = False
    if_exists: bool = False


def _ddl_text(sql: str, provider: Provider) -> str:
    return strip_comments(sql, provider).strip().removesuffix(";").rstrip()


def is_function_ddl(sql: str, provider: Provider) -> bool:
    """Identify routine DDL before a batch tries to bind its local parameters."""
    return _FUNCTION_WORD.search(sql) is not None and _HEAD.match(_ddl_text(sql, provider)) is not None


def _parenthesized(sql: str, masked: str, start: int) -> tuple[str, int]:
    depth = 0
    for token in _PUNCTUATION.finditer(masked, start):
        if token[0] == "(":
            depth += 1
        elif token[0] == ")":
            depth -= 1
            if depth == 0:
                return sql[start + 1:token.start()], token.end()
    raise sqlite3.ProgrammingError("Unclosed function parameter list")


def _definitions(sql: str, provider: Provider):
    if not sql.strip():
        return
    depth = start = 0
    for token in _PUNCTUATION.finditer(_mask(sql, provider)):
        if token[0] == "," and depth == 0:
            yield sql[start:token.start()]
            start = token.end()
        elif token[0] == "(":
            depth += 1
        elif token[0] == ")":
            depth -= 1
    yield sql[start:]


def _read_parameter(sql: str, provider: Provider) -> FunctionParameter:
    name = _PARAMETER.match(sql)
    if name is None:
        raise sqlite3.ProgrammingError("CREATE FUNCTION parameter requires a name")
    remainder = sql[name.end():].strip()
    if re.match(r"^(?:IN\s+OUT|OUT|INOUT|VARIADIC)\b", remainder, _FLAGS):
        raise sqlite3.NotSupportedError("CREATE FUNCTION supports scalar input parameters")
    remainder = re.sub(r"^IN\s+", "", remainder, count=1, flags=_FLAGS)
    default = _DEFAULT.search(_mask(remainder, provider))
    type_sql = remainder if default is None else remainder[:default.start()].strip()
    if not type_sql:
        raise sqlite3.ProgrammingError(f"CREATE FUNCTION parameter {name[1]!r} requires a type")
    default_sql = None if default is None else remainder[default.end():].strip()
    try:
        return FunctionParameter(unquote_identifier(name[1]), type_sql, default_sql)
    except ValueError as error:
        raise sqlite3.ProgrammingError(str(error)) from error


def _return_body(sql: str, provider: Provider, *, require_block: bool) -> str:
    if block := _BEGIN.match(sql):
        end = _END_BLOCK.search(_mask(sql, provider), block.end())
        if end is None:
            raise sqlite3.ProgrammingError("CREATE FUNCTION requires END")
        sql = sql[block.end():end.start()].strip().removesuffix(";").rstrip()
    elif require_block:
        raise sqlite3.ProgrammingError("CREATE FUNCTION requires BEGIN RETURN ... END")
    returned = _RETURN.match(sql)
    if returned is None:
        raise sqlite3.ProgrammingError("CREATE FUNCTION requires a RETURN expression")
    return sql[returned.end():].strip()


def _postgresql_body(sql: str) -> str:
    language = _LANGUAGE.match(sql)
    if language is not None:
        sql = sql[language.end():]
    entry = re.match(r"\s*AS\b", sql, _FLAGS)
    body = _BODY_LITERAL.match(sql, entry.end()) if entry is not None else None
    if body is None:
        raise sqlite3.ProgrammingError("CREATE FUNCTION in PostgreSQL requires AS with a quoted body")
    remaining = sql[body.end():]
    if language is None:
        language = _LANGUAGE.match(remaining)
        if language is not None:
            remaining = remaining[language.end():]
    if language is None or language[1].upper() != "SQL":
        raise sqlite3.NotSupportedError("CREATE FUNCTION in PostgreSQL requires LANGUAGE SQL")
    if remaining.strip():
        raise sqlite3.NotSupportedError("Unsupported clauses after the PostgreSQL function body")
    literal = body["literal"]
    selected = (body["body"] if literal is None else literal.replace("''", "'")).strip()
    select = _SELECT.match(selected)
    if select is None:
        raise sqlite3.NotSupportedError("PostgreSQL function bodies require SELECT with one scalar expression")
    return selected[select.end():].strip()


def _create_definition(sql: str, masked: str, position: int, name: str, provider: Provider) -> FunctionDef:
    style = provider.function_ddl_style
    parameters = ()
    while position < len(sql) and sql[position].isspace():
        position += 1
    if position < len(sql) and sql[position] == "(":
        declarations, position = _parenthesized(sql, masked, position)
        parameters = tuple(_read_parameter(entry, provider) for entry in _definitions(declarations, provider))
    elif style != "oracle":
        raise sqlite3.ProgrammingError("CREATE FUNCTION requires a parameter list")

    keyword = _RETURN if style == "oracle" else _RETURNS
    returned = keyword.match(masked, position)
    if returned is None:
        expected = "RETURN" if style == "oracle" else "RETURNS"
        raise sqlite3.ProgrammingError(f"CREATE FUNCTION requires {expected}")
    boundary = {"oracle": _IS_OR_AS, "inline": _INLINE_BODY, "postgresql": _PG_HEADER}.get(style, _AS)
    marker = boundary.search(masked, returned.end())
    type_sql = "" if marker is None else sql[returned.end():marker.start()].strip()
    if not type_sql:
        raise sqlite3.ProgrammingError("CREATE FUNCTION requires a return type and body")
    if re.match(r"^(?:TABLE|SETOF)\b", type_sql, _FLAGS):
        raise sqlite3.NotSupportedError("CREATE FUNCTION supports scalar return types")
    if style == "postgresql":
        body = _postgresql_body(sql[marker.start():])
    else:
        start = marker.start() if style == "inline" else marker.end()
        body = _return_body(sql[start:], provider, require_block=style == "oracle")
    try:
        return FunctionDef(name, body, parameters, type_sql)
    except ValueError as error:
        raise sqlite3.ProgrammingError(str(error)) from error


def function_ddl(sql: str, provider: Provider, version: str) -> FunctionDdl | None:
    """Read supported CREATE, CREATE OR REPLACE and DROP FUNCTION commands."""
    if not _FUNCTION_WORD.search(sql):
        return None
    sql = _ddl_text(sql, provider)
    head = _HEAD.match(sql)
    if head is None:
        return None
    action = head[1].upper()
    modifier = (head[2] or "").upper()
    operation = action + (f" OR {modifier}" if modifier else "") + " FUNCTION"
    if action not in {"CREATE", "DROP"} or (modifier and (action != "CREATE" or modifier != "REPLACE")):
        raise sqlite3.NotSupportedError(f"{operation} is unsupported for {provider.name}")
    if modifier and not provider.supports_replace_function:
        raise sqlite3.NotSupportedError(f"{operation} is unsupported for {provider.name}")
    if not provider.supports_function_ddl(version):
        raise sqlite3.NotSupportedError(f"{operation} is unsupported for {provider.name} {version}")

    condition = _IF_EXISTS.match(sql, head.end()) if action == "DROP" else None
    name = _NAME.match(sql, condition.end() if condition is not None else head.end())
    if name is None:
        raise sqlite3.ProgrammingError(f"{operation} requires a function name")
    masked = _mask(sql, provider)
    if action == "DROP":
        position = name.end()
        while position < len(sql) and sql[position].isspace():
            position += 1
        if position < len(sql) and sql[position] == "(":
            _, position = _parenthesized(sql, masked, position)
        if sql[position:].strip():
            raise sqlite3.NotSupportedError("Unsupported clauses after DROP FUNCTION")
        return FunctionDdl(name[1], if_exists=condition is not None)

    definition = _create_definition(sql, masked, name.end(), name[1], provider)
    return FunctionDdl(name[1], definition, or_replace=bool(modifier))
