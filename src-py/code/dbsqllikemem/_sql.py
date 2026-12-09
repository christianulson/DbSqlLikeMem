"""Prepare provider SQL and bind values separately from SQL generation."""

from collections.abc import Mapping
from dataclasses import dataclass
from functools import lru_cache
import json
import re
import sqlite3

from sqlglot import Dialect, ErrorLevel, exp, parse
from sqlglot.errors import ParseError, TokenError, UnsupportedError
from sqlglot.tokens import TokenType

from ._firebird_sql import FirebirdParser, SPECIAL_FUNCTIONS, normalize_temporal_expressions
from .functions import FunctionDef, parameter_name
from .providers import Provider


_FLAGS = re.IGNORECASE | re.DOTALL
_NAME = r'[a-z_][a-z_0-9]*'
_ANSI_IDENTIFIER = r'"(?:""|[^"])*"'
_BACKTICK_IDENTIFIER = rf"{chr(96)}(?:{chr(96)}{chr(96)}|[^{chr(96)}])*{chr(96)}"
_BRACKET_IDENTIFIER = r"\[(?:\]\]|[^\]])*\]"
_QUOTED_IDENTIFIER = rf"{_ANSI_IDENTIFIER}|{_BACKTICK_IDENTIFIER}|{_BRACKET_IDENTIFIER}"
_IDENTIFIER = rf"(?:{_QUOTED_IDENTIFIER}|[a-z_][a-z_0-9$]*)"
_QUALIFIED = rf'{_IDENTIFIER}(?:\s*\.\s*{_IDENTIFIER})?'
_LITERAL = r"'(?:''|[^'])*'"
_QUOTED = rf"{_LITERAL}|{_QUOTED_IDENTIFIER}|\$(?P<tag>{_NAME})?\$.*?\$(?(tag)(?P=tag)|)\$"
_COMMENTS = r"--[^\n]*|/\*.*?\*/"
_BIND = rf"\?[0-9]*|(?<!:):(?:{_NAME}|[1-9][0-9]*)|(?<!@)@{_NAME}|\$[1-9][0-9]*|%\({_NAME}\)s|%s"
_LEX = re.compile(rf"(?P<protected>{_QUOTED}|{_COMMENTS})|(?P<bind>{_BIND})", _FLAGS)
_MYSQL_LITERAL = r"""'(?:\\.|''|[^'\\])*'""" + "|" + r'"(?:\\.|""|[^"\\])*"'
_MYSQL_QUOTED = _QUOTED.replace(_LITERAL, _MYSQL_LITERAL, 1)
_MYSQL_LEX = re.compile(rf"(?P<protected>{_MYSQL_QUOTED}|{_COMMENTS}|\#[^\n]*)|(?P<bind>{_BIND})", _FLAGS)
_MASK = re.compile(rf"{_QUOTED}|{_COMMENTS}", _FLAGS)
_TSQL_ROWCOUNT = re.compile(r"(?<![a-z_0-9@$.])(?:@@ROWCOUNT\b|ROWCOUNT(?:_BIG)?\s*\(\s*\))", _FLAGS)
_TSQL_ROWCOUNT_FUNCTION = "__dbslm_rowcount"
_TSQL_ROWCOUNT_PROBE = re.compile(r"\s*SELECT\s+(?:@@ROWCOUNT|ROWCOUNT(?:_BIG)?\s*\(\s*\))\s*;?\s*\Z", _FLAGS)
_PARAM_FUNCTION = "__dbslm_bound_value"
_STORED_CALL = "__dbslm_stored_function"
_SQL_PARAM = re.compile(
    rf"(?P<protected>{_QUOTED}|{_COMMENTS})|{_PARAM_FUNCTION}\(\s*'(?P<index>[0-9]+)'\s*\)",
    _FLAGS,
)

def quote_identifier(value: str) -> str:
    """Quote one SQLite identifier while preserving its case and spelling."""
    if not value or "\0" in value:
        raise ValueError("SQL identifiers must be nonempty and cannot contain NUL")
    return '"' + value.replace('"', '""') + '"'


def unquote_identifier(value: str) -> str:
    """Decode the escape syntax of one SQL identifier."""
    if value[0] in ('"', "`", "["):
        end = "]" if value[0] == "[" else value[0]
        return value[1:-1].replace(end * 2, end)
    return value


@dataclass(frozen=True)
class Statement:
    sql: str
    bindings: tuple[int | str, ...] = ()

    def values(self, parameters: object) -> object:
        if not self.bindings:
            return parameters
        if isinstance(parameters, Mapping):
            if any(isinstance(key, int) for key in self.bindings):
                raise sqlite3.ProgrammingError("Positional placeholders require a sequence")
            try:
                return tuple(parameters[key] for key in self.bindings)
            except KeyError as error:
                raise sqlite3.ProgrammingError(f"Missing SQL parameter {error.args[0]!r}") from error
        if isinstance(parameters, (str, bytes, bytearray)) or not hasattr(parameters, "__getitem__"):
            raise sqlite3.ProgrammingError("SQL parameters must be a mapping or sequence")
        index_by_key = {}
        for key in self.bindings:
            index_by_key.setdefault(key, len(index_by_key))
        numeric = [key for key in index_by_key if isinstance(key, int)]
        if numeric and len(numeric) != len(index_by_key):
            raise sqlite3.ProgrammingError("Use a mapping for named parameters")
        count = max(numeric) + 1 if numeric else len(index_by_key)
        if len(parameters) != count:
            raise sqlite3.ProgrammingError(f"Expected {count} SQL parameters, got {len(parameters)}")
        return tuple(parameters[key if numeric else index_by_key[key]] for key in self.bindings)


def sql_lexer(provider: Provider) -> re.Pattern:
    """Select the lexical rules used for placeholders and protected SQL text."""
    return _MYSQL_LEX if provider.dialect == "mysql" else _LEX


def parameter_slot(marker: str, next_position: int) -> tuple[int | str, int]:
    """Resolve a placeholder and the next free positional parameter index."""
    if marker in ("?", "%s"):
        return next_position, next_position + 1
    if marker.startswith("%("):
        return marker[2:-2], next_position
    if marker[1:].isdigit():
        key = int(marker[1:]) - 1
        if key < 0:
            raise sqlite3.ProgrammingError(f"Invalid parameter marker {marker!r}")
        return key, max(next_position, key + 1)
    return marker[1:], next_position


def _mask(sql: str, provider: Provider | None = None) -> str:
    if provider is not None and provider.dialect == "mysql":
        return _MYSQL_LEX.sub(
            lambda match: " " * len(match[0]) if match["protected"] is not None else match[0], sql,
        )
    return _MASK.sub(lambda match: " " * len(match[0]), sql)


def strip_comments(sql: str, provider: Provider) -> str:
    """Blank comments while preserving quoted text and original token positions."""
    return sql_lexer(provider).sub(
        lambda match: " " * len(match[0]) if match["protected"] is not None
        and match[0].startswith(("--", "/*", "#")) else match[0],
        sql,
    )


def is_tsql_rowcount_probe(sql: str) -> bool:
    """Recognize a read of the session's prior row count without updating it."""
    return _TSQL_ROWCOUNT_PROBE.fullmatch(_mask(sql)) is not None


def _check_version(sql: str, provider: Provider, version: str) -> None:
    clean = _mask(sql, provider)
    selected = provider.version_number(version)
    for pattern, minimum in provider.version_gates:
        match = re.search(pattern, clean, _FLAGS)
        if match and selected < minimum:
            required = ".".join(map(str, minimum))
            raise sqlite3.NotSupportedError(f"{match[0]} requires {provider.name} {required}")
    if provider.name == "mariadb" and re.search(r"^\s*UPDATE\b.*\bRETURNING\b", clean, _FLAGS):
        raise sqlite3.NotSupportedError("MariaDB UPDATE RETURNING is unsupported")


def _rewrite_provider_sql(sql: str, provider: Provider) -> str:
    clean = _mask(sql, provider)
    if provider.dialect == "tsql":
        for match in reversed(list(_TSQL_ROWCOUNT.finditer(clean))):
            sql = sql[:match.start()] + f"{_TSQL_ROWCOUNT_FUNCTION}()" + sql[match.end():]
        clean = _mask(sql, provider)
    if provider.name in {"sqlserver", "sqlazure", "mariadb", "db2", "firebird"}:
        pattern = re.compile(rf"\b(NEXT|PREVIOUS)\s+VALUE\s+FOR\s+({_QUALIFIED})", _FLAGS)
    elif provider.name == "oracle":
        pattern = re.compile(rf"({_QUALIFIED})\s*\.\s*(NEXTVAL|CURRVAL)\b", _FLAGS)
    else:
        pattern = None
    if pattern:
        # Match keywords in unquoted text, but retain quoted sequence identifiers.
        for match in reversed(list(pattern.finditer(sql))):
            keyword = 2 if provider.name == "oracle" else 1
            if not clean[match.start(keyword):match.end(keyword)].strip():
                continue
            if provider.name == "oracle":
                name, operation = match.groups()
            else:
                operation, name = match.groups()
            name = re.sub(r'\s*\.\s*', '.', name).replace("'", "''")
            function = "nextval" if operation.upper().startswith("NEXT") else "currval"
            sql = sql[:match.start()] + f"{function}('{name}')" + sql[match.end():]
    if provider.name == "oracle":
        sql = re.sub(r"\bFROM\s+DUAL\s*;?\s*$", "", sql, flags=_FLAGS)
    if provider.name in {"firebird", "db2"}:
        pagination = re.search(r"\s+FETCH\s+(?:FIRST|NEXT)\s+(\d+)\s+ROWS?\s+ONLY\s*;?\s*$", sql, _FLAGS)
        if pagination and _mask(sql)[pagination.start():].strip():
            sql = sql[:pagination.start()] + f" LIMIT {pagination[1]}"
    if provider.name == "firebird":
        clean = _mask(sql)
        generator = re.compile(rf"\bGEN_ID\s*\(\s*({_QUALIFIED})\s*,", _FLAGS)
        for match in reversed(list(generator.finditer(sql))):
            if clean[match.start():match.start() + len("GEN_ID")].strip():
                name = match[1].replace("'", "''")
                sql = sql[:match.start(1)] + f"'{name}'" + sql[match.end(1):]
        system_table = re.search(r"\bFROM\s+RDB\$DATABASE\s*;?\s*$", _mask(sql), _FLAGS)
        if system_table:
            sql = sql[:system_table.start()]
        limits = re.match(r"(\s*SELECT)\s+(?:FIRST\s+(\d+)\s*)?(?:SKIP\s+(\d+)\s*)?", sql, _FLAGS)
        if limits and (limits[2] or limits[3]):
            sql = limits[1] + " " + sql[limits.end():].rstrip().rstrip(";")
            sql += f" LIMIT {limits[2] or -1}"
            if limits[3]:
                sql += f" OFFSET {limits[3]}"
    return sql


def _normalize_ast(statement: exp.Expression, provider: Provider) -> None:
    if provider.name == "firebird":
        normalize_temporal_expressions(statement)
    if provider.default_schema is not None:
        for reference in statement.find_all(exp.Table, exp.Column):
            if reference.db.casefold() == provider.default_schema and reference.args.get("catalog") is None:
                reference.set("db", None)
    if provider.name in {"mysql", "mariadb"} and isinstance(statement, exp.Insert):
        if statement.args.get("ignore"):
            statement.set("ignore", None)
            statement.set("alternative", "IGNORE")
        conflict = statement.args.get("conflict")
        if conflict is not None and conflict.args.get("duplicate"):
            conflict.set("duplicate", False)
            conflict.set("action", exp.Var(this="DO UPDATE"))
            for call in list(conflict.find_all(exp.Anonymous)):
                if call.name.upper() == "VALUES" and len(call.expressions) == 1:
                    column = call.expressions[0]
                    if isinstance(column, exp.Identifier):
                        call.replace(exp.Column(this=column.copy(), table=exp.to_identifier("excluded")))
    for returning in statement.find_all(exp.Returning):
        if returning.args.get("into") is not None:
            raise sqlite3.NotSupportedError("A RETURNING or OUTPUT destination is unsupported")
        if provider.name in {"sqlserver", "sqlazure"}:
            for column in returning.find_all(exp.Column):
                source = column.table.casefold()
                if source == "deleted" and not isinstance(statement, exp.Delete):
                    raise sqlite3.NotSupportedError("OUTPUT DELETED requires a DELETE statement")
                if source in {"inserted", "deleted"}:
                    column.set("table", None)


@lru_cache(maxsize=128)
def _registered_function_parser(provider: Provider, stored_names: frozenset[str]):
    dialect = Dialect.get_or_raise(provider.dialect)
    names = stored_names | {function.name for function in provider.scalar_functions}
    if provider.name == "firebird":
        base, special = FirebirdParser, SPECIAL_FUNCTIONS
    else:
        base, special = dialect.parser_class, {}

    class RegisteredFunctionParser(base):
        # Keep registered calls as anonymous AST nodes so SQLite receives their original SQL names.
        FUNCTIONS = {name: builder for name, builder in base.FUNCTIONS.items() if name not in names}
        FUNCTION_PARSERS = {
            **{name: builder for name, builder in base.FUNCTION_PARSERS.items() if name not in names},
            **special,
        }

    return dialect, RegisteredFunctionParser


def _parse_provider_sql(sql: str, provider: Provider, stored_names: frozenset[str]):
    if not provider.scalar_functions and not stored_names:
        return parse(sql, read=provider.dialect)
    dialect, parser = _registered_function_parser(provider, stored_names)
    return parser(dialect=dialect).parse(dialect.tokenize(sql), sql)


def _has_stored_call(sql: str, provider: Provider, names: frozenset[str]) -> bool:
    if not names:
        return False
    tokens = Dialect.get_or_raise(provider.dialect).tokenize(sql)
    return any(
        token.token_type is not TokenType.STRING and token.text.upper() in names
        and following.token_type is TokenType.L_PAREN
        for token, following in zip(tokens, tokens[1:])
    )


def _resolve_function(
    functions: Mapping[tuple[str, ...], FunctionDef], name: str, schema: str | None, default: str | None,
) -> tuple[str, ...] | None:
    if schema is not None:
        key = (schema.casefold(), name)
        return key if key in functions else None
    if default is not None and (default, name) in functions:
        return default, name
    if (name,) in functions:
        return (name,)
    return next((key for key in functions if key[-1] == name), None)


def _rewrite_stored_calls(
    node: exp.Expression, functions: Mapping[tuple[str, ...], FunctionDef], default: str | None,
) -> bool:
    changed = False
    for call in list(node.find_all(exp.Anonymous)):
        target = call
        schema = None
        parent = call.parent
        if isinstance(parent, exp.Dot) and parent.expression is call:
            if not isinstance(parent.this, exp.Identifier):
                continue
            schema, target = parent.this.name, parent
        elif isinstance(parent, exp.Column) and parent.this is call and parent.table:
            if parent.db or parent.catalog:
                continue
            schema, target = parent.table, parent
        key = _resolve_function(functions, call.name.casefold(), schema, default)
        if key is None:
            continue
        if isinstance(target.parent, exp.Table):
            raise sqlite3.NotSupportedError("A stored scalar function cannot be used as a table source")
        if any(isinstance(argument, (exp.Kwarg, exp.PropertyEQ)) for argument in call.expressions):
            raise sqlite3.NotSupportedError("Stored function calls accept positional arguments")
        try:
            functions[key].validate_arity(len(call.expressions))
        except ValueError as error:
            raise sqlite3.ProgrammingError(str(error)) from error
        replacement = exp.Anonymous(this=_STORED_CALL, expressions=[exp.Literal.string(json.dumps(key)), *call.expressions])
        replacement.add_comments(target.comments)
        target.replace(replacement)
        changed = True
    return changed


def _bind_function_parameters(node: exp.Expression, keys: list, local_parameters: tuple[str, ...]) -> None:
    if (
        not isinstance(node, exp.Select)
        or len(node.expressions) != 1
        or isinstance(node.expressions[0], (exp.Alias, exp.Star))
        or any(value for name, value in node.args.items() if name != "expressions")
        or any(node.find_all(exp.Command, exp.Insert, exp.Update, exp.Delete, exp.Create, exp.Drop, exp.Merge))
    ):
        raise sqlite3.NotSupportedError("A stored function requires one scalar SQL expression")
    positions = {parameter_name(name): index for index, name in enumerate(local_parameters)}
    for column in list(node.find_all(exp.Column)):
        if len(column.parts) != 1:
            continue
        position = positions.get(parameter_name(column.name))
        if position is not None:
            column.replace(exp.Anonymous(this=_PARAM_FUNCTION, expressions=[exp.Literal.string(str(len(keys)))]))
            keys.append(position)
    for index, key in enumerate(keys):
        position = key if isinstance(key, int) else positions.get(parameter_name(key))
        if position is None or not 0 <= position < len(local_parameters):
            raise sqlite3.ProgrammingError(f"Unknown stored function parameter {key!r}")
        keys[index] = position


def _check_scalar_function_versions(statement: exp.Expression, provider: Provider, version: str) -> None:
    if not provider.scalar_functions:
        return
    selected = provider.version_number(version)
    unavailable = {
        function.name: function.min_version
        for function in provider.scalar_functions
        if not function.supports(selected)
    }
    if unavailable:
        for call in statement.find_all(exp.Anonymous):
            minimum = unavailable.get(call.name.upper())
            if minimum:
                required = ".".join(map(str, minimum))
                raise sqlite3.NotSupportedError(f"{call.name.upper()} requires {provider.name} {required}")


def prepare(
    sql: str,
    provider: Provider,
    version: str,
    *,
    functions: Mapping[tuple[str, ...], FunctionDef] | None = None,
    local_parameters: tuple[str, ...] | None = None,
    function_schema: str | None = None,
) -> Statement:
    """Compile one statement to SQLite SQL without reading parameter values."""
    _check_version(sql, provider, version)
    functions = {} if functions is None else functions
    stored_names = frozenset(key[-1].upper() for key in functions)
    original = sql
    native = provider.name == "sqlite" and local_parameters is None
    if native:
        try:
            if not _has_stored_call(sql, provider, stored_names):
                return Statement(sql)
        except TokenError:
            return Statement(sql)
    sql = _rewrite_provider_sql(sql, provider)
    keys = []
    next_position = 0

    def replace(match: re.Match) -> str:
        nonlocal next_position
        token = match["bind"]
        if token is None:
            return match[0]
        key, next_position = parameter_slot(token, next_position)
        keys.append(key)
        return f"{_PARAM_FUNCTION}('{len(keys) - 1}')"

    tokens = _mask(sql, provider).casefold()
    for identifier in (_PARAM_FUNCTION, _STORED_CALL):
        if identifier in tokens:
            raise sqlite3.ProgrammingError(f"Reserved SQL identifier {identifier}")
    sql = sql_lexer(provider).sub(replace, sql)
    try:
        expressions = [node for node in _parse_provider_sql(sql, provider, stored_names) if node is not None]
        if len(expressions) != 1:
            raise sqlite3.ProgrammingError("execute requires exactly one SQL statement")
        node = expressions[0]
        if isinstance(node, exp.Command):
            raise sqlite3.NotSupportedError(f"Unsupported {provider.name} command {node.name!r}")
        if local_parameters is not None:
            _bind_function_parameters(node, keys, local_parameters)
        rewritten = bool(functions) and _rewrite_stored_calls(
            node, functions, function_schema or provider.default_schema or ("main" if native else None),
        )
        if native and not rewritten:
            return Statement(original)
        _check_scalar_function_versions(node, provider, version)
        _normalize_ast(node, provider)
        translated = node.sql(dialect="sqlite", unsupported_level=ErrorLevel.RAISE)
    except (ParseError, TokenError) as error:
        raise sqlite3.ProgrammingError(str(error)) from error
    except UnsupportedError as error:
        raise sqlite3.NotSupportedError(str(error)) from error

    indexes = []

    def restore(match: re.Match) -> str:
        if match["index"] is None:
            return match[0]
        indexes.append(int(match["index"]))
        return "?"

    result = _SQL_PARAM.sub(restore, translated)
    if set(indexes) != set(range(len(keys))):
        raise sqlite3.NotSupportedError("SQL translation removed or invalidated a bound parameter")
    return Statement(result, tuple(keys[index] for index in indexes))


def compile_function(
    definition: FunctionDef, provider: Provider, version: str, functions: Mapping[tuple[str, ...], FunctionDef],
    schema: str | None,
) -> tuple[Statement, tuple[Statement | None, ...]]:
    """Validate and translate a stored scalar's body and defaults."""
    def scalar(expression: str, parameters: tuple[str, ...]) -> Statement:
        return prepare(
            f"SELECT {expression.strip().removesuffix(';')}", provider, version,
            functions=functions, local_parameters=parameters, function_schema=schema,
        )

    defaults = tuple(
        None if parameter.default_sql is None else scalar(parameter.default_sql, ())
        for parameter in definition.parameters
    )
    return scalar(definition.body_sql, tuple(parameter.name for parameter in definition.parameters)), defaults
