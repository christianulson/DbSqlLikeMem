"""Split SQL text and preserve bound parameters across a batch."""

from collections.abc import Mapping
from dataclasses import dataclass, replace
import re
import sqlite3

from ._function_sql import is_function_ddl
from ._sql import _FLAGS, _mask, parameter_slot, sql_lexer
from .procedures import ProcedureArgument, procedure_call_name
from .providers import Provider


@dataclass(frozen=True)
class BatchCommand:
    """Carry one SQL command and its own parameters in an explicit batch."""

    sql: str
    parameters: object = ()


@dataclass(frozen=True)
class ResultSet:
    """Hold the columns and buffered rows returned by one statement."""

    description: tuple
    rows: list


_STRUCTURE = re.compile(r"[();]|\b(?:BEGIN|CASE|END)\b", _FLAGS)
_FIREBIRD_BLOCK = re.compile(
    r"\s*(?:EXECUTE\s+BLOCK|(?:CREATE(?:\s+OR\s+ALTER)?|RECREATE|ALTER)\s+(?:PROCEDURE|FUNCTION|TRIGGER))\b",
    _FLAGS,
)
_SQLITE_TRIGGER = re.compile(r"\s*CREATE\s+(?:TEMP(?:ORARY)?\s+)?TRIGGER\b", _FLAGS)
_FUNCTION_BLOCK = re.compile(r"\s*(?:CREATE(?:\s+OR\s+(?:REPLACE|ALTER))?|RECREATE|ALTER)\s+FUNCTION\b", _FLAGS)


def split_statements(sql: str, provider: Provider) -> tuple[str, ...]:
    """Split only at semicolons outside quoted text, comments and compound blocks."""
    if ";" not in sql:
        return (sql,)
    lexer = sql_lexer(provider)

    def add_statement(end: int) -> None:
        text = sql[start:end].strip()
        if not text:
            return
        if masked[start:end].strip() or any(
            match["protected"] is not None and not match[0].startswith(("--", "/*", "#"))
            for match in lexer.finditer(text)
        ):
            statements.append(text)

    statements = []
    masked = _mask(sql, provider)
    start = parentheses = block_depth = case_depth = 0
    firebird = provider.name == "firebird"
    sqlite = provider.name == "sqlite"
    for matched in _STRUCTURE.finditer(masked):
        token = matched[0].upper()
        if token == "(":
            parentheses += 1
        elif token == ")":
            parentheses = max(0, parentheses - 1)
        elif token == ";":
            if parentheses or block_depth:
                continue
            if sqlite and _SQLITE_TRIGGER.match(masked, start) and not sqlite3.complete_statement(sql[start:matched.end()]):
                continue
            add_statement(matched.start())
            start = matched.end()
            case_depth = 0
        elif _FUNCTION_BLOCK.match(masked, start) or (firebird and _FIREBIRD_BLOCK.match(masked, start)):
            if token == "CASE":
                case_depth += 1
            elif token == "BEGIN":
                block_depth += 1
            elif case_depth:
                case_depth -= 1
            elif block_depth:
                block_depth -= 1
    add_statement(len(sql))
    return tuple(statements)


def normalize_batch_rowcount(affected: int, commands: list[str], provider: Provider) -> int:
    """Apply the C# T-SQL result convention for a batch containing only uncounted DDL."""
    if affected or provider.dialect != "tsql":
        return affected
    ddl = False
    for command in commands:
        for statement in split_statements(command, provider):
            sql = _mask(statement, provider).lstrip()
            if re.match(r"(?:INSERT|UPDATE|DELETE|MERGE)\b", sql, _FLAGS):
                return affected
            if re.match(r"CREATE\s+TABLE\b.*\bAS\s+SELECT\b", sql, _FLAGS):
                return affected
            ddl |= re.match(r"(?:CREATE|ALTER|DROP|TRUNCATE)\b", sql, _FLAGS) is not None
    return -1 if ddl else affected


@dataclass(frozen=True)
class BoundStatement:
    sql: str
    keys: tuple[int | str, ...]
    is_call: bool


def _binding_name(name: str) -> str:
    if not isinstance(name, str):
        raise sqlite3.ProgrammingError("SQL batch parameter names must be strings")
    return name.strip().lstrip("@:$").casefold()


class SharedBatchBindings:
    """Resolve shared textual-batch placeholders and carry outputs forward."""

    def __init__(self, statements: tuple[str, ...], parameters: object, provider: Provider):
        lexer = sql_lexer(provider)
        parts = []
        unique = {}
        next_position = 0
        for sql in statements:
            if is_function_ddl(sql, provider):
                parts.append(BoundStatement(sql, (), False))
                continue
            keys = []

            def bind(match: re.Match) -> str:
                nonlocal next_position
                token = match["bind"]
                if token is None:
                    return match[0]
                key, next_position = parameter_slot(token, next_position)
                if isinstance(key, str):
                    key = _binding_name(key)
                keys.append(key)
                unique.setdefault(key, None)
                return "?"

            is_call = procedure_call_name(sql, provider) is not None
            parts.append(BoundStatement(lexer.sub(bind, sql), tuple(keys), is_call))

        numeric = [key for key in unique if isinstance(key, int)]
        self._named = isinstance(parameters, Mapping)
        if self._named:
            if numeric:
                raise sqlite3.ProgrammingError("Positional batch placeholders require a sequence")
            values = {_binding_name(key): value for key, value in parameters.items()}
            for key in unique:
                if key not in values:
                    raise sqlite3.ProgrammingError(f"Missing SQL batch parameter {key!r}")
        else:
            if isinstance(parameters, (str, bytes, bytearray)) or not hasattr(parameters, "__getitem__"):
                raise sqlite3.ProgrammingError("SQL batch parameters must be a mapping or sequence")
            if numeric and len(numeric) != len(unique):
                raise sqlite3.ProgrammingError("Use separate commands for mixed named and positional batch parameters")
            count = max(numeric) + 1 if numeric else len(unique)
            if len(parameters) != count:
                raise sqlite3.ProgrammingError(f"Expected {count} SQL batch parameters, got {len(parameters)}")
            values = dict(enumerate(parameters)) if numeric else dict(zip(unique, parameters, strict=True))
        self._values = values
        self.statements = tuple(parts)

    def values_for(self, statement: BoundStatement) -> object:
        if statement.is_call and self._named:
            return dict(self._values)
        values = tuple(self._values[key] for key in statement.keys)
        if statement.is_call:
            return values
        return tuple(value.value if isinstance(value, ProcedureArgument) else value for value in values)

    def apply_output(self, statement: BoundStatement, output: tuple | None) -> None:
        if output is None:
            return
        keys = tuple(self._values) if self._named else statement.keys
        for key, value in zip(keys, output, strict=True):
            bound = self._values[key]
            self._values[key] = replace(bound, value=value) if isinstance(bound, ProcedureArgument) else value
