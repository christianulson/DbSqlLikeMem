"""Small procedural interpreter for Firebird-style EXECUTE BLOCK bodies."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from . import ast, errors
from .parser import Parser, parse

if TYPE_CHECKING:
    from .executor import Executor


class _BlockExit(Exception):
    """Stop the current procedural block or loop."""


class _NamedException(Exception):
    """Carry a Firebird-style named exception through a procedural handler."""

    def __init__(self, name: str, message: str | None = None) -> None:
        self.name = name
        self.message = message
        super().__init__(message or name)

    def __str__(self) -> str:
        return f"{self.name}: {self.message}" if self.message else self.name


_NAME = r"[A-Za-z_][A-Za-z_0-9]*"


def execute_procedural_block(
    executor: "Executor",
    body_sql: str,
    parameters: dict[str, object] | None = None,
) -> None:
    """Execute DECLARE/SET/IF/WHILE/FOR statements and ordinary SQL."""

    from .executor import ParameterScope

    variables: dict[str, object] = (
        parameters if parameters is not None else {}
    )
    scope = ParameterScope(variables)
    previous = executor.procedure_scope
    executor.procedure_scope = scope
    try:
        _execute_statements(executor, body_sql, variables, scope)
    finally:
        executor.procedure_scope = previous


def _execute_statements(executor, text: str, variables: dict, scope) -> None:
    body = text.strip()
    if body.upper().startswith("BEGIN"):
        body = _unwrap_block(body)
    main, handlers = _split_handlers(body)
    try:
        for statement in _split(main):
            _execute_statement(executor, statement, variables, scope)
    except Exception as error:
        handler = _find_handler(handlers, error)
        if handler is None:
            if isinstance(error, _NamedException):
                detail = f" ({error.message})" if error.message else ""
                raise errors.ProgrammingError(
                    f"Unhandled exception '{error.name}'{detail}"
                ) from error
            raise
        previous_message = executor.procedure_error_message
        executor.procedure_error_message = str(error)
        try:
            _execute_statements(executor, handler, variables, scope)
        finally:
            executor.procedure_error_message = previous_message


def _execute_statement(executor, text: str, variables: dict, scope) -> None:
    statement = text.strip().rstrip(";").strip()
    if not statement:
        return
    upper = statement.upper()

    if upper.startswith("DECLARE "):
        _declare(executor, statement[8:], variables, scope)
        return
    if upper.startswith("SET "):
        _assign(executor, statement[4:], variables, scope)
        return
    if upper.startswith("BEGIN"):
        _execute_statements(executor, _unwrap_block(statement), variables, scope)
        return
    if upper.startswith("IF "):
        _execute_if(executor, statement, variables, scope)
        return
    if upper.startswith("WHILE "):
        _execute_while(executor, statement, variables, scope)
        return
    if upper.startswith("FOR "):
        _execute_for(executor, statement, variables, scope)
        return
    if upper.startswith("EXECUTE STATEMENT "):
        _execute_statement_into(executor, statement, variables, scope)
        return
    if upper.startswith("SUSPEND"):
        return
    if upper.startswith("LEAVE"):
        raise _BlockExit
    if upper.startswith("EXIT"):
        raise _BlockExit
    if upper.startswith("EXCEPTION "):
        payload = statement[len("EXCEPTION "):].strip()
        parts = payload.split(None, 1)
        name = parts[0] if parts else "unknown"
        message = None
        if len(parts) > 1:
            raw = parts[1].strip()
            if len(raw) >= 2 and raw[0] == "'" and raw[-1] == "'":
                message = raw[1:-1].replace("''", "'")
            else:
                try:
                    message = str(_evaluate(executor, raw, scope))
                except Exception:
                    message = raw
        raise _NamedException(name, message)
    if upper.startswith("SELECT ") and re.search(r"\bINTO\b", upper):
        _execute_select_into(executor, statement, variables, scope)
        return

    assignment = re.match(rf"^\s*({_NAME})\s*=\s*(.+)$", statement, re.DOTALL)
    if assignment and assignment.group(1).upper() not in {"NEW", "OLD"}:
        _assign(executor, statement, variables, scope)
        return

    _execute_statement_with_rowcount(executor, statement, variables)
    return


def _execute_statement_with_rowcount(executor, statement, variables) -> None:
    """Execute one SQL statement and accumulate DML rowcount in the block."""

    parsed = parse(statement, executor.dialect)
    result = executor.execute(parsed)
    if isinstance(
        parsed,
        (
            ast.InsertStatement,
            ast.UpdateStatement,
            ast.DeleteStatement,
            ast.MergeStatement,
        ),
    ):
        variables["_block_rowcount"] = variables.get(
            "_block_rowcount", 0
        ) + max(0, result.rowcount)


def _declare(executor, text: str, variables: dict, scope) -> None:
    match = re.match(rf"^\s*({_NAME})\s+(.+?)(?:\s*=\s*(.+))?$", text, re.DOTALL)
    if match is None:
        raise errors.ProgrammingError(f"Invalid DECLARE statement: {text}")
    name, _type_name, default = match.groups()
    variables[name.casefold()] = (
        _evaluate(executor, default, scope) if default is not None else None
    )


def _assign(executor, text: str, variables: dict, scope) -> None:
    match = re.match(rf"^\s*({_NAME})\s*=\s*(.+)$", text, re.DOTALL)
    if match is None:
        raise errors.ProgrammingError(f"Invalid assignment: {text}")
    variables[match.group(1).casefold()] = _evaluate(executor, match.group(2), scope)


def _execute_if(executor, text: str, variables: dict, scope) -> None:
    match = re.match(r"^IF\s*\((.*?)\)\s*THEN\s+(.*)$", text, re.DOTALL | re.IGNORECASE)
    if match is None:
        raise errors.ProgrammingError(f"Invalid IF statement: {text}")
    condition, remainder = match.groups()
    then_part, else_part = _split_else(remainder)
    if _truthy(_evaluate(executor, condition, scope)):
        _execute_statement(executor, then_part, variables, scope)
    elif else_part is not None:
        _execute_statement(executor, else_part, variables, scope)


def _execute_while(executor, text: str, variables: dict, scope) -> None:
    match = re.match(r"^WHILE\s*\((.*?)\)\s*DO\s+(.*)$", text, re.DOTALL | re.IGNORECASE)
    if match is None:
        raise errors.ProgrammingError(f"Invalid WHILE statement: {text}")
    condition, body = match.groups()
    iterations = 0
    while _truthy(_evaluate(executor, condition, scope)):
        iterations += 1
        if iterations > 100_000:
            raise errors.ProgrammingError("WHILE loop exceeded the iteration limit")
        try:
            _execute_statement(executor, body, variables, scope)
        except _BlockExit:
            break


def _execute_for(executor, text: str, variables: dict, scope) -> None:
    match = re.match(
        r"^FOR\s+(SELECT.*?)\s+INTO\s+([A-Za-z_][A-Za-z_0-9,\s]*)\s+DO\s+(.*)$",
        text,
        re.DOTALL | re.IGNORECASE,
    )
    if match is None:
        raise errors.ProgrammingError(f"Invalid FOR SELECT statement: {text}")
    query, names, body = match.groups()
    result = executor.execute(parse(query, executor.dialect))
    targets = [name.strip().casefold() for name in names.split(",") if name.strip()]
    for row in result.rows:
        for target, value in zip(targets, row):
            variables[target] = value
        try:
            _execute_statement(executor, body, variables, scope)
        except _BlockExit:
            break


def _execute_statement_into(executor, text: str, variables: dict, scope) -> None:
    match = re.match(
        rf"^EXECUTE\s+STATEMENT\s+(.*?)\s+INTO\s+({_NAME}(?:\s*,\s*{_NAME})*)\s*$",
        text,
        re.DOTALL | re.IGNORECASE,
    )
    if match is None:
        raise errors.ProgrammingError(f"Invalid EXECUTE STATEMENT INTO: {text}")
    expression, names = match.groups()
    sql = str(_evaluate(executor, expression, scope))
    result = executor.execute(parse(sql, executor.dialect))
    if result.rows:
        for target, value in zip(
            [name.strip().casefold() for name in names.split(",")],
            result.rows[0],
        ):
            variables[target] = value


def _execute_select_into(executor, text: str, variables: dict, scope) -> None:
    match = re.match(
        rf"^(SELECT\s+.*?)\s+INTO\s+({_NAME}(?:\s*,\s*{_NAME})*)(?:\s+FROM\s+(.*))?$",
        text,
        re.DOTALL | re.IGNORECASE,
    )
    if match is None:
        raise errors.ProgrammingError(f"Invalid SELECT INTO: {text}")
    select_part, names, rest = match.groups()
    query = f"{select_part} FROM {rest}" if rest else select_part
    result = executor.execute(parse(query, executor.dialect))
    if result.rows:
        for target, value in zip(
            [name.strip().casefold() for name in names.split(",")],
            result.rows[0],
        ):
            variables[target] = value


def _evaluate(executor, text: str, scope) -> object:
    parser = Parser(f"SELECT {text.strip()}", executor.dialect)
    parser.expect_keyword("SELECT")
    expression = parser.parse_expression()
    return executor.evaluate(expression, scope)


def _truthy(value: object) -> bool:
    from .db_types import truthy

    return truthy(value)


def _split_else(text: str) -> tuple[str, str | None]:
    upper = text.upper()
    depth = 0
    quote = None
    index = 0
    while index < len(text):
        char = text[index]
        if quote is not None:
            if char == quote:
                quote = None
            index += 1
            continue
        if char in {"'", '"'}:
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif depth == 0 and upper.startswith("ELSE", index):
            before = text[:index].strip()
            after = text[index + 4:].strip()
            return before, after or None
        index += 1
    return text.strip(), None


def _unwrap_block(text: str) -> str:
    body = text.strip().rstrip(";").strip()
    if not body.upper().startswith("BEGIN"):
        return body
    start = body.upper().find("BEGIN") + len("BEGIN")
    end = body.upper().rfind("END")
    if end <= start:
        raise errors.ProgrammingError("Unterminated BEGIN ... END block")
    return body[start:end].strip()


def _find_handler(handlers: list[tuple[str, str, str]], error: Exception) -> str | None:
    for kind, value, body in handlers:
        if kind == "ANY":
            return body
        if kind == "NAME":
            if isinstance(error, _NamedException) and error.name.casefold() == value.casefold():
                return body
            continue
        if kind == "SQLCODE":
            if _sqlcode(error) == int(value):
                return body
            continue
        if kind == "SQLSTATE":
            if _sqlstate(error).casefold() == value.strip("'\"").casefold():
                return body
            continue
        if kind == "GDSCODE":
            if _gdscode(error) == _gdscode_value(value):
                return body
    return None


def _gdscode_value(value: str) -> int | None:
    known = {
        "isc_duplicate_key": 335544665,
        "isc_foreign_key": 335544466,
        "isc_not_null": 335544347,
        "isc_column_unknown": 335544569,
        "isc_table_unknown": 335544580,
    }
    name = value.strip("'\"").casefold()
    if name in known:
        return known[name]
    try:
        return int(name)
    except ValueError:
        return None


def _gdscode(error: Exception) -> int | None:
    if isinstance(error, errors.DuplicateKeyError):
        return 335544665
    if isinstance(error, (errors.ForeignKeyViolationError, errors.ReferencedRowError)):
        return 335544466
    if isinstance(error, errors.NullViolationError):
        return 335544347
    if isinstance(error, errors.UnknownColumnError):
        return 335544569
    if isinstance(error, errors.TableNotFoundError):
        return 335544580
    return getattr(error, "code", None)


def _sqlcode(error: Exception) -> int:
    if isinstance(error, errors.DuplicateKeyError):
        return -803
    if isinstance(error, (errors.ForeignKeyViolationError, errors.ReferencedRowError)):
        return -530
    if isinstance(error, errors.NullViolationError):
        return -804
    if isinstance(error, errors.UnknownColumnError):
        return -206
    if isinstance(error, errors.TableNotFoundError):
        return -204
    return -1


def _sqlstate(error: Exception) -> str:
    if isinstance(error, errors.SqlMockError):
        if error.sql_state:
            return error.sql_state
        if error.code in {1062, 1452, 1451, 1048}:
            return "23000"
        if error.code == 1054:
            return "42S22"
        if error.code in {1406, 1265}:
            return "22000"
    return "HY000"


def _split_handlers(text: str) -> tuple[str, list[tuple[str, str, str]]]:
    """Separate a block body from its WHEN ... DO handlers."""

    boundaries: list[int] = []
    index = 0
    depth = 0
    case_depth = 0
    quote: str | None = None
    while index < len(text):
        char = text[index]
        if quote is not None:
            if char == quote:
                quote = None
            index += 1
            continue
        if char in {"'", '"', "`"}:
            quote = char
            index += 1
            continue
        if char.isalpha() or char == "_":
            match = re.match(r"[A-Za-z_][A-Za-z_0-9$]*", text[index:])
            if match:
                word = match.group(0).upper()
                if word == "BEGIN":
                    depth += 1
                elif word == "CASE":
                    case_depth += 1
                elif word == "END":
                    if case_depth > 0:
                        case_depth -= 1
                    elif depth > 0:
                        depth -= 1
                elif word == "WHEN" and depth == 0 and case_depth == 0:
                    boundaries.append(index)
                index += len(match.group(0))
                continue
        index += 1
    if not boundaries:
        return text, []
    main = text[:boundaries[0]].strip()
    handlers: list[tuple[str, str, str]] = []
    for position, boundary in enumerate(boundaries):
        end = boundaries[position + 1] if position + 1 < len(boundaries) else len(text)
        chunk = text[boundary:end].strip()
        typed = re.match(
            rf"^WHEN\s+(SQLCODE|SQLSTATE|GDSCODE)\s+('(?:[^']|'')*'|-?\d+|[A-Za-z_][A-Za-z_0-9$]*)\s+DO\s+(.*)$",
            chunk,
            re.DOTALL | re.IGNORECASE,
        )
        if typed is not None:
            handlers.append(
                (typed.group(1).upper(), typed.group(2).strip(), typed.group(3).strip())
            )
            continue
        match = re.match(
            rf"^WHEN\s+({_NAME}|ANY)\s+DO\s+(.*)$",
            chunk,
            re.DOTALL | re.IGNORECASE,
        )
        if match is None:
            raise errors.ProgrammingError(f"Invalid WHEN handler: {chunk}")
        name = match.group(1).upper()
        kind = "ANY" if name == "ANY" else "NAME"
        handlers.append((kind, name, match.group(2).strip()))
    return main, handlers


def _split(text: str) -> list[str]:
    """Split statements on semicolons outside nested BEGIN/END and CASE blocks."""

    statements: list[str] = []
    start = 0
    index = 0
    depth = 0
    case_depth = 0
    quote: str | None = None
    while index < len(text):
        char = text[index]
        if quote is not None:
            if char == quote:
                quote = None
            index += 1
            continue
        if char in {"'", '"', "`"}:
            quote = char
            index += 1
            continue
        if char.isalpha() or char == "_":
            match = re.match(r"[A-Za-z_][A-Za-z_0-9]*", text[index:])
            if match:
                word = match.group(0).upper()
                if word == "BEGIN":
                    depth += 1
                elif word == "CASE":
                    case_depth += 1
                elif word == "END":
                    if case_depth > 0:
                        case_depth -= 1
                    elif depth > 0:
                        depth -= 1
                index += len(match.group(0))
                continue
        if char == ";" and depth == 0 and case_depth == 0:
            remainder = text[index + 1:].lstrip()
            if remainder.upper().startswith("ELSE"):
                index += 1
                continue
            part = text[start:index].strip()
            if part:
                statements.append(part)
            start = index + 1
        index += 1
    tail = text[start:].strip()
    if tail:
        statements.append(tail)
    return statements


__all__ = ["execute_procedural_block"]
