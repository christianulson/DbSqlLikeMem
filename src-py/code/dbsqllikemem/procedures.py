"""Registered procedure signatures, parameter directions and DB-API call results."""

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum
import inspect
import re
import sqlite3
from typing import TYPE_CHECKING
from uuid import UUID

from ._sql import _FLAGS, _QUALIFIED, _mask, strip_comments
from .providers import Provider

if TYPE_CHECKING:
    from .database import Connection


class ParameterDirection(StrEnum):
    """Control whether a caller parameter supplies a value or receives one."""

    INPUT = "input"
    OUTPUT = "output"
    INPUT_OUTPUT = "input_output"
    RETURN_VALUE = "return_value"


class ProcedureError(sqlite3.ProgrammingError):
    """Expose the original mock's numeric code for procedure contract errors."""

    def __init__(self, message: str, error_code: int):
        super().__init__(message)
        self.error_code = error_code


def _argument_name(name: str) -> str:
    key = name.strip().removeprefix("@").removeprefix(":").removeprefix("$").casefold()
    if not key:
        raise ValueError("Procedure parameter name must be nonempty")
    return key


@dataclass(frozen=True)
class ProcedureParameter:
    """Declare a parameter name and the Python type used for its output default."""

    name: str
    value_type: type = str

    def __post_init__(self) -> None:
        _argument_name(self.name)


@dataclass(frozen=True)
class ProcedureArgument:
    """Bind a named call argument with an explicit parameter direction."""

    name: str
    value: object = None
    direction: ParameterDirection = ParameterDirection.INPUT

    def __post_init__(self) -> None:
        _argument_name(self.name)
        object.__setattr__(self, "direction", ParameterDirection(self.direction))


@dataclass(frozen=True)
class ProcedureDef:
    """Describe a procedure that validates arguments and supplies default outputs."""

    name: str
    required_in: tuple[ProcedureParameter, ...] = ()
    optional_in: tuple[ProcedureParameter, ...] = ()
    out_params: tuple[ProcedureParameter, ...] = ()
    return_param: ProcedureParameter | None = None

    def __post_init__(self) -> None:
        for attribute in ("required_in", "optional_in", "out_params"):
            object.__setattr__(self, attribute, tuple(getattr(self, attribute)))


@dataclass(frozen=True)
class ProcedureResult:
    """Represent one procedure result set and returned parameter values."""

    columns: tuple[str, ...] = ()
    rows: tuple[tuple, ...] = ()
    parameters: tuple | None = None
    return_value: object = None
    rowcount: int = -1
    has_result_set: bool = False

    def __post_init__(self) -> None:
        if any(len(row) != len(self.columns) for row in self.rows):
            raise ValueError("Every procedure row must match the declared columns")


_OUTPUT_DEFAULTS = {
    int: 0, float: 0.0, Decimal: Decimal(0), bool: False,
    UUID: UUID(int=0), date: date.min, datetime: datetime.min,
}
_INPUT_DIRECTIONS = {ParameterDirection.INPUT, ParameterDirection.INPUT_OUTPUT}
_OUTPUT_DIRECTIONS = {ParameterDirection.OUTPUT, ParameterDirection.INPUT_OUTPUT}
ParameterValues = Iterable[object] | Mapping[str, object]

_CALL_START = re.compile(r"\s*CALL\b", _FLAGS)
_CALL_TAIL = re.compile(rf"\s+({_QUALIFIED})(?:\s*\((.*)\))?\s*;?\s*\Z", _FLAGS)


def procedure_call_name(sql: str, provider: Provider) -> str | None:
    """Recognize a text CALL whose arguments are supplied as DB-API bindings."""
    start = _CALL_START.match(sql)
    if start is None and sql.lstrip().startswith(("--", "/*", "#")):
        sql = strip_comments(sql, provider)
        start = _CALL_START.match(sql)
    if start is None:
        return None
    call = _CALL_TAIL.match(sql, start.end())
    if call is None:
        raise sqlite3.ProgrammingError("Invalid CALL statement")
    # The C# execution strategy takes argument values from the caller bindings.
    # Scan the textual arguments only to distinguish one CALL from a SQL batch.
    depth = 0
    for character in _mask(call[2] or "", provider):
        if character == "(":
            depth += 1
        elif character == ")":
            depth -= 1
        if depth < 0 or character == ";":
            raise sqlite3.ProgrammingError("Invalid CALL argument list")
    if depth:
        raise sqlite3.ProgrammingError("Unbalanced parentheses in CALL argument list")
    return call[1]


def _bind_arguments(definition: ProcedureDef, parameters: ParameterValues) -> tuple[ProcedureArgument, ...]:
    directions = {}
    for param in (*definition.required_in, *definition.optional_in):
        directions[_argument_name(param.name)] = ParameterDirection.INPUT
    for param in definition.out_params:
        key = _argument_name(param.name)
        directions[key] = ParameterDirection.INPUT_OUTPUT if key in directions else ParameterDirection.OUTPUT
    if definition.return_param is not None:
        directions.setdefault(_argument_name(definition.return_param.name), ParameterDirection.RETURN_VALUE)

    if isinstance(parameters, Mapping):
        result = []
        for name, value in parameters.items():
            key = _argument_name(name)
            if isinstance(value, ProcedureArgument):
                if _argument_name(value.name) != key:
                    raise ProcedureError(f"Parameter name does not match binding {name!r}", 1318)
                result.append(value)
            else:
                result.append(ProcedureArgument(name, value, directions.get(key, ParameterDirection.INPUT)))
        return tuple(result)

    if isinstance(parameters, (str, bytes, bytearray)):
        raise ProcedureError("Procedure arguments must be a sequence or mapping", 1318)
    values = tuple(parameters)
    if any(isinstance(value, ProcedureArgument) for value in values):
        if not all(isinstance(value, ProcedureArgument) for value in values):
            raise ProcedureError("Use either positional values or named procedure arguments", 1318)
        return values
    if len(values) > len(directions):
        raise ProcedureError(f"Incorrect number of arguments for PROCEDURE {definition.name!r}", 1318)
    return tuple(ProcedureArgument(name, value, direction) for (name, direction), value in zip(directions.items(), values))


def execute_definition(definition: ProcedureDef, parameters: ParameterValues, *, provider: str) -> ProcedureResult:
    """Validate C# signature constraints and return the mock's output defaults."""
    arguments = _bind_arguments(definition, parameters)
    positions = {_argument_name(argument.name): index for index, argument in enumerate(arguments)}

    for expected in definition.required_in:
        position = positions.get(_argument_name(expected.name))
        if position is None:
            raise ProcedureError(f"Missing IN parameter {expected.name!r}", 1318)
        argument = arguments[position]
        if argument.direction not in _INPUT_DIRECTIONS:
            raise ProcedureError(f"IN parameter {expected.name!r} must be Input or InputOutput", 1414)
        if argument.value is None:
            raise ProcedureError(f"Parameter {expected.name!r} cannot be null", 1048)

    defaults = {}
    for expected in definition.out_params:
        position = positions.get(_argument_name(expected.name))
        if position is None:
            raise ProcedureError(f"Missing OUT parameter {expected.name!r}", 1318)
        argument = arguments[position]
        # The SQLite driver represented C# OUT bindings as Input-only parameters.
        if argument.direction not in _OUTPUT_DIRECTIONS and not (
            provider == "sqlite" and argument.direction == ParameterDirection.INPUT
        ):
            raise ProcedureError(f"OUT parameter {expected.name!r} must be Output or InputOutput", 1414)
        defaults.setdefault(position, _OUTPUT_DEFAULTS.get(expected.value_type, ""))

    values = []
    return_value = None
    for index, argument in enumerate(arguments):
        value = argument.value
        if argument.direction == ParameterDirection.RETURN_VALUE:
            value = 0 if value is None else value
            return_value = value
        elif value is None:
            value = defaults.get(index)
        values.append(value)
    return ProcedureResult(parameters=tuple(values), return_value=return_value, rowcount=0, has_result_set=True)


def execute_handler(
    name: str,
    handler: Callable[..., ProcedureResult],
    connection: "Connection",
    parameters: Iterable[object],
) -> ProcedureResult:
    """Invoke an existing Python procedure handler using its original positional contract."""
    if isinstance(parameters, Mapping):
        parameters = parameters.values()
    arguments = tuple(value.value if isinstance(value, ProcedureArgument) else value for value in parameters)
    try:
        inspect.signature(handler).bind(connection, *arguments)
    except TypeError as error:
        raise sqlite3.ProgrammingError(f"Procedure {name!r}: {error}") from error
    result = handler(connection, *arguments)
    if not isinstance(result, ProcedureResult):
        raise sqlite3.ProgrammingError(f"Procedure {name!r} must return ProcedureResult")
    if result.parameters is None:
        return replace(result, parameters=arguments)
    if len(result.parameters) != len(arguments):
        raise sqlite3.ProgrammingError("Procedure returned a different number of parameters")
    return result
