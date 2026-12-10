"""Procedure and scalar-function contracts for the native engine."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum
import re
from typing import Iterable, Mapping
from uuid import UUID

from . import errors


class ParameterDirection(StrEnum):
    """Control whether a caller parameter supplies or receives a value."""

    INPUT = "input"
    OUTPUT = "output"
    INPUT_OUTPUT = "input_output"
    RETURN_VALUE = "return_value"


def argument_name(name: str) -> str:
    """Normalize a procedure or function argument name."""

    key = name.strip().lstrip("@:$").casefold()
    if not key:
        raise ValueError("Routine parameter names must be nonempty")
    return key


@dataclass(frozen=True)
class ProcedureParameter:
    """Declare one procedure parameter and its output default type."""

    name: str
    value_type: type = str
    default: object = None

    def __post_init__(self) -> None:
        argument_name(self.name)


@dataclass(frozen=True)
class ProcedureArgument:
    """Bind a named call argument with an explicit direction."""

    name: str
    value: object = None
    direction: ParameterDirection = ParameterDirection.INPUT

    def __post_init__(self) -> None:
        argument_name(self.name)
        object.__setattr__(self, "direction", ParameterDirection(self.direction))


@dataclass(frozen=True)
class ProcedureDef:
    """Describe a procedure signature validated by the mock."""

    name: str
    required_in: tuple[ProcedureParameter, ...] = ()
    optional_in: tuple[ProcedureParameter, ...] = ()
    out_params: tuple[ProcedureParameter, ...] = ()
    return_param: ProcedureParameter | None = None
    body_sql: str = ""

    def __post_init__(self) -> None:
        for attribute in ("required_in", "optional_in", "out_params"):
            object.__setattr__(self, attribute, tuple(getattr(self, attribute)))


class ProcedureError(errors.SqlMockError, errors.ProgrammingError):
    """Report a procedure contract violation with the C# numeric code."""

    def __init__(self, message: str, code: int, *, provider: str = "generic") -> None:
        super().__init__(message, provider=provider, code=code)
        self.error_code = code


@dataclass(frozen=True)
class ProcedureResult:
    """Represent the values produced by a procedure call."""

    columns: tuple[str, ...] = ()
    rows: tuple[tuple, ...] = ()
    parameters: tuple | None = None
    return_value: object = None
    rowcount: int = 0
    has_result_set: bool = False


@dataclass(frozen=True)
class FunctionParameter:
    """Declare one scalar function parameter and its optional default."""

    name: str
    type_name: str | None = None
    default_sql: str | None = None
    default_ast: object | None = None

    def __post_init__(self) -> None:
        argument_name(self.name)


@dataclass
class FunctionDef:
    """Describe a scalar function backed by an expression body."""

    name: str
    body_sql: str
    parameters: tuple[FunctionParameter, ...] = ()
    return_type: str | None = None
    body_ast: object | None = None

    def __post_init__(self) -> None:
        if not self.body_sql.strip() and self.body_ast is None:
            raise ValueError("A stored function requires a scalar SQL body")
        object.__setattr__(self, "parameters", tuple(self.parameters))

    @property
    def min_arguments(self) -> int:
        """Return the number of required parameters."""

        return sum(
            parameter.default_sql is None and parameter.default_ast is None
            for parameter in self.parameters
        )

    def validate_arity(self, count: int) -> None:
        """Reject calls that cannot be bound to the declared parameters."""

        maximum = len(self.parameters)
        minimum = self.min_arguments
        if not minimum <= count <= maximum:
            expected = str(minimum) if minimum == maximum else f"{minimum} to {maximum}"
            raise ValueError(
                f"Function {self.name!r} expects {expected} arguments, received {count}"
            )


_OUTPUT_DEFAULTS = {
    int: 0,
    float: 0.0,
    Decimal: Decimal(0),
    bool: False,
    UUID: UUID(int=0),
    date: date.min,
    datetime: datetime.min,
}
_INPUT_DIRECTIONS = {ParameterDirection.INPUT, ParameterDirection.INPUT_OUTPUT}
_OUTPUT_DIRECTIONS = {ParameterDirection.OUTPUT, ParameterDirection.INPUT_OUTPUT}


def bind_arguments(
    definition: ProcedureDef,
    parameters: Iterable[object] | Mapping[str, object],
) -> tuple[ProcedureArgument, ...]:
    """Bind positional or named parameters to a procedure signature."""

    directions: dict[str, ParameterDirection] = {}
    for parameter in (*definition.required_in, *definition.optional_in):
        directions[argument_name(parameter.name)] = ParameterDirection.INPUT
    for parameter in definition.out_params:
        key = argument_name(parameter.name)
        directions[key] = (
            ParameterDirection.INPUT_OUTPUT if key in directions else ParameterDirection.OUTPUT
        )
    if definition.return_param is not None:
        directions.setdefault(
            argument_name(definition.return_param.name), ParameterDirection.RETURN_VALUE
        )

    if isinstance(parameters, Mapping):
        result: list[ProcedureArgument] = []
        for name, value in parameters.items():
            key = argument_name(name)
            if isinstance(value, ProcedureArgument):
                result.append(value)
            else:
                result.append(
                    ProcedureArgument(name, value, directions.get(key, ParameterDirection.INPUT))
                )
        return tuple(result)

    if isinstance(parameters, (str, bytes, bytearray)):
        raise ProcedureError("Procedure arguments must be a sequence or mapping", 1318)
    values = tuple(parameters)
    if any(isinstance(value, ProcedureArgument) for value in values):
        if not all(isinstance(value, ProcedureArgument) for value in values):
            raise ProcedureError(
                "Use either positional values or named procedure arguments", 1318
            )
        return values
    if len(values) > len(directions):
        raise ProcedureError(
            f"Incorrect number of arguments for PROCEDURE {definition.name!r}", 1318
        )
    return tuple(
        ProcedureArgument(name, value, direction)
        for (name, direction), value in zip(directions.items(), values)
    )


def execute_definition(
    definition: ProcedureDef,
    parameters: Iterable[object] | Mapping[str, object],
    *,
    provider: str = "generic",
    dialect: object | None = None,
) -> ProcedureResult:
    """Validate a procedure signature and return the mock output defaults."""

    arguments = bind_arguments(definition, parameters)
    supports_guid = getattr(dialect, "supports_guid_input_output", True)
    supports_datetimeoffset = getattr(
        dialect, "supports_datetimeoffset_input_output", True
    )
    for argument in arguments:
        if argument.direction is ParameterDirection.INPUT:
            continue
        if isinstance(argument.value, UUID) and not supports_guid:
            raise ValueError(
                f"{provider} does not support Guid input-output parameters."
            )
        if (
            isinstance(argument.value, datetime)
            and argument.value.tzinfo is not None
            and not supports_datetimeoffset
        ):
            raise ValueError(
                f"{provider} does not support DateTimeOffset "
                "input-output parameters."
            )
    positions = {
        argument_name(argument.name): index
        for index, argument in enumerate(arguments)
    }

    for expected in definition.required_in:
        position = positions.get(argument_name(expected.name))
        if position is None:
            raise ProcedureError(f"Missing IN parameter {expected.name!r}", 1318, provider=provider)
        argument = arguments[position]
        if argument.direction not in _INPUT_DIRECTIONS:
            raise ProcedureError(
                f"IN parameter {expected.name!r} must be Input or InputOutput",
                1414,
                provider=provider,
            )
        if argument.value is None:
            raise ProcedureError(
                f"Parameter {expected.name!r} cannot be null",
                errors.CODE_COLUMN_CANNOT_BE_NULL,
                provider=provider,
            )

    defaults: dict[int, object] = {}
    for expected in definition.out_params:
        position = positions.get(argument_name(expected.name))
        if position is None:
            raise ProcedureError(f"Missing OUT parameter {expected.name!r}", 1318, provider=provider)
        argument = arguments[position]
        if argument.direction not in _OUTPUT_DIRECTIONS and not (
            provider == "sqlite" and argument.direction == ParameterDirection.INPUT
        ):
            raise ProcedureError(
                f"OUT parameter {expected.name!r} must be Output or InputOutput",
                1414,
                provider=provider,
            )
        if (
            expected.value_type is UUID
            and not supports_guid
            and argument.direction in _OUTPUT_DIRECTIONS
        ):
            raise ValueError(
                f"{provider} does not support Guid input-output parameters."
            )
        if (
            argument.direction is ParameterDirection.OUTPUT
            or (
                argument.direction is ParameterDirection.INPUT_OUTPUT
                and argument.value is None
            )
            or (provider == "sqlite" and argument.direction is ParameterDirection.INPUT)
        ):
            defaults.setdefault(position, _OUTPUT_DEFAULTS.get(expected.value_type, ""))

    values = [argument.value for argument in arguments]
    for position, value in defaults.items():
        values[position] = value

    return_value: object = None
    if definition.return_param is not None:
        position = positions.get(argument_name(definition.return_param.name))
        if position is not None:
            argument = arguments[position]
            if argument.direction is ParameterDirection.RETURN_VALUE:
                return_value = argument.value
                if return_value is None:
                    return_value = _OUTPUT_DEFAULTS.get(
                        definition.return_param.value_type, 0
                    )
                    values[position] = return_value

    return ProcedureResult(parameters=tuple(values), return_value=return_value)


__all__ = [
    "FunctionDef",
    "FunctionParameter",
    "ParameterDirection",
    "ProcedureArgument",
    "ProcedureDef",
    "ProcedureError",
    "ProcedureParameter",
    "ProcedureResult",
    "argument_name",
    "bind_arguments",
    "execute_definition",
]
