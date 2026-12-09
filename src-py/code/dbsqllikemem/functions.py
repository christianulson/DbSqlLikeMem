"""Definitions for scalar routines stored in an in-memory fixture."""

from dataclasses import dataclass


def parameter_name(name: str) -> str:
    """Match argument references without their provider's parameter prefix."""
    return name.strip().lstrip("@:$").casefold()


@dataclass(frozen=True)
class FunctionParameter:
    """Declare a parameter and the scalar SQL expression for its optional default."""

    name: str
    type_sql: str | None = None
    default_sql: str | None = None

    def __post_init__(self) -> None:
        if not parameter_name(self.name):
            raise ValueError("Function parameter names must be nonempty")
        if self.default_sql is not None and not self.default_sql.strip():
            raise ValueError("A parameter's default expression must be nonempty")


@dataclass(frozen=True)
class FunctionDef:
    """Describe a schema-qualified function backed by a scalar SQL expression."""

    name: str
    body_sql: str
    parameters: tuple[FunctionParameter, ...] = ()
    return_type_sql: str | None = None

    def __post_init__(self) -> None:
        if not self.body_sql.strip():
            raise ValueError("A stored function requires a scalar SQL body")
        parameters = tuple(self.parameters)
        names = {parameter_name(parameter.name) for parameter in parameters}
        if len(names) != len(parameters):
            raise ValueError("Function parameter names must be unique")
        object.__setattr__(self, "parameters", parameters)
        if any(parameter.default_sql is None for parameter in parameters[self.min_arguments:]):
            raise ValueError("Required parameters must precede optional parameters")

    @property
    def min_arguments(self) -> int:
        """Return the number of arguments needed to call this function."""
        return sum(parameter.default_sql is None for parameter in self.parameters)

    def validate_arity(self, count: int) -> None:
        """Reject calls that cannot be bound to the declared parameters."""
        maximum = len(self.parameters)
        minimum = self.min_arguments
        if not minimum <= count <= maximum:
            expected = str(minimum) if minimum == maximum else f"{minimum} to {maximum}"
            raise ValueError(f"Function {self.name!r} expects {expected} arguments, received {count}")
