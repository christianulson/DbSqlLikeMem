"""Collect scalar function metadata and install callable handlers by arity."""

from collections.abc import Callable
from dataclasses import dataclass
from inspect import signature
import re


_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")


@dataclass(frozen=True)
class SqlFunction:
    """Associate a Python callable with a session-local SQL function."""

    name: str
    handler: Callable
    deterministic: bool = False

    def register(self, connection) -> None:
        """Register each supported positional arity with a DB-API connection."""
        parameters = tuple(signature(self.handler).parameters.values())
        positional = tuple(parameter for parameter in parameters if parameter.kind in (
            parameter.POSITIONAL_ONLY, parameter.POSITIONAL_OR_KEYWORD,
        ))
        minimum = sum(parameter.default is parameter.empty for parameter in positional)
        if any(parameter.kind == parameter.KEYWORD_ONLY and parameter.default is parameter.empty
               for parameter in parameters):
            raise TypeError(f"SQL function {self.name!r} requires a keyword-only argument")
        variadic = any(parameter.kind == parameter.VAR_POSITIONAL for parameter in parameters)
        if variadic and minimum:
            raise TypeError(f"SQL function {self.name!r} must accept zero arguments or declare finite arities")
        arities = (-1,) if variadic else range(minimum, len(positional) + 1)
        for arity in arities:
            connection.create_function(self.name, arity, self.handler, deterministic=self.deterministic)


@dataclass(frozen=True, kw_only=True)
class ScalarFunction(SqlFunction):
    """Describe a SQL-callable function and its provider version requirement."""

    return_type_sql: str
    min_version: tuple[int, ...] = ()

    def supports(self, version: tuple[int, ...]) -> bool:
        return version >= self.min_version


class ScalarFunctionRegistry:
    """Collect named callbacks declared with a provider's SQL function metadata."""

    def __init__(self):
        self._functions: dict[str, ScalarFunction] = {}

    @property
    def functions(self) -> tuple[ScalarFunction, ...]:
        """Return the declared names and handlers in registration order."""
        return tuple(self._functions.values())

    def function(
        self, name: str, return_type_sql: str, *, min_version: tuple[int, ...] = (), deterministic: bool = False,
    ) -> Callable[[Callable], Callable]:
        """Declare a provider SQL function without replacing the Python callable."""
        if _NAME.fullmatch(name) is None:
            raise ValueError(f"Invalid scalar function name {name!r}")
        if not return_type_sql.strip():
            raise ValueError("A scalar function requires a SQL return type")
        name = name.upper()

        def declare(handler: Callable) -> Callable:
            if name in self._functions:
                raise ValueError(f"Scalar function {name!r} has already been declared")
            self._functions[name] = ScalarFunction(
                name, handler, deterministic, return_type_sql=return_type_sql, min_version=min_version,
            )
            return handler

        return declare
