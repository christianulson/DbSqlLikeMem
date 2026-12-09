"""Declare and register SQL scalar functions for the simulated providers."""

from .registry import ScalarFunction, ScalarFunctionRegistry, SqlFunction

__all__ = ["ScalarFunction", "ScalarFunctionRegistry", "SqlFunction"]
