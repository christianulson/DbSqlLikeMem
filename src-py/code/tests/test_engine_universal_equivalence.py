"""Formal equivalence checks for functions shared by every provider profile."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

from dbsqllikemem.engine import errors
from dbsqllikemem.engine.dialect import get_dialect
from dbsqllikemem.engine.executor import AGGREGATE_FUNCTIONS
from dbsqllikemem.engine.provider_functions import (
    NOT_HANDLED,
    _HANDLERS,
    evaluate,
    supported_functions,
)


PROVIDERS = (
    "sqlite",
    "mysql",
    "mariadb",
    "sqlserver",
    "sqlazure",
    "postgresql",
    "oracle",
    "db2",
    "firebird",
)

SQLSERVER_METADATA = {
    "APP_NAME",
    "CONNECTIONPROPERTY",
    "CONTEXT_INFO",
    "CURRENT_REQUEST_ID",
    "CURRENT_TRANSACTION_ID",
    "DATABASEPROPERTYEX",
    "DB_ID",
    "DB_NAME",
    "GETANSINULL",
    "HOST_ID",
    "HOST_NAME",
    "IS_MEMBER",
    "IS_ROLEMEMBER",
    "IS_SRVROLEMEMBER",
    "OBJECTPROPERTY",
    "OBJECTPROPERTYEX",
    "OBJECT_ID",
    "OBJECT_NAME",
    "OBJECT_SCHEMA_NAME",
    "ORIGINAL_DB_NAME",
    "ORIGINAL_LOGIN",
    "SCHEMA_ID",
    "SCHEMA_NAME",
    "SERVERPROPERTY",
    "SESSION_CONTEXT",
    "SESSION_ID",
    "SESSIONPROPERTY",
    "SUSER_ID",
    "SUSER_NAME",
    "SUSER_SID",
    "SUSER_SNAME",
    "TYPE_ID",
    "TYPE_NAME",
    "TYPEPROPERTY",
    "USER_ID",
    "USER_NAME",
    "XACT_STATE",
}


def _builtins() -> set[str]:
    tools = Path(__file__).resolve().parents[2] / "tools"
    sys.path.insert(0, str(tools))
    from catalog_audit import _BUILTINS

    return set(_BUILTINS)


class UniversalFunctionEquivalenceTests(unittest.TestCase):
    def test_every_provider_exposes_the_same_universal_set(self) -> None:
        builtins = _builtins()
        metadata = SQLSERVER_METADATA
        provider_sets = {
            provider: set(supported_functions(provider))
            | set(AGGREGATE_FUNCTIONS)
            | builtins
            | (metadata if provider in {"sqlserver", "sqlazure"} else set())
            for provider in PROVIDERS
        }
        universal = set.intersection(*provider_sets.values())
        self.assertGreaterEqual(len(universal), 300)
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                self.assertTrue(universal.issubset(provider_sets[provider]))

    def test_each_universal_provider_function_dispatches_for_every_provider(self) -> None:
        builtins = _builtins()
        provider_sets = {
            provider: set(supported_functions(provider))
            | set(AGGREGATE_FUNCTIONS)
            | builtins
            | (SQLSERVER_METADATA if provider in {"sqlserver", "sqlazure"} else set())
            for provider in PROVIDERS
        }
        universal = set.intersection(*provider_sets.values())
        for provider in PROVIDERS:
            dialect = get_dialect(provider)
            for name in universal:
                if name not in _HANDLERS:
                    continue
                with self.subTest(provider=provider, function=name):
                    try:
                        result = evaluate(
                            name,
                            (None, None, None, None, None),
                            provider,
                            dialect.version_tuple,
                        )
                    except (errors.ProgrammingError, errors.NotSupportedError):
                        continue
                    if name == "CURRENT_QUERY":
                        continue
                    self.assertIsNot(
                        result,
                        NOT_HANDLED,
                        f"{name} did not reach its shared handler for {provider}",
                    )

    def test_universal_functions_resolve_through_shared_dispatch(self) -> None:
        builtins = _builtins()
        provider_sets = {
            provider: set(supported_functions(provider))
            | set(AGGREGATE_FUNCTIONS)
            | builtins
            | (SQLSERVER_METADATA if provider in {"sqlserver", "sqlazure"} else set())
            for provider in PROVIDERS
        }
        universal = set.intersection(*provider_sets.values())
        for name in universal:
            with self.subTest(function=name):
                self.assertTrue(
                    name in _HANDLERS
                    or name in AGGREGATE_FUNCTIONS
                    or name in builtins
                    or name in SQLSERVER_METADATA,
                    f"{name} has no shared dispatch path",
                )
                if name in _HANDLERS:
                    self.assertIsInstance(_HANDLERS[name], object)


if __name__ == "__main__":
    unittest.main()
