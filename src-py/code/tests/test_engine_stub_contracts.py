"""Behavioral checks for the documented C# NULL-contract function stubs."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import unittest

from dbsqllikemem.engine import NativeDatabase
from dbsqllikemem.engine.provider_functions import supported_functions


def _documented_stubs() -> frozenset[str]:
    path = (
        Path(__file__).resolve().parents[2]
        / "tools"
        / "function_coverage.py"
    )
    spec = importlib.util.spec_from_file_location(
        "dbsqllikemem_function_coverage", path
    )
    if spec is None or spec.loader is None:
        raise RuntimeError("Unable to load function_coverage.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return frozenset(module.DOCUMENTED_STUBS)


_STUBS = _documented_stubs()
_ARITY = {
    "EXTRACTVALUE": 2,
    "UPDATEXML": 3,
}


class StubContractTests(unittest.TestCase):
    def test_documented_stubs_return_null_on_supported_providers(self) -> None:
        providers = (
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
        checked = 0
        for provider in providers:
            names = sorted(_STUBS & set(supported_functions(provider)))
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    for name in names:
                        with self.subTest(provider=provider, function=name):
                            arguments = ", ".join(
                                "NULL" for _ in range(_ARITY.get(name, 1))
                            )
                            self.assertEqual(
                                connection.execute(
                                    f"SELECT {name}({arguments})"
                                ).fetchone(),
                                (None,),
                            )
                            checked += 1
        self.assertEqual(checked, 150)


if __name__ == "__main__":
    unittest.main()
