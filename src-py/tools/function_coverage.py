"""Inventory native functions and map each to test evidence or a documented stub.

Usage:
    py src-py/tools/function_coverage.py
    py src-py/tools/function_coverage.py --json
    py src-py/tools/function_coverage.py --write src-py/FUNCTION_COVERAGE.md
"""

from __future__ import annotations

import argparse
import io
import json
import os
from pathlib import Path
import re
import sys
import unittest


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
    "DB_ID",
    "DB_NAME",
    "OBJECT_ID",
    "OBJECT_NAME",
    "OBJECT_SCHEMA_NAME",
    "OBJECTPROPERTY",
    "OBJECTPROPERTYEX",
    "COLUMNPROPERTY",
    "COL_LENGTH",
    "COL_NAME",
    "SUSER_ID",
    "SUSER_NAME",
    "SUSER_SID",
    "SUSER_SNAME",
    "USER_ID",
    "USER_NAME",
    "CONTEXT_INFO",
    "SESSION_CONTEXT",
    "SESSIONPROPERTY",
    "APP_NAME",
    "CONNECTIONPROPERTY",
    "DATABASEPROPERTYEX",
    "SCHEMA_ID",
    "SCHEMA_NAME",
    "SERVERPROPERTY",
    "ORIGINAL_DB_NAME",
    "ORIGINAL_LOGIN",
    "DATABASE_PRINCIPAL_ID",
    "TYPE_ID",
    "TYPE_NAME",
    "TYPEPROPERTY",
    "HOST_ID",
    "HOST_NAME",
    "IS_MEMBER",
    "IS_ROLEMEMBER",
    "IS_SRVROLEMEMBER",
    "SESSION_ID",
    "XACT_STATE",
    "CURRENT_REQUEST_ID",
    "CURRENT_TRANSACTION_ID",
    "GETANSINULL",
    "GROUPING",
    "GROUPING_ID",
}

DOCUMENTED_SYNTAX = {
    "DEFAULT",
    "EXTRACT",
}

DOCUMENTED_STUBS = {
    "APPLOCK_MODE",
    "APPLOCK_TEST",
    "ASSEMBLYPROPERTY",
    "CERTENCODED",
    "CERTPRIVATEKEY",
    "CLUSTER_DETAILS",
    "CLUSTER_DISTANCE",
    "CLUSTER_ID",
    "CLUSTER_PROBABILITY",
    "CLUSTER_SET",
    "CUBE_TABLE",
    "CURSOR_STATUS",
    "DATAOBJ_TO_MAT_PARTITION",
    "DATAOBJ_TO_PARTITION",
    "EXTRACTVALUE",
    "FEATURE_COMPARE",
    "FEATURE_DETAILS",
    "FEATURE_ID",
    "FEATURE_SET",
    "FEATURE_VALUE",
    "FILEGROUP_ID",
    "FILEGROUP_NAME",
    "FILEGROUPPROPERTY",
    "FILEPROPERTY",
    "FILE_ID",
    "FILE_IDEX",
    "FILE_NAME",
    "FULLTEXTCATALOGPROPERTY",
    "FULLTEXTSERVICEPROPERTY",
    "GET_FILESTREAM_TRANSACTION_CONTEXT",
    "HAS_PERMS_BY_NAME",
    "INDEX_COL",
    "INDEXKEY_PROPERTY",
    "INDEXPROPERTY",
    "MAKE_REF",
    "MIN_ACTIVE_ROWVERSION",
    "NCGR",
    "OBJECT_DEFINITION",
    "ORA_DM_PARTITION_NAME",
    "ORA_DST_AFFECTED",
    "ORA_DST_CONVERT",
    "ORA_DST_ERROR",
    "POWERMULTISET",
    "POWERMULTISET_BY_CARDINALITY",
    "PREDICTION",
    "PREDICTION_BOUNDS",
    "PREDICTION_COST",
    "PREDICTION_DETAILS",
    "PREDICTION_PROBABILITY",
    "PREDICTION_SET",
    "PRESENTNNV",
    "PRESENTV",
    "PWDCOMPARE",
    "PWDENCRYPT",
    "RATIO_TO_REPORT",
    "SCN_TO_TIMESTAMP",
    "STATS_BINOMIAL_TEST",
    "STATS_CROSSTAB",
    "STATS_DATE",
    "STATS_F_TEST",
    "STATS_KS_TEST",
    "STATS_MODE",
    "STATS_MW_TEST",
    "STATS_ONE_WAY_ANOVA",
    "STATS_T_TEST_INDEP",
    "STATS_T_TEST_INDEPU",
    "STATS_T_TEST_ONE",
    "STATS_T_TEST_PAIRED",
    "STATS_WSR_TEST",
    "SYS_CONNECT_BY_PATH",
    "SYS_DBURIGEN",
    "SYS_OP_ZONE_ID",
    "SYS_TYPEID",
    "SYS_XMLAGG",
    "SYS_XMLGEN",
    "TIMESTAMP_TO_SCN",
    "TO_APPROX_COUNT_DISTINCT",
    "TO_APPROX_PERCENTILE",
    "UPDATEXML",
    "XMLAGG",
    "XMLCAST",
    "XMLCDATA",
    "XMLCOLATTVAL",
    "XMLCOMMENT",
    "XMLCONCAT",
    "XMLDIFF",
    "XMLELEMENT",
    "XMLEXISTS",
    "XMLFOREST",
    "XMLISVALID",
    "XMLPARSE",
    "XMLPATCH",
    "XMLPI",
    "XMLQUERY",
    "XMLROOT",
    "XMLSEQUENCE",
    "XMLSERIALIZE",
    "XMLTABLE",
    "XMLTRANSFORM",
}


def _root() -> Path:
    return Path(__file__).resolve().parents[1]


def _import_catalog():
    code = _root() / "code"
    sys.path.insert(0, str(code))
    tools = Path(__file__).resolve().parent
    sys.path.insert(0, str(tools))
    from catalog_audit import _BUILTINS, native_catalog
    from dbsqllikemem.engine.executor import AGGREGATE_FUNCTIONS
    from dbsqllikemem.engine.provider_functions import supported_functions

    return _BUILTINS, native_catalog, AGGREGATE_FUNCTIONS, supported_functions


def _test_text() -> str:
    chunks: list[str] = []
    for folder in ("code/tests", "extensions/tests", "benchmark/tests"):
        path = _root() / folder
        if not path.exists():
            continue
        for file in path.glob("*.py"):
            chunks.append(file.read_text(encoding="utf-8", errors="ignore"))
    return "\n".join(chunks)


def _pattern(name: str) -> re.Pattern[str]:
    aliases = {
        "NEXT_VALUE_FOR": r"NEXT\s+VALUE\s+FOR",
        "PREVIOUS_VALUE_FOR": r"PREVIOUS\s+VALUE\s+FOR",
    }
    return re.compile(
        rf"(?<![A-Z0-9_])(?:{aliases.get(name, re.escape(name))})(?![A-Z0-9_])",
        re.IGNORECASE,
    )


def _provider_catalog(provider: str, builtins, aggregates, supported) -> set[str]:
    names = set(supported(provider)) | set(aggregates) | set(builtins)
    if provider in {"sqlserver", "sqlazure"}:
        names |= SQLSERVER_METADATA
    return names


def _trace_tests() -> dict[str, set[str]]:
    """Run the test suites and record functions evaluated by the native engine."""

    root = _root()
    for path in (
        root / "code",
        root / "extensions",
        root / "benchmark",
        Path(os.environ.get("TEMP", "")) / "dbslm_deps",
    ):
        if path.exists():
            sys.path.insert(0, str(path))
    from dbsqllikemem.engine import ast as ast_module
    from dbsqllikemem.engine import executor as executor_module

    trace: dict[str, set[str]] = {}

    def record(provider: str, name: str) -> None:
        trace.setdefault(provider, set()).add(name.upper())

    original_evaluate = executor_module.Executor.evaluate
    original_table = executor_module.Executor._table_function_source

    def traced_evaluate(self, expr, context, *, aliases=None):
        if isinstance(expr, ast_module.FunctionCall):
            record(self.dialect.name, expr.name)
        elif isinstance(expr, ast_module.NextValue):
            record(self.dialect.name, f"{expr.operation}_VALUE_FOR")
        elif isinstance(expr, ast_module.MatchAgainst):
            record(self.dialect.name, "MATCH")
        elif isinstance(expr, ast_module.Cast):
            record(self.dialect.name, expr.source)
        elif isinstance(expr, ast_module.DefaultValue):
            record(self.dialect.name, "DEFAULT")
        elif (
            isinstance(expr, ast_module.ColumnRef)
            and expr.name.upper() == "DBTIMEZONE"
        ):
            record(self.dialect.name, "DBTIMEZONE")
        return original_evaluate(self, expr, context, aliases=aliases)

    def traced_table(self, source, outer_scope=None):
        record(self.dialect.name, source.name)
        return original_table(self, source, outer_scope)

    def run_suites(alias_map: dict[str, str] | None = None) -> None:
        engine_module = sys.modules.get("dbsqllikemem.engine")
        original_database = getattr(engine_module, "NativeDatabase", None)
        patched_modules = []
        if alias_map and original_database is not None:
            def aliased(provider, *args, **kwargs):
                return original_database(alias_map.get(provider, provider), *args, **kwargs)

            setattr(engine_module, "NativeDatabase", aliased)
            for module_name, module in list(sys.modules.items()):
                if module_name.startswith("test_") and getattr(
                    module, "NativeDatabase", None
                ) is original_database:
                    setattr(module, "NativeDatabase", aliased)
                    patched_modules.append(module)
        loader = unittest.TestLoader()
        suite = unittest.TestSuite()
        for folder in ("code/tests", "extensions/tests", "benchmark/tests"):
            path = root / folder
            if path.exists():
                suite.addTests(
                    loader.discover(str(path), pattern="test_*.py", top_level_dir=str(path))
                )
        result = unittest.TextTestRunner(stream=io.StringIO(), verbosity=0).run(suite)
        if alias_map and original_database is not None:
            setattr(engine_module, "NativeDatabase", original_database)
            for module in patched_modules:
                setattr(module, "NativeDatabase", original_database)
        if not result.wasSuccessful() and alias_map is None:
            print(
                f"trace warning: {len(result.errors)} errors, "
                f"{len(result.failures)} failures",
                file=sys.stderr,
            )

    executor_module.Executor.evaluate = traced_evaluate
    executor_module.Executor._table_function_source = traced_table
    try:
        run_suites()
        run_suites({"mysql": "mariadb"})
        run_suites({"sqlserver": "sqlazure"})
    finally:
        executor_module.Executor.evaluate = original_evaluate
        executor_module.Executor._table_function_source = original_table
    return trace


def inventory(trace: dict[str, set[str]] | None = None) -> dict[str, object]:
    builtins, native_catalog, aggregates, supported = _import_catalog()
    native = set(native_catalog())
    stubs = native & DOCUMENTED_STUBS
    syntax = native & DOCUMENTED_SYNTAX
    providers: dict[str, object] = {}
    if trace is None:
        text = _test_text()
        covered = {name for name in native if _pattern(name).search(text)}
        executed_per_provider = {
            provider: covered for provider in PROVIDERS
        }
    else:
        executed = set().union(*trace.values()) if trace else set()
        covered = native & executed
        executed_per_provider = {
            provider: trace.get(provider, set()) for provider in PROVIDERS
        }
    uncovered = sorted(native - covered - stubs - syntax)
    provider_sets = {
        provider: _provider_catalog(provider, builtins, aggregates, supported)
        for provider in PROVIDERS
    }
    universal = set.intersection(*provider_sets.values())
    for provider in PROVIDERS:
        names = provider_sets[provider] - universal
        provider_covered = names & executed_per_provider[provider]
        provider_stubs = {name for name in names if name in stubs}
        provider_uncovered = sorted(
            names - provider_covered - provider_stubs - syntax
        )
        providers[provider] = {
            "total": len(names),
            "covered": len(provider_covered),
            "documented_stubs": len(provider_stubs),
            "uncovered": provider_uncovered,
        }
    universal_covered = universal & covered
    return {
        "native": len(native),
        "covered": len(covered),
        "documented_stubs": len(stubs),
        "documented_syntax": len(syntax),
        "uncovered": uncovered,
        "trace": trace is not None,
        "universal": {
            "total": len(universal),
            "covered": len(universal_covered),
            "documented_stubs": len(universal & stubs),
            "uncovered": sorted(universal - universal_covered - stubs - syntax),
        },
        "providers": providers,
    }


def _markdown(payload: dict[str, object]) -> str:
    mode = (
        "Coverage means the native executor evaluated the function while the four "
        "test suites ran."
        if payload.get("trace")
        else "Coverage means the function name appears in at least one Python test file. "
        "Use `--trace` to require an actual native execution."
    )
    lines = [
        "# Function coverage inventory",
        "",
        "Generated by `py src-py/tools/function_coverage.py --trace --write src-py/FUNCTION_COVERAGE.md`.",
        "",
        mode,
        "",
        f"- Native functions: {payload['native']}",
        f"- Names exercised by tests: {payload['covered']}",
        f"- Documented C# stubs: {payload['documented_stubs']}",
        f"- Documented SQL syntax constructs: {payload['documented_syntax']}",
        f"- Uncovered: {len(payload['uncovered'])}",
        f"- Universal shared functions (identical support in every profile): "
        f"{payload['universal']['total']} total, "
        f"{payload['universal']['covered']} exercised",
        "",
        "## By provider",
        "",
        "Provider rows count only names that are not universal across all profiles. "
        "Universal shared functions are reported separately because they take the "
        "same registration and implementation path in every provider.",
        "",
        "| Provider | Specific | Covered | Stubs | Uncovered |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for provider, data in payload["providers"].items():
        lines.append(
            f"| {provider} | {data['total']} | {data['covered']} | "
            f"{data['documented_stubs']} | {len(data['uncovered'])} |"
        )
    lines += ["", "## Universal shared functions", ""]
    lines += [
        "These names are registered for every provider and resolve through one "
        "shared handler or one shared aggregate path; no provider-conditional "
        "branch is selected for them. The equivalence is asserted by "
        "`test_engine_universal_equivalence.py`.",
        "",
        f"- Total: {payload['universal']['total']}",
        f"- Exercised: {payload['universal']['covered']}",
        f"- Documented stubs: {payload['universal']['documented_stubs']}",
        f"- Uncovered: {len(payload['universal']['uncovered'])}",
    ]
    lines += ["", "## Uncovered functions", ""]
    if payload["uncovered"]:
        lines += [f"- `{name}`" for name in payload["uncovered"]]
    else:
        lines.append("None.")
    lines += ["", "## Documented stubs", ""]
    lines += [f"- `{name}`" for name in sorted(DOCUMENTED_STUBS)]
    lines += [
        "",
        "All listed stubs are exercised as NULL contracts by "
        "`test_engine_stub_contracts.py` on every provider that registers them.",
        "",
    ]
    lines += ["", "## Documented SQL syntax constructs", ""]
    lines += [f"- `{name}`" for name in sorted(DOCUMENTED_SYNTAX)]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--write", type=Path)
    options = parser.parse_args(argv)
    payload = inventory(_trace_tests() if options.trace else None)
    if options.write:
        options.write.write_text(_markdown(payload), encoding="utf-8", newline="\r\n")
    if options.json:
        print(json.dumps(payload, indent=2))
        return 0
    print(f"mode: {'execution trace' if payload.get('trace') else 'name scan'}")
    print(f"native functions: {payload['native']}")
    print(f"covered by tests: {payload['covered']}")
    print(f"documented stubs: {payload['documented_stubs']}")
    print(f"documented syntax: {payload['documented_syntax']}")
    print(f"uncovered: {len(payload['uncovered'])}")
    for name in payload["uncovered"]:
        print(name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
