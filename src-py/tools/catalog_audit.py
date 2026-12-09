"""Compare the C# scalar-function catalog with the native Python catalog.

Usage:
    py src-py/tools/catalog_audit.py
    py src-py/tools/catalog_audit.py --json
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
import sys


TYPE_NAMES = {
    "BIGINT",
    "BINARY",
    "BIT",
    "BLOB",
    "BOOLEAN",
    "BPCHAR",
    "CHAR",
    "CLOB",
    "DBCLOB",
    "DATE",
    "DATETIME",
    "DATETIME2",
    "DATETIMEOFFSET",
    "DECIMAL",
    "DOUBLE",
    "DOUBLE_PRECISION",
    "FLOAT",
    "FLOAT4",
    "FLOAT8",
    "GRAPHIC",
    "IMAGE",
    "INT",
    "INTEGER",
    "INTERVAL",
    "JSON",
    "JSONB",
    "MONEY",
    "NCHAR",
    "NTEXT",
    "NUMERIC",
    "NVARCHAR",
    "OBJECT",
    "RAW",
    "REAL",
    "ROWID",
    "SMALLDATETIME",
    "SMALLINT",
    "STRING_ARRAY",
    "TEXT",
    "TIME",
    "TIMESTAMP",
    "TINYINT",
    "UNIQUEIDENTIFIER",
    "VARBINARY",
    "VARCHAR",
    "VARGRAPHIC",
}
_REGISTRATION = re.compile(
    r"(?:CreateScalar|CreateScalarDefinition|AddScalarFunction|AddScalarFunctions|Register)\s*\([^;]*",
    re.IGNORECASE,
)
_QUOTED = re.compile(r'"([A-Z][A-Z0-9_]{1,35})"')
_ATTRIBUTE = re.compile(r'\[ScalarFunction\(\s*"([A-Z][A-Z0-9_]{1,35})"')
_BUILTINS = {
    "ABS",
    "CEIL",
    "CEILING",
    "CONCAT",
    "COALESCE",
    "CONVERT",
    "CAST",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "SESSION_USER",
    "SYSTEM_USER",
    "CURRVAL",
    "NEXTVAL",
    "LASTVAL",
    "SETVAL",
    "PARSE",
    "TRY_PARSE",
    "CHARACTER_LENGTH",
    "CHAR_LENGTH",
    "UCASE",
    "ROWCOUNT",
    "ROWCOUNT_BIG",
    "CHANGES",
    "TRUNC",
    "NVL",
    "NVL2",
    "IFNULL",
    "ISNULL",
    "CURRENT_DATABASE",
    "CURRENT_SCHEMA",
    "CURDATE",
    "CURTIME",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "GETDATE",
    "GETUTCDATE",
    "SYSDATETIME",
    "NOW",
    "DAY",
    "MONTH",
    "HOUR",
    "MINUTE",
    "SECOND",
    "YEAR",
    "EXTRACT",
    "IF",
    "IIF",
    "LEN",
    "LIKE",
    "MATCH",
    "JSON_EACH",
    "JSONB_EACH",
    "JSON_TREE",
    "JSONB_TREE",
    "OPENJSON",
    "JSON_TABLE",
    "STRING_SPLIT",
    "FLOOR",
    "GREATEST",
    "JSON_ARRAY",
    "JSON_EXTRACT",
    "JSON_LENGTH",
    "JSON_OBJECT",
    "JSON_QUERY",
    "JSON_TYPE",
    "JSON_VALID",
    "JSON_VALUE",
    "LEAST",
    "LENGTH",
    "LOWER",
    "LTRIM",
    "MID",
    "MOD",
    "NULLIF",
    "POWER",
    "POW",
    "REPLACE",
    "ROUND",
    "RTRIM",
    "SIGN",
    "SQRT",
    "SUBSTR",
    "SUBSTRING",
    "TRIM",
    "UPPER",
}


def _source_root() -> Path:
    return Path(__file__).resolve().parents[2] / "src" / "code"


def extract_csharp_functions(root: Path) -> set[str]:
    """Return function names registered by the C# scalar registries/evaluators."""

    names: set[str] = set()
    candidates = list(root.glob("DbSqlLikeMem/Query/Execution/**/*.cs"))
    candidates += list(root.glob("DbSqlLikeMem/Dialect/*ScalarFunctionRegistry.cs"))
    candidates += list(root.glob("DbSqlLikeMem.*/*ScalarFunctionRegistry.cs"))
    for path in candidates:
        text = path.read_text(encoding="utf-8", errors="ignore")
        for registration in _REGISTRATION.finditer(text):
            for name in _QUOTED.findall(registration.group(0)):
                if name not in TYPE_NAMES:
                    names.add(name)
        for name in _ATTRIBUTE.findall(text):
            if name not in TYPE_NAMES:
                names.add(name)
    return names


def native_catalog() -> set[str]:
    """Return names exposed by the native scalar/aggregate/metadata catalog."""

    code = Path(__file__).resolve().parents[1] / "code"
    sys.path.insert(0, str(code))
    from dbsqllikemem.engine.executor import AGGREGATE_FUNCTIONS
    from dbsqllikemem.engine.provider_functions import supported_functions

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
    names = set().union(*(supported_functions(provider) for provider in providers))
    names |= set(AGGREGATE_FUNCTIONS) | _BUILTINS
    names |= {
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
        "SYS_CONTEXT",
        "USERENV",
        "APP_NAME",
        "CONNECTIONPROPERTY",
        "DATABASEPROPERTYEX",
        "BTRIM",
        "CONNECTION_ID",
        "DATABASE",
        "SCHEMA",
        "SCHEMA_ID",
        "SCHEMA_NAME",
        "SERVERPROPERTY",
        "SESSIONPROPERTY",
        "ORIGINAL_DB_NAME",
        "ORIGINAL_LOGIN",
        "USER",
        "VERSION",
        "CURRENT_CATALOG",
        "CURRENT_SCHEMAS",
        "CURRENT_SETTING",
        "CURRENT_ROLE",
        "LAST_INSERT_ID",
        "SCOPE_IDENTITY",
        "ROW_COUNT",
        "FOUND_ROWS",
        "DEFAULT",
        "TRY_CAST",
        "TRY_CONVERT",
        "TRUNCATE",
        "NEXT_VALUE_FOR",
        "PREVIOUS_VALUE_FOR",
        "GROUP_ID",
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
        "APPROX_COUNT_DISTINCT",
        "APPROX_COUNT_DISTINCT_AGG",
        "APPROX_COUNT_DISTINCT_DETAIL",
        "APPROX_MEDIAN",
        "APPROX_PERCENTILE",
        "APPROX_PERCENTILE_AGG",
        "APPROX_PERCENTILE_DETAIL",
        "REGR_COUNT",
        "REGR_AVGX",
        "REGR_AVGY",
        "REGR_SXX",
        "REGR_SYY",
        "REGR_SXY",
        "REGR_SLOPE",
        "REGR_INTERCEPT",
        "REGR_R2",
    }
    return names


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true")
    options = parser.parse_args(argv)
    root = _source_root()
    if not root.exists():
        print(f"C# source tree not found: {root}")
        return 1
    csharp = extract_csharp_functions(root)
    native = native_catalog()
    missing = sorted(csharp - native)
    payload = {
        "csharp": len(csharp),
        "native": len(native),
        "missing": missing,
    }
    if options.json:
        print(json.dumps(payload, indent=2))
    else:
        print(f"C# functions: {len(csharp)}")
        print(f"native functions: {len(native)}")
        print(f"missing: {len(missing)}")
        for name in missing:
            print(name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
