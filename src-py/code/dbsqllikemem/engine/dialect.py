"""Provider dialects for the native engine.

The dialect owns version resolution, identifier quoting, type parsing and the
error codes used by the shared executor. Behavioral flags mirror
``SqlDialectBase`` and the provider overrides in the C# implementation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Sequence

from . import errors
from .db_types import DbType, parse_sql_type


@dataclass
class Dialect:
    """Describe one provider profile and its version-specific capabilities."""

    name: str
    versions: tuple[str, ...]
    default_schema: str = "DefaultSchema"
    schema_aliases: tuple[str, ...] = ()
    quote_open: str = '"'
    quote_close: str = '"'
    text_case_insensitive: bool = False
    like_case_insensitive: bool = True
    like_default_escape: str | None = None
    implicit_numeric_string: bool = True
    pipe_concat: bool = False
    plus_concat: bool = False
    plus_concat_null_on_null: bool = True
    supports_release_savepoint: bool = True
    release_savepoint_sql_is_noop: bool = False
    supports_order_by_nulls: bool = True
    supports_top: bool = False
    supports_first: bool = False
    supports_limit: bool = True
    supports_on_conflict: bool = False
    supports_on_duplicate: bool = False
    supports_returning: bool = False
    supports_cte_materialized: bool = False
    supports_guid_input_output: bool = True
    supports_datetimeoffset_input_output: bool = True
    feature_min_versions: dict[str, tuple[int, ...]] = field(default_factory=dict)
    version: str = ""

    def __post_init__(self) -> None:
        if not self.versions:
            raise ValueError("A dialect requires at least one simulated version")
        self.version = self.resolve_version(self.version or None)

    def resolve_version(self, value: str | int | None) -> str:
        """Resolve a user-supplied version to one of the simulated versions."""

        if value is None:
            return self.versions[-1]
        supplied = str(value).strip()
        for version in self.versions:
            if supplied == version or supplied == version.replace(".", ""):
                return version
        supported = ", ".join(self.versions)
        raise ValueError(
            f"Unsupported {self.name} version {value!r}. Choose {supported}."
        )

    @property
    def version_tuple(self) -> tuple[int, ...]:
        """Return the selected version as a tuple of integers."""

        return tuple(int(part) for part in self.version.split("."))

    @property
    def sqlserver_year(self) -> int:
        """Return the simulated SQL Server year for SQL Server and Azure."""

        if self.name != "sqlazure":
            return self.version_tuple[0]
        compatibility_years = {
            100: 2008,
            110: 2012,
            120: 2014,
            130: 2016,
            140: 2017,
            150: 2019,
            160: 2022,
            170: 2025,
        }
        level = self.version_tuple[0]
        return compatibility_years.get(level, level)

    def supports(self, feature: str) -> bool:
        """Return whether the selected version exposes a feature."""

        minimum = self.feature_min_versions.get(feature)
        if minimum is None:
            return True
        current = self.version_tuple
        width = max(len(current), len(minimum))
        return current + (0,) * (width - len(current)) >= minimum + (0,) * (
            width - len(minimum)
        )

    def require(self, feature: str, label: str | None = None) -> None:
        """Raise ``UnsupportedFeatureError`` when the version lacks a feature."""

        if self.supports(feature):
            return
        minimum = self.feature_min_versions[feature]
        required = ".".join(str(part) for part in minimum)
        raise errors.UnsupportedFeatureError(
            f"{label or feature} requires {self.name} {required}",
            provider=self.name,
            code=None,
        )

    def quote_identifier(self, value: str) -> str:
        """Quote one identifier with the provider rules."""

        if not value or "\0" in value:
            raise ValueError("SQL identifiers must be nonempty and cannot contain NUL")
        return self.quote_open + value.replace(self.quote_close, self.quote_close * 2) + self.quote_close

    def parse_type(self, name: str, raw_args: str | None = None) -> tuple[DbType, int | None, int | None]:
        """Parse a SQL type name into the shared metadata tuple."""

        return parse_sql_type(name, raw_args)

    # --- error factories -------------------------------------------------

    def _error(self, kind: type[errors.SqlMockError], message: str, code: int | None) -> errors.SqlMockError:
        return kind(message, provider=self.name, code=code)

    def duplicate_key(self, value: object, key: str) -> errors.SqlMockError:
        return self._error(
            errors.DuplicateKeyError,
            errors.duplicate_key(value, key),
            errors.CODE_DUPLICATE_KEY,
        )

    def unknown_column(self, column: str) -> errors.SqlMockError:
        return self._error(
            errors.UnknownColumnError,
            errors.unknown_column(column),
            errors.CODE_UNKNOWN_COLUMN,
        )

    def column_cannot_be_null(self, column: str) -> errors.SqlMockError:
        return self._error(
            errors.NullViolationError,
            errors.column_cannot_be_null(column),
            errors.CODE_COLUMN_CANNOT_BE_NULL,
        )

    def foreign_key_fails(self, column: str, referenced_table: str) -> errors.SqlMockError:
        return self._error(
            errors.ForeignKeyViolationError,
            errors.foreign_key_fails(column, referenced_table),
            errors.CODE_FOREIGN_KEY_FAILS,
        )

    def referenced_row(self, table: str) -> errors.SqlMockError:
        return self._error(
            errors.ReferencedRowError,
            errors.referenced_row(table),
            errors.CODE_REFERENCED_ROW,
        )

    def data_too_long(self, column: str) -> errors.SqlMockError:
        return self._error(
            errors.DataTooLongError,
            errors.data_too_long_for_column(column),
            errors.CODE_DATA_TOO_LONG,
        )

    def data_truncated(self, column: str) -> errors.SqlMockError:
        return self._error(
            errors.DataTruncatedError,
            errors.data_truncated_for_column(column),
            errors.CODE_DATA_TRUNCATED,
        )


@dataclass
class SqliteDialect(Dialect):
    """SQLite uses case-sensitive text and the pipe concatenation operator."""

    name: str = "sqlite"
    versions: tuple[str, ...] = ("3.24", "3.25", "3.33", "3.35", "3.38", "3.40", "3.51")
    default_schema: str = "DefaultSchema"
    schema_aliases: tuple[str, ...] = ("main",)
    pipe_concat: bool = True
    supports_on_conflict: bool = True
    supports_returning: bool = True
    feature_min_versions: dict[str, tuple[int, ...]] = field(default_factory=lambda: {
        "window": (3, 25),
        "update_from": (3, 33),
        "nullable_order": (3, 30),
        "returning": (3, 35),
        "json": (3, 38),
        "right_join": (3, 40),
    })


@dataclass
class MySqlDialect(Dialect):
    """MySQL uses case-insensitive text comparisons and backtick quoting."""

    name: str = "mysql"
    versions: tuple[str, ...] = ("3.0", "4.0", "5.5", "5.6", "5.7", "8.0", "8.4")
    quote_open: str = "`"
    quote_close: str = "`"
    text_case_insensitive: bool = True
    like_case_insensitive: bool = True
    like_default_escape: str | None = "\\"
    supports_order_by_nulls: bool = False
    supports_on_duplicate: bool = True
    feature_min_versions: dict[str, tuple[int, ...]] = field(default_factory=lambda: {
        "cte": (8, 0),
        "window": (8, 0),
    })


@dataclass
class MariaDbDialect(MySqlDialect):
    """MariaDB shares MySQL syntax with version-gated features of its own."""

    name: str = "mariadb"
    versions: tuple[str, ...] = ("10.3", "10.5", "10.6", "10.8", "11.0")
    supports_returning: bool = True
    feature_min_versions: dict[str, tuple[int, ...]] = field(default_factory=lambda: {
        "cte": (10, 2),
        "window": (10, 2),
        "returning": (10, 5),
        "json_table": (10, 6),
    })


@dataclass
class PostgreSqlDialect(Dialect):
    """PostgreSQL compares text ordinally and supports pipe concatenation."""

    name: str = "postgresql"
    versions: tuple[str, ...] = ("6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16", "17")
    default_schema: str = "public"
    schema_aliases: tuple[str, ...] = ("DefaultSchema",)
    like_case_insensitive: bool = False
    pipe_concat: bool = True
    supports_on_conflict: bool = True
    supports_returning: bool = True
    supports_cte_materialized: bool = True
    feature_min_versions: dict[str, tuple[int, ...]] = field(default_factory=lambda: {
        "on_conflict": (9, 0),
        "materialized": (9, 3),
        "merge": (15, 0),
        "json_table": (17, 0),
    })


@dataclass
class SqlServerDialect(Dialect):
    """SQL Server uses case-insensitive comparisons and bracket quoting."""

    name: str = "sqlserver"
    versions: tuple[str, ...] = ("7", "2000", "2005", "2008", "2012", "2014", "2016", "2017", "2019", "2022")
    default_schema: str = "dbo"
    schema_aliases: tuple[str, ...] = ("DefaultSchema",)
    quote_open: str = "["
    quote_close: str = "]"
    supports_order_by_nulls: bool = False
    supports_top: bool = True
    supports_limit: bool = False
    text_case_insensitive: bool = True
    plus_concat: bool = True
    supports_release_savepoint: bool = False
    release_savepoint_sql_is_noop: bool = True
    feature_min_versions: dict[str, tuple[int, ...]] = field(default_factory=lambda: {
        "cte": (2005,),
        "merge": (2008,),
        "offset_fetch": (2012,),
        "sequence": (2012,),
        "json": (2016,),
        "openjson": (2016,),
    })


@dataclass
class SqlAzureDialect(SqlServerDialect):
    """Azure SQL follows SQL Server syntax with Azure version numbers."""

    name: str = "sqlazure"
    versions: tuple[str, ...] = ("100", "110", "120", "130", "140", "150", "160", "170")
    schema_aliases: tuple[str, ...] = ("DefaultSchema", "dbo")
    feature_min_versions: dict[str, tuple[int, ...]] = field(default_factory=lambda: {
        "cte": (100,),
        "merge": (100,),
        "offset_fetch": (110,),
        "sequence": (110,),
        "json": (130,),
        "openjson": (130,),
    })


@dataclass
class OracleDialect(Dialect):
    """Oracle compares text ordinally and supports pipe concatenation."""

    name: str = "oracle"
    versions: tuple[str, ...] = ("7", "8", "9", "10", "11", "12", "18", "19", "21", "23")
    schema_aliases: tuple[str, ...] = ("DefaultSchema",)
    like_case_insensitive: bool = False
    pipe_concat: bool = True
    supports_limit: bool = False
    supports_release_savepoint: bool = False
    supports_guid_input_output: bool = False


@dataclass
class FirebirdDialect(Dialect):
    """Firebird compares text ordinally and supports pipe concatenation."""

    name: str = "firebird"
    versions: tuple[str, ...] = ("2.1", "2.5", "3.0", "4.0", "5.0")
    schema_aliases: tuple[str, ...] = ("DefaultSchema",)
    pipe_concat: bool = True
    supports_first: bool = True
    supports_limit: bool = False
    supports_returning: bool = True
    supports_guid_input_output: bool = False
    supports_datetimeoffset_input_output: bool = False
    feature_min_versions: dict[str, tuple[int, ...]] = field(default_factory=lambda: {
        "execute_block": (1, 5),
        "merge": (2, 1),
        "returning": (2, 0),
    })


@dataclass
class Db2Dialect(Dialect):
    """DB2 compares text ordinally and supports pipe concatenation."""

    name: str = "db2"
    versions: tuple[str, ...] = ("8", "9", "10", "11")
    schema_aliases: tuple[str, ...] = ("DefaultSchema",)
    pipe_concat: bool = True
    supports_limit: bool = False
    supports_guid_input_output: bool = False
    feature_min_versions: dict[str, tuple[int, ...]] = field(default_factory=lambda: {
        "merge": (9,),
        "cte": (8,),
    })


@dataclass
class AutoDialect(SqliteDialect):
    """Auto resolution starts from SQLite until a provider marker is found."""

    name: str = "auto"
    supports_top: bool = True
    supports_first: bool = True


_DIALECTS: dict[str, type[Dialect]] = {
    "sqlite": SqliteDialect,
    "mysql": MySqlDialect,
    "mariadb": MariaDbDialect,
    "postgresql": PostgreSqlDialect,
    "sqlserver": SqlServerDialect,
    "sqlazure": SqlAzureDialect,
    "oracle": OracleDialect,
    "firebird": FirebirdDialect,
    "db2": Db2Dialect,
    "auto": AutoDialect,
}

_ALIASES = {
    "sqlite3": "sqlite",
    "mssql": "sqlserver",
    "tsql": "sqlserver",
    "azuresql": "sqlazure",
    "azure-sql": "sqlazure",
    "azure_sql": "sqlazure",
    "npgsql": "postgresql",
    "postgres": "postgresql",
    "pgsql": "postgresql",
    "maria": "mariadb",
}


def canonical_provider(name: str) -> str:
    """Return the canonical provider name for an alias."""

    key = name.strip().casefold()
    key = _ALIASES.get(key, key)
    if key not in _DIALECTS:
        supported = ", ".join(sorted(_DIALECTS))
        raise ValueError(f"Unsupported provider {name!r}. Choose {supported}.")
    return key


def get_dialect(provider: str, version: str | int | None = None) -> Dialect:
    """Create a dialect instance for a provider and simulated version."""

    key = canonical_provider(provider)
    dialect_type = _DIALECTS[key]
    return dialect_type(version="" if version is None else str(version))


def provider_versions(provider: str) -> tuple[str, ...]:
    """Return the simulated versions of one provider."""

    return _DIALECTS[canonical_provider(provider)]().versions


__all__ = [
    "AutoDialect",
    "Db2Dialect",
    "Dialect",
    "FirebirdDialect",
    "MariaDbDialect",
    "MySqlDialect",
    "OracleDialect",
    "PostgreSqlDialect",
    "SqlAzureDialect",
    "SqlServerDialect",
    "SqliteDialect",
    "canonical_provider",
    "get_dialect",
    "provider_versions",
]
