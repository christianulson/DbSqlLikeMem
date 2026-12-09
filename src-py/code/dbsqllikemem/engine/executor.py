"""Native statement executor.

The executor evaluates the AST against ``DatabaseMock`` tables. It owns the
same validation order as the C# mock: value conversion, size and precision,
nullability, primary key, then row publication.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timezone
from decimal import Decimal
from functools import cmp_to_key
import json
import math
import os
import re
import socket
from zlib import crc32
from typing import Any, Iterable, Mapping, Sequence

from . import ast
from . import errors
from . import provider_functions
from .db_types import (
    DbType,
    compare_values,
    convert_value,
    infer_db_type,
    like as like_match,
    parse_sql_type,
    python_type,
    truthy,
)
from .dialect import Dialect
from .models import ColumnDef, DatabaseMock, PartitionDef, SchemaMock, TableMock, identifier_key, normalize_identifier
from .routines import (
    FunctionDef,
    FunctionParameter,
    ProcedureDef,
    ProcedureParameter,
    ProcedureResult,
    execute_definition,
)
from .procedural import execute_procedural_block
from .parser import parse, split_statements


AGGREGATE_FUNCTIONS = frozenset(
    {
        "COUNT",
        "COUNT_BIG",
        "SUM",
        "AVG",
        "MIN",
        "MAX",
        "TOTAL",
        "STD",
        "STDEV",
        "STDEVP",
        "STDDEV",
        "STDDEV_POP",
        "STDDEV_SAMP",
        "VAR",
        "VARP",
        "VAR_POP",
        "VAR_SAMP",
        "VARIANCE",
        "VARIANCE_SAMP",
        "BIT_AND",
        "BIT_OR",
        "BIT_XOR",
        "BOOL_AND",
        "BOOL_OR",
        "EVERY",
        "CV",
        "GROUP_ID",
        "GROUPING",
        "GROUPING_ID",
        "ANY_VALUE",
        "MEDIAN",
        "CORR",
        "CORRELATION",
        "COVAR_POP",
        "COVAR_SAMP",
        "COVARIANCE",
        "COVARIANCE_SAMP",
        "STRING_AGG",
        "LISTAGG",
        "LIST",
        "GROUP_CONCAT",
        "JSON_ARRAYAGG",
        "JSON_AGG",
        "JSONB_AGG",
        "JSON_OBJECTAGG",
        "JSON_GROUP_OBJECT",
        "JSON_OBJECT_AGG",
        "JSONB_OBJECT_AGG",
        "ARRAY_AGG",
        "COLLECT",
        "PERCENTILE",
        "PERCENTILE_CONT",
        "PERCENTILE_DISC",
        "CHECKSUM_AGG",
        "XMLAGG",
    }
)
_UNKNOWN = object()


def _is_aggregate_name(name: str) -> bool:
    upper = name.upper()
    return (
        upper in AGGREGATE_FUNCTIONS
        or upper.startswith("REGR_")
        or upper.startswith("STATS_")
        or upper.startswith("APPROX_")
    )


def _temporal_part(name: str, value: object) -> object:
    """Extract a date/time component from a native value or ISO text."""

    if isinstance(value, datetime):
        moment: object = value
    elif isinstance(value, date):
        moment = datetime(value.year, value.month, value.day)
    elif isinstance(value, str):
        text = value.strip()
        try:
            moment = datetime.fromisoformat(text)
        except ValueError:
            moment = text
    else:
        moment = value
    if isinstance(moment, datetime):
        return {
            "YEAR": moment.year,
            "MONTH": moment.month,
            "DAY": moment.day,
            "HOUR": moment.hour,
            "MINUTE": moment.minute,
            "SECOND": moment.second,
        }[name]
    text = str(moment).strip()
    if name == "YEAR" and len(text) >= 4 and text[:4].isdigit():
        return int(text[:4])
    if name == "MONTH" and len(text) >= 7 and text[5:7].isdigit():
        return int(text[5:7])
    if name == "DAY" and len(text) >= 10 and text[8:10].isdigit():
        return int(text[8:10])
    return None


@dataclass(frozen=True, slots=True)
class ColumnInfo:
    """Describe one result-set column."""

    name: str
    db_type: DbType = DbType.OBJECT
    size: int | None = None
    scale: int | None = None
    nullable: bool = True

    @property
    def type_code(self) -> type:
        """Return the DB-API type code for this column."""

        return python_type(self.db_type)


@dataclass
class ResultSet:
    """Hold the columns and rows produced by one statement."""

    columns: tuple[ColumnInfo, ...] = ()
    rows: list[tuple[object, ...]] = field(default_factory=list)
    rowcount: int = -1
    lastrowid: int | None = None
    procedure_parameters: tuple | None = None
    return_value: object = None
    has_result_set: bool = False


@dataclass(frozen=True, slots=True)
class RowSource:
    """Bind one table row to its alias inside a query scope."""

    table: TableMock
    alias: str
    row: tuple[object, ...] | None
    hidden_unqualified: bool = False


class Scope:
    """Resolve columns across the sources visible to one row."""

    def __init__(self, sources: Sequence[RowSource] = (), outer: object | None = None) -> None:
        self.sources = tuple(sources)
        self.outer = outer

    def matches(self, source: RowSource, qualifier: str | None) -> bool:
        """Return whether a source answers the supplied qualifier."""

        if qualifier is None:
            return not source.hidden_unqualified
        key = identifier_key(qualifier)
        return key == identifier_key(source.alias)

    def resolve_column(self, qualifier: str | None, name: str) -> tuple[object, ColumnDef]:
        """Resolve a column value and its metadata."""

        key = identifier_key(name)
        matches: list[tuple[RowSource, ColumnDef]] = []
        for source in self.sources:
            if not self.matches(source, qualifier):
                continue
            column = source.table.try_get_column(name)
            if column is not None and identifier_key(column.name) == key:
                matches.append((source, column))
        if not matches:
            if self.outer is not None:
                return self.outer.resolve_column(qualifier, name)  # type: ignore[union-attr]
            target = f"{qualifier}.{name}" if qualifier else name
            raise self._unknown_column(target)
        if len(matches) > 1:
            raise errors.ProgrammingError(f"A coluna '{name}' é ambígua")
        source, column = matches[0]
        if source.row is None:
            return None, column
        return source.row[column.ordinal], column

    def resolve(self, qualifier: str | None, name: str) -> object:
        """Resolve only the value of a column."""

        return self.resolve_column(qualifier, name)[0]

    def visible_columns(self, qualifier: str | None = None) -> list[tuple[RowSource, ColumnDef]]:
        """Return every column visible for ``*`` expansion."""

        result: list[tuple[RowSource, ColumnDef]] = []
        for source in self.sources:
            if not self.matches(source, qualifier):
                continue
            for column in source.table.columns:
                result.append((source, column))
        return result

    def _unknown_column(self, name: str) -> errors.SqlMockError:
        column = self.sources[0].table if self.sources else None
        provider = column.database.provider if column is not None else "generic"
        return errors.UnknownColumnError(
            errors.unknown_column(name),
            provider=provider,
            code=errors.CODE_UNKNOWN_COLUMN,
        )


class GroupScope:
    """Resolve grouped rows and aggregate functions."""

    def __init__(
        self,
        executor: "Executor",
        rows: Sequence[Scope],
        grouping_missing: frozenset[str] = frozenset(),
    ) -> None:
        self.executor = executor
        self.rows = tuple(rows)
        self.first = self.rows[0] if self.rows else None
        self.grouping_missing = grouping_missing

    def resolve_column(self, qualifier: str | None, name: str) -> tuple[object, ColumnDef]:
        if self.first is None:
            raise errors.ProgrammingError(f"A coluna '{name}' não existe em um grupo vazio")
        if qualifier is None and identifier_key(name) in self.grouping_missing:
            _, column = self.first.resolve_column(qualifier, name)
            return None, column
        return self.first.resolve_column(qualifier, name)

    def resolve(self, qualifier: str | None, name: str) -> object:
        return self.resolve_column(qualifier, name)[0]

    def visible_columns(self, qualifier: str | None = None) -> list[tuple[RowSource, ColumnDef]]:
        return self.first.visible_columns(qualifier) if self.first is not None else []

    def aggregate(self, name: str, args: Sequence[ast.Expr], distinct: bool) -> object:
        """Evaluate an aggregate function over the group rows."""

        upper = name.upper()
        if upper == "GROUPING":
            if args and isinstance(args[0], ast.ColumnRef):
                return (
                    1
                    if identifier_key(args[0].name) in self.grouping_missing
                    else 0
                )
            return 0
        if upper == "GROUPING_ID":
            value = 0
            for argument in args:
                value <<= 1
                if (
                    isinstance(argument, ast.ColumnRef)
                    and identifier_key(argument.name) in self.grouping_missing
                ):
                    value |= 1
            return value
        if upper == "GROUP_ID":
            return 0
        if upper in {"COUNT", "COUNT_BIG"} and len(args) == 1 and isinstance(args[0], ast.Star):
            return len(self.rows)

        correlation_names = {
            "CORR",
            "CORRELATION",
            "COVAR_POP",
            "COVAR_SAMP",
            "COVARIANCE",
            "COVARIANCE_SAMP",
        }
        if upper in correlation_names and len(args) >= 2:
            pairs = []
            for row in self.rows:
                left = self.executor.evaluate(args[0], row)
                right = self.executor.evaluate(args[1], row)
                if left is not None and right is not None:
                    pairs.append((float(left), float(right)))
            if not pairs:
                return None
            mean_x = sum(left for left, _ in pairs) / len(pairs)
            mean_y = sum(right for _, right in pairs) / len(pairs)
            covariance = sum(
                (left - mean_x) * (right - mean_y) for left, right in pairs
            ) / (len(pairs) - 1 if upper in {"COVAR_SAMP", "COVARIANCE_SAMP"} else len(pairs))
            if upper in {"COVAR_POP", "COVAR_SAMP", "COVARIANCE", "COVARIANCE_SAMP"}:
                return covariance
            variance_x = sum((left - mean_x) ** 2 for left, _ in pairs) / len(pairs)
            variance_y = sum((right - mean_y) ** 2 for _, right in pairs) / len(pairs)
            if variance_x == 0 or variance_y == 0:
                return None
            return covariance / math.sqrt(variance_x * variance_y)

        if upper.startswith("STATS_") or upper == "XMLAGG":
            return None
        if upper.startswith("REGR_"):
            if len(args) < 2:
                return None
            pairs = []
            for row in self.rows:
                left = self.executor.evaluate(args[0], row)
                right = self.executor.evaluate(args[1], row)
                if left is not None and right is not None:
                    pairs.append((float(left), float(right)))
            if not pairs:
                return None
            count = len(pairs)
            mean_x = sum(left for left, _ in pairs) / count
            mean_y = sum(right for _, right in pairs) / count
            sxx = sum((left - mean_x) ** 2 for left, _ in pairs)
            syy = sum((right - mean_y) ** 2 for _, right in pairs)
            sxy = sum((left - mean_x) * (right - mean_y) for left, right in pairs)
            if upper == "REGR_COUNT":
                return count
            if upper == "REGR_AVGX":
                return mean_x
            if upper == "REGR_AVGY":
                return mean_y
            if upper == "REGR_SXX":
                return sxx
            if upper == "REGR_SYY":
                return syy
            if upper == "REGR_SXY":
                return sxy
            if sxx == 0:
                return None
            slope = sxy / sxx
            if upper == "REGR_SLOPE":
                return slope
            if upper == "REGR_INTERCEPT":
                return mean_y - slope * mean_x
            if upper == "REGR_R2":
                return None if syy == 0 else (sxy * sxy) / (sxx * syy)
            return None
        if upper.startswith("APPROX_"):
            if not args:
                return None
            values = [
                value
                for row in self.rows
                if (value := self.executor.evaluate(args[0], row)) is not None
            ]
            if upper in {
                "APPROX_COUNT_DISTINCT",
                "APPROX_COUNT_DISTINCT_AGG",
                "APPROX_COUNT_DISTINCT_DETAIL",
            }:
                return len({str(value) for value in values})
            if upper in {
                "APPROX_MEDIAN",
                "APPROX_PERCENTILE",
                "APPROX_PERCENTILE_AGG",
                "APPROX_PERCENTILE_DETAIL",
            }:
                numbers = sorted(float(value) for value in values)
                if not numbers:
                    return None
                percentile = 0.5
                if upper.startswith("APPROX_PERCENTILE") and len(args) > 1:
                    base_row = self.rows[0] if self.rows else None
                    value = (
                        self.executor.evaluate(args[1], base_row)
                        if base_row is not None
                        else getattr(args[1], "value", None)
                    )
                    if value is None:
                        return None
                    percentile = min(1.0, max(0.0, float(value)))
                rank = percentile * (len(numbers) - 1)
                lower = math.floor(rank)
                upper_index = math.ceil(rank)
                if lower == upper_index:
                    return numbers[lower]
                return numbers[lower] + (numbers[upper_index] - numbers[lower]) * (
                    rank - lower
                )
            return None

        string_aggregates = {"STRING_AGG", "LISTAGG", "LIST", "GROUP_CONCAT"}
        if upper in string_aggregates:
            if not args:
                return None
            default_separator = "" if upper == "LISTAGG" else ","
            separator = default_separator
            if len(args) > 1:
                if isinstance(args[1], ast.Literal):
                    separator = "" if args[1].value is None else str(args[1].value)
                elif self.rows:
                    value = self.executor.evaluate(args[1], self.rows[0])
                    separator = "" if value is None else str(value)
            values = [
                value
                for row in self.rows
                if (value := self.executor.evaluate(args[0], row)) is not None
            ]
            if distinct:
                values = _distinct_values(
                    values, self.executor.dialect.text_case_insensitive
                )
            if not values:
                return None
            return separator.join(self.executor._text(value) for value in values)
        if upper in {
            "JSON_ARRAYAGG",
            "JSON_AGG",
            "JSONB_AGG",
            "ARRAY_AGG",
            "COLLECT",
        }:
            if not args:
                return None
            collected = [
                value
                for row in self.rows
                if (value := self.executor.evaluate(args[0], row)) is not None
            ]
            if distinct:
                collected = _distinct_values(
                    collected, self.executor.dialect.text_case_insensitive
                )
            if not collected:
                return None
            if upper in {"ARRAY_AGG", "COLLECT"}:
                return collected
            return json.dumps(
                collected, ensure_ascii=False, separators=(",", ":")
            )
        if upper in {
            "JSON_OBJECTAGG",
            "JSON_GROUP_OBJECT",
            "JSON_OBJECT_AGG",
            "JSONB_OBJECT_AGG",
        }:
            if len(args) < 2:
                return None
            obj: dict[str, object] = {}
            for row in self.rows:
                key = self.executor.evaluate(args[0], row)
                if key is None:
                    continue
                value = self.executor.evaluate(args[1], row)
                obj[str(key)] = value
            return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))

        if upper in {"PERCENTILE", "PERCENTILE_CONT", "PERCENTILE_DISC"}:
            if not args:
                return None
            numbers = sorted(
                float(value)
                for row in self.rows
                if (value := self.executor.evaluate(args[0], row)) is not None
            )
            if not numbers:
                return None
            percentile = 0.5
            if len(args) > 1:
                base_row = self.rows[0] if self.rows else None
                value = (
                    self.executor.evaluate(args[1], base_row)
                    if base_row is not None
                    else getattr(args[1], "value", None)
                )
                if value is None:
                    return None
                percentile = float(value)
            percentile = min(1.0, max(0.0, percentile))
            if upper == "PERCENTILE_DISC":
                index = max(0, math.ceil(percentile * len(numbers)) - 1)
                return numbers[min(index, len(numbers) - 1)]
            rank = percentile * (len(numbers) - 1)
            lower = math.floor(rank)
            upper_index = math.ceil(rank)
            if lower == upper_index:
                return numbers[lower]
            return numbers[lower] + (numbers[upper_index] - numbers[lower]) * (
                rank - lower
            )
        if upper == "CHECKSUM_AGG":
            if not args:
                return None
            collected = [
                value
                for row in self.rows
                if (value := self.executor.evaluate(args[0], row)) is not None
            ]
            if not collected:
                return None
            total = 0
            for value in collected:
                component = provider_functions._checksum_component(value, False)
                total = (total + component) & 0xFFFFFFFF
            return total - 0x100000000 if total >= 0x80000000 else total

        values: list[object] = []
        for row in self.rows:
            if not args:
                continue
            value = self.executor.evaluate(args[0], row)
            if value is not None:
                values.append(value)

        if distinct:
            values = _distinct_values(values, self.executor.dialect.text_case_insensitive)

        if upper in {"COUNT", "COUNT_BIG"}:
            return len(values)
        if upper in {"SUM", "TOTAL"}:
            if not values:
                return 0 if upper == "TOTAL" else None
            total = self.executor._number(values[0])
            for value in values[1:]:
                total = self.executor.add_numbers(total, value)
            if upper == "TOTAL":
                return float(total) if not isinstance(total, Decimal) else total
            return total
        if upper == "AVG":
            if not values:
                return None
            total = self.executor._number(values[0])
            for value in values[1:]:
                total = self.executor.add_numbers(total, value)
            if isinstance(total, int):
                return Decimal(total) / Decimal(len(values))
            return total / Decimal(len(values)) if isinstance(total, Decimal) else total / len(values)
        if upper in {
            "STD",
            "STDEV",
            "STDEVP",
            "STDDEV",
            "STDDEV_POP",
            "STDDEV_SAMP",
            "VAR",
            "VARP",
            "VAR_POP",
            "VAR_SAMP",
            "VARIANCE",
            "VARIANCE_SAMP",
        }:
            numbers = [float(value) for value in values]
            if not numbers:
                return None
            sample = upper in {
                "STDEV",
                "STDDEV_SAMP",
                "VAR",
                "VAR_SAMP",
                "VARIANCE_SAMP",
            }
            if sample and len(numbers) < 2:
                return None
            mean = sum(numbers) / len(numbers)
            denominator = len(numbers) - 1 if sample else len(numbers)
            variance = sum((value - mean) ** 2 for value in numbers) / denominator
            if upper in {"STD", "STDEV", "STDEVP", "STDDEV", "STDDEV_POP", "STDDEV_SAMP"}:
                return math.sqrt(variance)
            return variance
        if upper in {"BIT_AND", "BIT_OR", "BIT_XOR"}:
            if not values:
                return None
            result = int(values[0])
            for value in values[1:]:
                if upper == "BIT_AND":
                    result &= int(value)
                elif upper == "BIT_OR":
                    result |= int(value)
                else:
                    result ^= int(value)
            return result
        if upper in {"BOOL_AND", "BOOL_OR", "EVERY"}:
            if not values:
                return None
            return all(truthy(value) for value in values) if upper in {"BOOL_AND", "EVERY"} else any(
                truthy(value) for value in values
            )
        if upper == "CV":
            numbers = [float(value) for value in values]
            if not numbers:
                return None
            mean = sum(numbers) / len(numbers)
            if abs(mean) <= 1e-12 * max(1.0, abs(mean)):
                return None
            variance = sum((value - mean) ** 2 for value in numbers) / len(numbers)
            return math.sqrt(variance) / mean
        if upper == "ANY_VALUE":
            return values[0] if values else None
        if upper == "MEDIAN":
            numbers = sorted(float(value) for value in values)
            if not numbers:
                return None
            middle = len(numbers) // 2
            if len(numbers) % 2:
                return numbers[middle]
            return (numbers[middle - 1] + numbers[middle]) / 2
        if upper in {"MIN", "MAX"}:
            if not values:
                return None
            selected = values[0]
            for value in values[1:]:
                comparison = compare_values(
                    value,
                    selected,
                    case_insensitive=self.executor.dialect.text_case_insensitive,
                )
                if comparison is not None and (
                    (upper == "MIN" and comparison < 0) or (upper == "MAX" and comparison > 0)
                ):
                    selected = value
            return selected
        raise errors.ProgrammingError(f"Função agregada não suportada: {name}")


class ParameterScope:
    """Resolve stored function parameters as if they were columns."""

    def __init__(self, values: Mapping[str, object]) -> None:
        self.values = values

    def resolve_column(self, qualifier: str | None, name: str) -> tuple[object, ColumnInfo]:
        if qualifier is None:
            key = identifier_key(name)
            if key in self.values:
                return self.values[key], ColumnInfo(name)
            for candidate, value in self.values.items():
                if identifier_key(candidate) == key:
                    return value, ColumnInfo(name)
        raise errors.UnknownColumnError(
            errors.unknown_column(name),
            provider="generic",
            code=errors.CODE_UNKNOWN_COLUMN,
        )

    def resolve(self, qualifier: str | None, name: str) -> object:
        return self.resolve_column(qualifier, name)[0]

    def visible_columns(self, qualifier: str | None = None) -> list[tuple[RowSource, ColumnDef]]:
        return []


class Executor:
    """Execute parsed statements against one database."""

    def __init__(self, database: DatabaseMock, dialect: Dialect) -> None:
        self.database = database
        self.session: object | None = None
        self.dialect = dialect
        self.last_rowcount = 0
        self.last_found_rows = 0
        self.current_query_text: str | None = None
        self.last_sequence_value: int | None = None
        self.last_insert_id: int | None = None
        self.temp_schema: SchemaMock | None = None
        self.python_functions: dict[str, tuple[int, object]] = {}
        self.procedure_scope: object | None = None
        self.procedure_error_message: str | None = None
        self._cte_scope: dict[str, TableMock] = {}
        self._outer_scope: object | None = None
        self._window_scopes: list[Scope] | None = None
        self._window_cache: dict[tuple[int, int], object] = {}
        self._current_row_index = 0
        self._trigger_table: TableMock | None = None
        self._trigger_old: tuple[object, ...] | None = None
        self._trigger_new: tuple[object, ...] | None = None
        self._trigger_old_table: TableMock | None = None
        self._trigger_new_table: TableMock | None = None
        self._trigger_depth = 0

    # --- entry point -----------------------------------------------------

    def execute(self, statement: ast.Statement, parameters: object = None) -> ResultSet:
        """Execute one statement and return its result."""

        self.parameters = () if parameters is None else parameters
        if (
            isinstance(
                statement,
                (ast.InsertStatement, ast.UpdateStatement, ast.DeleteStatement),
            )
            and statement.ctes
        ):
            previous = self._cte_scope
            merged = dict(previous)
            merged.update(self._build_ctes(statement.ctes))
            self._cte_scope = merged
            try:
                return self.execute(replace(statement, ctes=()), parameters)
            finally:
                self._cte_scope = previous
        if isinstance(statement, ast.SelectStatement):
            return self.execute_select(statement)
        if isinstance(statement, ast.UnionStatement):
            return self.execute_union(statement)
        if isinstance(statement, ast.InsertStatement):
            return self.execute_insert(statement)
        if isinstance(statement, ast.UpdateStatement):
            return self.execute_update(statement)
        if isinstance(statement, ast.DeleteStatement):
            return self.execute_delete(statement)
        if isinstance(statement, ast.MergeStatement):
            return self.execute_merge(statement)
        if isinstance(statement, ast.CallStatement):
            return self.execute_call(statement)
        if isinstance(statement, ast.ExecuteBlockStatement):
            return self.execute_block(statement)
        if isinstance(statement, ast.ExecuteStatement):
            sql = self._text(self.evaluate(statement.sql, Scope(())))
            return self.execute(parse(sql, self.dialect))
        if isinstance(statement, ast.PragmaStatement):
            name = statement.name.casefold()
            if name == "index_list" and statement.argument:
                try:
                    table = self.database.get_table(
                        statement.argument, schema=statement.schema
                    )
                except errors.TableNotFoundError:
                    return ResultSet(rowcount=0)
                rows = [
                    (
                        index,
                        item.name,
                        1 if item.unique else 0,
                        "c",
                        0,
                    )
                    for index, item in enumerate(table.indexes)
                ]
                return ResultSet(
                    columns=(
                        ColumnInfo("seq", DbType.INT32),
                        ColumnInfo("name", DbType.STRING, 255),
                        ColumnInfo("unique", DbType.INT32),
                        ColumnInfo("origin", DbType.STRING, 10),
                        ColumnInfo("partial", DbType.INT32),
                    ),
                    rows=rows,
                    rowcount=len(rows),
                )
            if name == "index_info" and statement.argument:
                for schema in self.database.schemas:
                    for table in schema.tables:
                        for item in table.indexes:
                            if identifier_key(item.name) != identifier_key(
                                statement.argument
                            ):
                                continue
                            rows = [
                                (seq, ordinal, column_name)
                                for seq, (ordinal, column_name) in enumerate(
                                    zip(item.columns, item.column_names)
                                )
                            ]
                            return ResultSet(
                                columns=(
                                    ColumnInfo("seqno", DbType.INT32),
                                    ColumnInfo("cid", DbType.INT32),
                                    ColumnInfo("name", DbType.STRING, 255),
                                ),
                                rows=rows,
                                rowcount=len(rows),
                            )
                return ResultSet(rowcount=0)
            if name == "foreign_key_list" and statement.argument:
                try:
                    table = self.database.get_table(
                        statement.argument, schema=statement.schema
                    )
                except errors.TableNotFoundError:
                    return ResultSet(rowcount=0)
                rows = []
                for key_index, key in enumerate(table.foreign_keys):
                    for seq, column_name in enumerate(key.column_names):
                        target = (
                            key.referenced_columns[seq]
                            if seq < len(key.referenced_columns)
                            else None
                        )
                        rows.append(
                            (
                                key_index,
                                seq,
                                key.referenced_table,
                                column_name,
                                target,
                                key.on_update,
                                key.on_delete,
                                "NONE",
                            )
                        )
                return ResultSet(
                    columns=(
                        ColumnInfo("id", DbType.INT32),
                        ColumnInfo("seq", DbType.INT32),
                        ColumnInfo("table", DbType.STRING, 255),
                        ColumnInfo("from", DbType.STRING, 255),
                        ColumnInfo("to", DbType.STRING, 255),
                        ColumnInfo("on_update", DbType.STRING, 30),
                        ColumnInfo("on_delete", DbType.STRING, 30),
                        ColumnInfo("match", DbType.STRING, 10),
                    ),
                    rows=rows,
                    rowcount=len(rows),
                )
            if name == "database_list":
                return ResultSet(
                    columns=(
                        ColumnInfo("seq", DbType.INT32),
                        ColumnInfo("name", DbType.STRING, 255),
                        ColumnInfo("file", DbType.STRING, 255),
                    ),
                    rows=[(0, "main", "")],
                    rowcount=1,
                )
            if name in {"table_info", "table_xinfo"} and statement.argument:
                try:
                    table = self.database.get_table(
                        statement.argument, schema=statement.schema
                    )
                except errors.TableNotFoundError:
                    return ResultSet(rowcount=0)
                primary_keys = {column.ordinal for column in table.primary_key}
                rows = [
                    (
                        column.ordinal,
                        column.name,
                        _pragma_type_name(column),
                        0 if column.nullable else 1,
                        None,
                        1 if column.ordinal in primary_keys else 0,
                    )
                    for column in table.columns
                ]
                columns = (
                    ColumnInfo("cid", DbType.INT32),
                    ColumnInfo("name", DbType.STRING, 255),
                    ColumnInfo("type", DbType.STRING, 255),
                    ColumnInfo("notnull", DbType.INT32),
                    ColumnInfo("dflt_value", DbType.STRING, 255),
                    ColumnInfo("pk", DbType.INT32),
                )
                if name == "table_xinfo":
                    rows = [(*row, 0) for row in rows]
                    columns = columns + (ColumnInfo("hidden", DbType.INT32),)
                return ResultSet(
                    columns=columns,
                    rows=rows,
                    rowcount=len(rows),
                )
            if statement.value is None and name in {"foreign_keys", "recursive_triggers"}:
                return ResultSet(
                    columns=(ColumnInfo(statement.name, DbType.INT32),),
                    rows=[(1,)],
                    rowcount=1,
                )
            if statement.value is None and name == "journal_mode":
                return ResultSet(
                    columns=(ColumnInfo(statement.name, DbType.STRING, 20),),
                    rows=[("memory",)],
                    rowcount=1,
                )
            return ResultSet(rowcount=0)
        if isinstance(statement, ast.CreateTableStatement):
            return self.execute_create_table(statement)
        if isinstance(statement, ast.DropTableStatement):
            return self.execute_drop_table(statement)
        if isinstance(statement, ast.TruncateTableStatement):
            return self.execute_truncate(statement)
        if isinstance(statement, ast.CreateSchemaStatement):
            return self.execute_create_schema(statement)
        if isinstance(statement, ast.CreateSequenceStatement):
            return self.execute_create_sequence(statement)
        if isinstance(statement, ast.CreateViewStatement):
            return self.execute_create_view(statement)
        if isinstance(statement, ast.DropViewStatement):
            return self.execute_drop_view(statement)
        if isinstance(statement, ast.CreateIndexStatement):
            return self.execute_create_index(statement)
        if isinstance(statement, ast.CreateProcedureStatement):
            return self.execute_create_procedure(statement)
        if isinstance(statement, ast.CreateFunctionStatement):
            return self.execute_create_function(statement)
        if isinstance(statement, ast.CreateTriggerStatement):
            return self.execute_create_trigger(statement)
        if isinstance(statement, ast.DropFunctionStatement):
            return self.execute_drop_function(statement)
        if isinstance(statement, ast.DropProcedureStatement):
            return self.execute_drop_procedure(statement)
        if isinstance(statement, ast.DropTriggerStatement):
            return self.execute_drop_trigger(statement)
        if isinstance(statement, ast.DropIndexStatement):
            return self.execute_drop_index(statement)
        if isinstance(statement, ast.DropSequenceStatement):
            return self.execute_drop_sequence(statement)
        if isinstance(statement, ast.AlterSequenceStatement):
            return self.execute_alter_sequence(statement)
        if isinstance(statement, ast.AlterFunctionStatement):
            return self.execute_alter_function(statement)
        if isinstance(statement, ast.AlterTableAddColumnStatement):
            return self.execute_alter_table_add_column(statement)
        if isinstance(statement, ast.AlterTableAddConstraintStatement):
            return self.execute_alter_table_add_constraint(statement)
        if isinstance(statement, ast.AlterTableDropColumnStatement):
            return self.execute_alter_table_drop_column(statement)
        if isinstance(statement, ast.AlterTableRenameColumnStatement):
            return self.execute_alter_table_rename_column(statement)
        if isinstance(statement, ast.AlterTableRenameStatement):
            return self.execute_alter_table_rename(statement)
        if isinstance(statement, ast.TransactionStatement):
            raise errors.ProgrammingError("Transaction commands are handled by the connection")
        raise errors.UnsupportedFeatureError(
            f"Statement {type(statement).__name__} is not supported by the native engine",
            provider=self.dialect.name,
            code=None,
        )

    # --- SELECT ----------------------------------------------------------

    def execute_select(self, statement: ast.SelectStatement) -> ResultSet:
        """Execute a SELECT statement with its optional CTE scope."""

        previous = self._cte_scope
        if statement.ctes:
            merged = dict(previous)
            merged.update(self._build_ctes(statement.ctes))
            self._cte_scope = merged
        try:
            return self._execute_select_body(statement)
        finally:
            self._cte_scope = previous

    def _execute_select_body(self, statement: ast.SelectStatement) -> ResultSet:
        """Execute a SELECT statement."""

        scopes = self._source_scopes(statement)
        if statement.where is not None:
            scopes = [scope for scope in scopes if truthy(self.evaluate(statement.where, scope))]

        aggregate = bool(statement.group_by or statement.grouping_sets) or any(
            _contains_aggregate(item.expr) for item in statement.items
        ) or (statement.having is not None and _contains_aggregate(statement.having)) or any(
            _contains_aggregate(item.expr) for item in statement.order_by
        )

        projected: list[tuple[tuple[object, ...], object, dict[str, object]]] = []
        columns: tuple[ColumnInfo, ...] | None = None

        has_window = any(_contains_window(item.expr) for item in statement.items) or any(
            _contains_window(item.expr) for item in statement.order_by
        )
        if aggregate and has_window:
            raise errors.UnsupportedFeatureError(
                "Window functions combined with GROUP BY are not supported by the native engine yet",
                provider=self.dialect.name,
                code=None,
            )
        if aggregate:
            groups: list[GroupScope] = []
            if statement.grouping_sets:
                all_keys = {
                    identifier_key(expr.name)
                    if isinstance(expr, ast.ColumnRef)
                    else repr(expr)
                    for expr in statement.group_by
                }
                for grouping_set in statement.grouping_sets:
                    buckets: dict[tuple[object, ...], list[Scope]] = {}
                    for scope in scopes:
                        key = tuple(
                            self.evaluate(expr, scope) if expr in grouping_set else None
                            for expr in statement.group_by
                        )
                        buckets.setdefault(
                            _group_key(key, self.dialect.text_case_insensitive), []
                        ).append(scope)
                    set_keys = {
                        identifier_key(expr.name)
                        if isinstance(expr, ast.ColumnRef)
                        else repr(expr)
                        for expr in grouping_set
                    }
                    missing = frozenset(all_keys - set_keys)
                    groups.extend(
                        GroupScope(self, rows, missing)
                        for rows in buckets.values()
                    )
            elif statement.group_by:
                buckets: dict[tuple[object, ...], list[Scope]] = {}
                for scope in scopes:
                    key = tuple(self.evaluate(expr, scope) for expr in statement.group_by)
                    buckets.setdefault(
                        _group_key(key, self.dialect.text_case_insensitive), []
                    ).append(scope)
                groups = [GroupScope(self, rows) for rows in buckets.values()]
            else:
                groups = [GroupScope(self, scopes)]

            for group in groups:
                row, alias_values, infos = self._project(statement.items, group)
                if statement.having is not None and not truthy(
                    self.evaluate(statement.having, group, aliases=alias_values)
                ):
                    continue
                if columns is None:
                    columns = infos
                projected.append((row, group, alias_values))
        else:
            previous_window = self._window_scopes
            if has_window:
                self._window_scopes = scopes
                self._window_cache = {}
            try:
                for index, scope in enumerate(scopes):
                    self._current_row_index = index
                    row, aliases, infos = self._project(statement.items, scope)
                    if columns is None:
                        columns = infos
                    projected.append((row, scope, aliases))
            finally:
                self._window_scopes = previous_window
                self._current_row_index = 0

        if columns is None:
            shape_sources: list[RowSource] = []
            if statement.source is not None:
                source_table = self._resolve_source(statement.source)
                shape_sources.append(
                    RowSource(
                        source_table,
                        statement.source.effective_name,
                        None,
                    )
                )
                for join in statement.joins:
                    join_table = self._resolve_source(join.source)
                    shape_sources.append(
                        RowSource(
                            join_table,
                            join.source.effective_name,
                            None,
                        )
                    )
            try:
                _, _, shape_infos = self._project(
                    statement.items,
                    Scope(tuple(shape_sources), outer=self._outer_scope),
                )
                columns = shape_infos
            except Exception:
                columns = None

        if statement.distinct:
            seen: set[object] = set()
            unique: list[tuple[tuple[object, ...], object, dict[str, object]]] = []
            for item in projected:
                key = _row_key(item[0], self.dialect.text_case_insensitive)
                if key in seen:
                    continue
                seen.add(key)
                unique.append(item)
            projected = unique

        if statement.order_by:
            projected = self._order(projected, statement.order_by)

        if statement.distinct_on:
            seen_on: set[object] = set()
            unique_on: list[tuple[tuple[object, ...], object, dict[str, object]]] = []
            for item in projected:
                key = _group_key(
                    tuple(
                        self.evaluate(expression, item[1])
                        for expression in statement.distinct_on
                    ),
                    self.dialect.text_case_insensitive,
                )
                if key in seen_on:
                    continue
                seen_on.add(key)
                unique_on.append(item)
            projected = unique_on

        offset = self._constant_int(statement.offset, "OFFSET") if statement.offset is not None else 0
        limit = self._constant_int(statement.limit, "LIMIT") if statement.limit is not None else None
        found_rows = len(projected)
        if offset:
            projected = projected[offset:]
        if limit is not None:
            projected = projected[: max(0, limit)]
        self.last_found_rows = (
            found_rows if statement.calc_found_rows else len(projected)
        )

        if statement.into is not None:
            result = ResultSet(
                columns=columns or (),
                rows=[item[0] for item in projected],
                rowcount=len(projected),
            )
            schema = self.database.get_schema(statement.into.schema)
            if schema.try_get_table(statement.into.name) is not None:
                raise errors.ProgrammingError(
                    errors.table_already_exists(statement.into.name),
                    provider=self.dialect.name,
                    code=None,
                )
            table = schema.add_table(statement.into.name)
            self._populate_table_from_result(table, result)
            return ResultSet(rowcount=len(result.rows))

        if statement.for_json:
            names = [column.name for column in columns or ()]
            documents = [
                {name: row[index] for index, name in enumerate(names)}
                for row in (item[0] for item in projected)
            ]
            payload: object = documents
            if statement.for_json.endswith(":RAW") and len(documents) == 1:
                payload = documents[0]
            return ResultSet(
                columns=(ColumnInfo("JSON", DbType.STRING, 4000),),
                rows=[(json.dumps(payload, default=self._json_default),)],
                rowcount=1,
            )

        return ResultSet(
            columns=columns or (),
            rows=[item[0] for item in projected],
            rowcount=len(projected),
        )

    def partition_candidates(self, expr: ast.Expr | None, table: TableMock) -> set[str] | None:
        """Return partitions that can satisfy a predicate, or ``None`` when unknown."""

        if expr is None or table.partition_kind is None or table.partition_column is None:
            return None
        return self._partition_expr(expr, table)

    @staticmethod
    def _all_partitions(table: TableMock) -> set[str]:
        return {partition.name for partition in table.partitions}

    def _complement_partitions(self, table: TableMock, candidates: set[str] | None) -> set[str] | None:
        if candidates is None:
            return None
        return self._all_partitions(table) - candidates

    def _partition_value(self, expr: ast.Expr) -> object:
        if isinstance(expr, ast.Literal):
            return expr.value
        if isinstance(expr, ast.ParameterRef):
            try:
                return self._bind_parameter(expr)
            except errors.SqlMockError:
                return _UNKNOWN
        try:
            return self.evaluate(expr, Scope(()))
        except Exception:
            return _UNKNOWN

    def _partition_expr(self, expr: ast.Expr, table: TableMock) -> set[str] | None:
        if isinstance(expr, ast.Cast):
            return self._partition_expr(expr.operand, table)
        if isinstance(expr, ast.UnaryOp) and expr.op == "NOT":
            return self._complement_partitions(
                table, self._partition_expr(expr.operand, table)
            )
        if isinstance(expr, ast.IsNull):
            if not self._is_partition_column(expr.operand, table):
                return None
            return self._all_partitions(table) if expr.negated else set()
        if isinstance(expr, ast.BinaryOp) and expr.op in {"REGEXP", "RLIKE"}:
            if table.partition_kind != "LIST" or not self._is_partition_column(expr.left, table):
                return None
            pattern = self._partition_value(expr.right)
            if pattern is _UNKNOWN:
                return None
            try:
                matcher = re.compile(str(pattern))
            except re.error:
                return None
            result: set[str] = set()
            for partition in table.partitions:
                if any(matcher.search(str(candidate)) for candidate in partition.values):
                    result.add(partition.name)
            return result
        if isinstance(expr, ast.BinaryOp):
            if expr.op == "AND":
                left = self._partition_expr(expr.left, table)
                right = self._partition_expr(expr.right, table)
                if left is None:
                    return right
                if right is None:
                    return left
                return left & right
            if expr.op == "OR":
                left = self._partition_expr(expr.left, table)
                right = self._partition_expr(expr.right, table)
                if left is None or right is None:
                    return None
                return left | right
            pair = self._partition_comparison(expr, table)
            if pair is not None:
                return pair
        if isinstance(expr, ast.InList):
            if not self._is_partition_column(expr.operand, table):
                return None
            result: set[str] = set()
            for item in expr.items:
                value = self._partition_value(item)
                if value is _UNKNOWN:
                    return None
                partition = self._partition_for_value(table, value)
                if partition is not None:
                    result.add(partition)
            return self._complement_partitions(table, result) if expr.negated else result
        if isinstance(expr, ast.Between):
            if not self._is_partition_column(expr.operand, table):
                return None
            low = self._partition_value(expr.low)
            high = self._partition_value(expr.high)
            if low is _UNKNOWN or high is _UNKNOWN:
                return None
            result = self._range_between(table, low, high)
            return self._complement_partitions(table, result) if expr.negated else result
        if isinstance(expr, ast.Like):
            if table.partition_kind != "LIST" or not self._is_partition_column(expr.operand, table):
                return None
            pattern = self._partition_value(expr.pattern)
            if pattern is _UNKNOWN:
                return None
            from .db_types import like as like_match

            result: set[str] = set()
            for partition in table.partitions:
                if any(like_match(candidate, pattern, case_insensitive=self.dialect.like_case_insensitive) for candidate in partition.values):
                    result.add(partition.name)
            return self._complement_partitions(table, result) if expr.negated else result
        return None

    def _partition_comparison(self, expr: ast.BinaryOp, table: TableMock) -> set[str] | None:
        op = expr.op
        left, right = expr.left, expr.right
        left_key = self._partition_key(left, table)
        right_key = self._partition_key(right, table)
        transform = None
        if left_key is not None:
            value = self._partition_value(right)
            transform = left_key
        elif right_key is not None:
            value = self._partition_value(left)
            transform = right_key
            op = {"<": ">", "<=": ">=", ">": "<", ">=": "<="}.get(op, op)
        else:
            return None
        if value is _UNKNOWN:
            return None
        if transform and table.partition_kind != "LIST":
            return None
        value = table.partition_value(value)
        if op == "=":
            partition = self._partition_for_value(table, value, transform)
            return {partition} if partition is not None else set()
        if op in {"<>", "!="}:
            partition = self._partition_for_value(table, value, transform)
            return self._all_partitions(table) - ({partition} if partition is not None else set())
        if op == "IN":
            partition = self._partition_for_value(table, value, transform)
            return {partition} if partition is not None else set()
        if table.partition_kind != "RANGE":
            return None
        partitions = table.partitions
        previous: object | None = None
        result: set[str] = set()
        for partition in partitions:
            low = previous
            high = partition.bound
            if op == "<":
                match = low is None or self._compare(low, value) < 0
            elif op == "<=":
                match = low is None or self._compare(low, value) <= 0
            elif op == ">":
                match = high is None or self._compare(high, value) > 0
            elif op == ">=":
                match = high is None or self._compare(high, value) > 0
            else:
                return None
            if match:
                result.add(partition.name)
            previous = high
        return result

    def _range_between(self, table: TableMock, low_value: object, high_value: object) -> set[str]:
        low_value = table.partition_value(low_value)
        high_value = table.partition_value(high_value)
        previous: object | None = None
        result: set[str] = set()
        for partition in table.partitions:
            low = previous
            high = partition.bound
            if (low is None or self._compare(high_value, low) > 0) and (
                high is None or self._compare(low_value, high) < 0
            ):
                result.add(partition.name)
            previous = high
        return result

    @staticmethod
    def _is_partition_column(expr: ast.Expr, table: TableMock) -> bool:
        if (
            isinstance(expr, ast.FunctionCall)
            and table.partition_function is not None
            and len(expr.args) == 1
            and expr.name.upper() == table.partition_function
        ):
            expr = expr.args[0]
        return (
            isinstance(expr, ast.ColumnRef)
            and (
                expr.qualifier is None
                or identifier_key(expr.qualifier) == identifier_key(table.name)
            )
            and table.partition_column is not None
            and identifier_key(expr.name) == identifier_key(table.partition_column.name)
        )

    def _partition_key(self, expr: ast.Expr, table: TableMock) -> str | None:
        if self._is_partition_column(expr, table):
            return ""
        if isinstance(expr, ast.Cast):
            return self._partition_key(expr.operand, table)
        if isinstance(expr, ast.FunctionCall) and len(expr.args) == 1:
            name = expr.name.upper()
            if name in {"LOWER", "LCASE", "UPPER", "UCASE", "TRIM", "BTRIM"} and self._is_partition_column(expr.args[0], table):
                return name
        return None

    def _partition_for_value(
        self,
        table: TableMock,
        value: object,
        transform: str | None = None,
    ) -> str | None:
        value = table.partition_value(value)
        if table.partition_kind == "LIST":
            for partition in table.partitions:
                for candidate in partition.values:
                    transformed = candidate
                    if transform in {"LOWER", "LCASE"}:
                        transformed = str(candidate).lower()
                    elif transform in {"UPPER", "UCASE"}:
                        transformed = str(candidate).upper()
                    elif transform in {"TRIM", "BTRIM"}:
                        transformed = str(candidate).strip()
                    if self.values_equal(value, transformed):
                        return partition.name
            return None
        if table.partition_kind == "HASH":
            count = max(1, table.partition_count or len(table.partitions))
            index = crc32(str(value).encode("utf-8")) % count
            return table.partitions[index].name
        if table.partition_kind == "RANGE":
            row = [None] * len(table.columns)
            row[table.partition_column.ordinal] = value
            try:
                return table._route_partition(row)
            except errors.ProgrammingError:
                return None
        return None

    def _compare(self, left: object, right: object) -> int:
        comparison = compare_values(
            left,
            right,
            case_insensitive=self.dialect.text_case_insensitive,
        )
        return 0 if comparison is None else comparison

    def _source_scopes(self, statement: ast.SelectStatement) -> list[Scope]:
        if statement.source is None:
            if statement.joins:
                raise errors.ProgrammingError("JOIN requires a source table")
            return [Scope(self._trigger_scope_sources(), outer=self._outer_scope)]

        table = self._resolve_source(statement.source)
        alias = statement.source.effective_name
        shape: tuple[RowSource, ...] = (RowSource(table, alias, None),)
        partitions = getattr(statement.source, "partitions", ())
        candidates = self.partition_candidates(statement.where, table)
        scopes = [
            Scope(
                (RowSource(table, alias, row), *self._trigger_scope_sources()),
                outer=self._outer_scope,
            )
            for index, row in enumerate(table.rows)
            if table.row_matches_partitions(index, partitions)
            and (candidates is None or table.row_partition(index) in candidates)
        ]

        for join in statement.joins:
            correlated = isinstance(
                join.source,
                (ast.TableFunctionSource, ast.DerivedTableSource),
            )
            cached_right = None if correlated else self._resolve_source(join.source)
            right_alias = join.source.effective_name
            output: list[Scope] = []
            matched_right: set[int] = set()
            right_for_unmatched = cached_right

            for scope in scopes:
                right_table = (
                    self._resolve_source(join.source, scope)
                    if correlated
                    else cached_right
                )
                right_for_unmatched = right_table
                right_rows = list(right_table.rows)
                matched = False
                for row_index, row in enumerate(right_rows):
                    right_source = RowSource(right_table, right_alias, row)
                    combined = Scope((*scope.sources, right_source), outer=self._outer_scope)
                    if self._join_matches(join, scope, right_source, combined):
                        output.append(combined)
                        matched = True
                        matched_right.add(row_index)
                if not matched and join.kind in {"LEFT", "FULL", "OUTER APPLY"}:
                    output.append(Scope((*scope.sources, RowSource(right_table, right_alias, None)), outer=self._outer_scope))

            if join.kind in {"RIGHT", "FULL"}:
                right_table = right_for_unmatched
                if right_table is None:
                    right_table = self._resolve_source(join.source)
                right_rows = list(right_table.rows)
                for row_index, row in enumerate(right_rows):
                    if row_index in matched_right:
                        continue
                    output.append(
                        Scope((*shape, RowSource(right_table, right_alias, row)), outer=self._outer_scope)
                    )

            if join.kind in {"CROSS", "CROSS APPLY"} and not correlated:
                output = []
                for scope in scopes:
                    for row in right_rows:
                        output.append(Scope((*scope.sources, RowSource(right_table, right_alias, row)), outer=self._outer_scope))

            shape = (*shape, RowSource(right_table, right_alias, None))
            scopes = output

        return scopes

    def _resolve_source(self, source, outer_scope=None) -> TableMock:
        if isinstance(source, ast.DerivedTableSource):
            previous_outer = self._outer_scope
            if outer_scope is not None:
                self._outer_scope = outer_scope
            try:
                return self._materialize_result(
                    source.effective_name, self._execute_query(source.select)
                )
            finally:
                self._outer_scope = previous_outer
        if isinstance(source, ast.PivotSource):
            return self._pivot_source(source)
        if isinstance(source, ast.UnpivotSource):
            return self._unpivot_source(source)
        if isinstance(source, ast.TableFunctionSource):
            return self._table_function_source(
                source, outer_scope or self._outer_scope
            )
        return self._resolve_source_table(source.name, source.schema)

    def _pivot_source(self, source: ast.PivotSource) -> TableMock:
        base = self._resolve_source(source.source)
        pivot_column = base.get_column(source.column)
        aggregates = tuple(source.aggregates) or (source.aggregate,)
        aggregate_aliases = tuple(source.aggregate_aliases)
        value_ordinals: set[int] = set()
        for aggregate in aggregates:
            if aggregate.args and isinstance(aggregate.args[0], ast.ColumnRef):
                value_column = base.try_get_column(aggregate.args[0].name)
                if value_column is not None:
                    value_ordinals.add(value_column.ordinal)
        if not value_ordinals and not all(
            aggregate.name.upper() in {"COUNT", "COUNT_BIG"}
            and aggregate.args
            and isinstance(aggregate.args[0], ast.Star)
            for aggregate in aggregates
        ):
            raise errors.ProgrammingError("PIVOT aggregate requires a column argument")
        group_columns = [
            column
            for column in base.columns
            if column.ordinal != pivot_column.ordinal
            and column.ordinal not in value_ordinals
        ]
        groups: dict[tuple[object, ...], list[tuple[object, ...]]] = {}
        for row in base.rows:
            key = tuple(row[column.ordinal] for column in group_columns)
            groups.setdefault(key, []).append(row)

        def output_name(
            value_index: int,
            pivot_value: str,
            aggregate_index: int,
        ) -> str:
            label = (
                source.value_aliases[value_index]
                if value_index < len(source.value_aliases)
                and source.value_aliases[value_index]
                else pivot_value
            )
            if len(aggregates) == 1:
                return label
            aggregate_label = (
                aggregate_aliases[aggregate_index]
                if aggregate_index < len(aggregate_aliases)
                and aggregate_aliases[aggregate_index]
                else aggregates[aggregate_index].name.lower()
            )
            return f"{label}_{aggregate_label}"

        infos = tuple(_column_info(column) for column in group_columns) + tuple(
            ColumnInfo(
                output_name(index, value, aggregate_index),
                DbType.INT64
                if aggregates[aggregate_index].name.upper()
                in {"COUNT", "COUNT_BIG"}
                else DbType.DECIMAL,
                None,
                2
                if aggregates[aggregate_index].name.upper()
                not in {"COUNT", "COUNT_BIG"}
                else None,
            )
            for index, value in enumerate(source.values)
            for aggregate_index in range(len(aggregates))
        )
        rows: list[tuple[object, ...]] = []
        for key, group_rows in groups.items():
            output = list(key)
            for pivot_value in source.values:
                matching = [
                    row
                    for row in group_rows
                    if self.values_equal(row[pivot_column.ordinal], pivot_value)
                ]
                scopes = [
                    Scope((RowSource(base, base.name, row),)) for row in matching
                ]
                for aggregate in aggregates:
                    if not matching:
                        output.append(
                            0
                            if aggregate.name.upper() in {"COUNT", "COUNT_BIG"}
                            else None
                        )
                        continue
                    output.append(
                        GroupScope(self, scopes).aggregate(
                            aggregate.name, aggregate.args, aggregate.distinct
                        )
                    )
            rows.append(tuple(output))
        return self._build_function_table(
            ast.TableFunctionSource(source.effective_name),
            infos,
            rows,
        )

    def _unpivot_source(self, source: ast.UnpivotSource) -> TableMock:
        base = self._resolve_source(source.source)
        pivot_columns = [base.get_column(name) for name in source.columns]
        pivot_ordinals = {column.ordinal for column in pivot_columns}
        group_columns = [
            column for column in base.columns if column.ordinal not in pivot_ordinals
        ]
        value_type = pivot_columns[0].db_type if pivot_columns else DbType.STRING
        infos = (
            tuple(_column_info(column) for column in group_columns)
            + (
                ColumnInfo(source.name_column, DbType.STRING, 255),
                ColumnInfo(
                    source.value_column,
                    value_type,
                    pivot_columns[0].size if pivot_columns else 255,
                    pivot_columns[0].decimal_places if pivot_columns else None,
                ),
            )
        )
        rows: list[tuple[object, ...]] = []
        for row in base.rows:
            group_values = tuple(row[column.ordinal] for column in group_columns)
            for column in pivot_columns:
                value = row[column.ordinal]
                if value is None and not source.include_nulls:
                    continue
                rows.append((*group_values, column.name, value))
        return self._build_function_table(
            ast.TableFunctionSource(source.effective_name),
            infos,
            rows,
        )

    def _table_function_source(
        self,
        source: ast.TableFunctionSource,
        outer_scope: Scope | None = None,
    ) -> TableMock:
        name = source.name.upper()
        scope = Scope((), outer=outer_scope)
        values = [self.evaluate(argument, scope) for argument in source.args]
        if name == "OPENJSON":
            document = values[0] if values else None
            parsed = self._parse_json_document(document)
            rows: list[tuple[object, ...]] = []
            if isinstance(parsed, dict):
                entries = list(parsed.items())
                for key, value in entries:
                    rows.append((key, self._json_text(value), self._json_type_code(value)))
            elif isinstance(parsed, list):
                for index, value in enumerate(parsed):
                    rows.append((index, self._json_text(value), self._json_type_code(value)))
            if source.columns:
                return self._json_table_rows(
                    source,
                    rows,
                    [column.path for column in source.columns],
                    values[0],
                )
            return self._build_function_table(
                source,
                (
                    ColumnInfo("key", DbType.STRING, 255),
                    ColumnInfo("value", DbType.STRING, 255),
                    ColumnInfo("type", DbType.INT32),
                ),
                rows,
            )
        if name == "JSON_TABLE":
            document = values[0] if values else None
            parsed = self._parse_json_document(document)
            elements = self._json_root_elements(parsed, source.root_path)
            rows = []
            for element in elements:
                row = []
                for column in source.columns:
                    value = self._json_value(element, column.path) if column.path else element
                    row.append(self._coerce_json_column(value, column))
                rows.append(tuple(row))
            infos = tuple(
                ColumnInfo(
                    column.name,
                    parse_sql_type(column.type_name, column.raw_args)[0],
                    parse_sql_type(column.type_name, column.raw_args)[1],
                    parse_sql_type(column.type_name, column.raw_args)[2],
                )
                for column in source.columns
            )
            return self._build_function_table(source, infos, rows)
        if name in {"JSON_EACH", "JSONB_EACH"}:
            parsed = self._parse_json_document(values[0] if values else None)

            def normalize_json_table_value(value: object) -> object:
                if self.dialect.name == "postgresql":
                    return (
                        None
                        if value is None
                        else json.dumps(value, ensure_ascii=False, separators=(",", ":"))
                    )
                return value

            rows: list[tuple[object, ...]] = []
            if isinstance(parsed, dict):
                rows = [
                    (key, normalize_json_table_value(value))
                    for key, value in parsed.items()
                ]
            elif isinstance(parsed, list):
                rows = [
                    (index, normalize_json_table_value(value))
                    for index, value in enumerate(parsed)
                ]
            else:
                rows = [(None, normalize_json_table_value(parsed))]
            return self._build_function_table(
                source,
                (
                    ColumnInfo("key", DbType.STRING, 255),
                    ColumnInfo("value", DbType.OBJECT),
                ),
                rows,
            )
        if name in {"JSON_TREE", "JSONB_TREE"}:
            parsed = self._parse_json_document(values[0] if values else None)

            def normalize_json_tree_value(value: object) -> object:
                if self.dialect.name == "postgresql":
                    return (
                        None
                        if value is None
                        else json.dumps(value, ensure_ascii=False, separators=(",", ":"))
                    )
                return value

            def json_type_name(value: object) -> str:
                if isinstance(value, dict):
                    return "object"
                if isinstance(value, list):
                    return "array"
                if isinstance(value, str):
                    return "text"
                if isinstance(value, bool):
                    return "true" if value else "false"
                if isinstance(value, int):
                    return "integer"
                if isinstance(value, float):
                    return "real"
                return "null"

            rows = []
            counter = 0

            def walk(
                value: object,
                key: object,
                parent: int | None,
                path: str,
            ) -> None:
                nonlocal counter
                identifier = counter
                counter += 2
                rows.append(
                    (
                        key,
                        normalize_json_tree_value(value),
                        json_type_name(value),
                        identifier,
                        parent,
                        path,
                    )
                )
                if isinstance(value, dict):
                    for child_key, child in value.items():
                        walk(child, child_key, identifier, f"{path}.{child_key}")
                elif isinstance(value, list):
                    for index, child in enumerate(value):
                        walk(child, index, identifier, f"{path}[{index}]")

            walk(parsed, None, None, "$")
            return self._build_function_table(
                source,
                (
                    ColumnInfo("key", DbType.STRING, 255),
                    ColumnInfo("value", DbType.OBJECT),
                    ColumnInfo("type", DbType.STRING, 32),
                    ColumnInfo("id", DbType.INT64),
                    ColumnInfo("parent", DbType.INT64),
                    ColumnInfo("path", DbType.STRING, 255),
                ),
                rows,
            )
        if name == "STRING_SPLIT":
            text = "" if not values else self._text(values[0])
            separator = "," if len(values) < 2 else self._text(values[1])
            rows = [(part,) for part in text.split(separator)]
            return self._build_function_table(
                source,
                (ColumnInfo("value", DbType.STRING, 255),),
                rows,
            )
        raise errors.ProgrammingError(f"Table function {source.name} is not supported")

    def _build_function_table(
        self,
        source: ast.TableFunctionSource,
        columns: tuple[ColumnInfo, ...],
        rows: Sequence[Sequence[object]],
    ) -> TableMock:
        schema = self.temp_schema or self.database.get_schema(None)
        table = TableMock(schema, source.effective_name)
        for info in columns:
            size = info.size
            if info.db_type in {
                DbType.STRING,
                DbType.ANSI_STRING,
                DbType.STRING_FIXED_LENGTH,
                DbType.ANSI_STRING_FIXED_LENGTH,
            } and size is None:
                size = 255
            scale = info.scale
            if info.db_type in {DbType.DECIMAL, DbType.CURRENCY, DbType.VAR_NUMERIC} and scale is None:
                scale = 2
            table.add_column(
                info.name,
                info.db_type,
                nullable=True,
                size=size,
                decimal_places=scale,
            )
        table._rows = [tuple(row) for row in rows]
        return table

    @staticmethod
    def _parse_json_document(document: object) -> object:
        if isinstance(document, (dict, list)):
            return document
        try:
            return json.loads(str(document))
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _json_default(value: object) -> object:
        if isinstance(value, (datetime, date, time)):
            return value.isoformat()
        if isinstance(value, Decimal):
            return str(value)
        return str(value)

    @staticmethod
    def _json_text(value: object) -> str | None:
        if value is None:
            return None
        if isinstance(value, str):
            return value
        if isinstance(value, (dict, list)):
            return json.dumps(value)
        return str(value).lower() if isinstance(value, bool) else str(value)

    @staticmethod
    def _json_type_code(value: object) -> int:
        if value is None:
            return 0
        if isinstance(value, bool):
            return 3
        if isinstance(value, (int, float)):
            return 2
        if isinstance(value, (dict, list)):
            return 5 if isinstance(value, dict) else 4
        return 1

    def _json_table_rows(
        self,
        source: ast.TableFunctionSource,
        default_rows: list[tuple[object, ...]],
        paths: Sequence[str | None],
        document: object,
    ) -> TableMock:
        parsed = self._parse_json_document(document)
        elements = self._json_root_elements(parsed, "$")
        rows = []
        for element in elements:
            rows.append(
                tuple(
                    self._coerce_json_column(
                        self._json_value(element, path) if path else element,
                        column,
                    )
                    for column, path in zip(source.columns, paths)
                )
            )
        infos = tuple(
            ColumnInfo(
                column.name,
                parse_sql_type(column.type_name, column.raw_args)[0],
                parse_sql_type(column.type_name, column.raw_args)[1],
                parse_sql_type(column.type_name, column.raw_args)[2],
            )
            for column in source.columns
        )
        return self._build_function_table(source, infos, rows)

    @staticmethod
    def _json_root_elements(document: object, path: str | None) -> list[object]:
        if path is None:
            return document if isinstance(document, list) else [document]
        text = path.strip()
        if text.startswith("$"):
            text = text[1:]
        text = text.replace("[*]", "")
        value = document
        for part in [part for part in text.split(".") if part]:
            if isinstance(value, dict) and part in value:
                value = value[part]
            else:
                return []
        if isinstance(value, list):
            return value
        return [value]

    def _json_value(self, document: object, path: str | None) -> object:
        if path is None:
            return document
        text = path.strip()
        if text.startswith("$"):
            text = text[1:]
        text = text.lstrip(".")
        value = document
        index = 0
        token = ""
        parts: list[object] = []
        while index < len(text):
            char = text[index]
            if char == ".":
                if token:
                    parts.append(token)
                    token = ""
            elif char == "[":
                if token:
                    parts.append(token)
                    token = ""
                end = text.find("]", index)
                if end < 0:
                    return None
                parts.append(int(text[index + 1:end]))
                index = end
            else:
                token += char
            index += 1
        if token:
            parts.append(token)
        for part in parts:
            if isinstance(part, int):
                if not isinstance(value, list) or not 0 <= part < len(value):
                    return None
                value = value[part]
            else:
                if not isinstance(value, dict) or part not in value:
                    return None
                value = value[part]
        return value

    def _coerce_json_column(self, value: object, column: ast.TableFunctionColumn) -> object:
        db_type, _, _ = parse_sql_type(column.type_name, column.raw_args)
        if value is None:
            return None
        try:
            return convert_value(value, db_type)
        except (ValueError, TypeError, ArithmeticError):
            return value

    def _resolve_source_table(self, name: str, schema: str | None) -> TableMock:
        key = identifier_key(name)
        if self._trigger_table is not None:
            if key == identifier_key("NEW") and self._trigger_new_table is not None:
                return self._trigger_new_table
            if key == identifier_key("OLD") and self._trigger_old_table is not None:
                return self._trigger_old_table
        if schema is None:
            cte = self._cte_scope.get(identifier_key(name))
            if cte is not None:
                return cte
        if self.temp_schema is not None and (schema is None or identifier_key(schema) == identifier_key(self.temp_schema.name)):
            temporary = self.temp_schema.try_get_table(name)
            if temporary is not None:
                return temporary
        if schema is None and key == "dual" and self.dialect.name == "oracle":
            dual = TableMock(self.database.get_schema(None), "DUAL")
            dual.add_column("DUMMY", DbType.STRING, size=1)
            dual.insert(("X",))
            return dual
        if schema is None and key == "rdb$database" and self.dialect.name == "firebird":
            pseudo = TableMock(self.database.get_schema(None), "RDB$DATABASE")
            pseudo.insert(())
            return pseudo
        if (
            self.dialect.name == "db2"
            and key == "sysdummy1"
            and schema is not None
            and identifier_key(schema) == "sysibm"
        ):
            pseudo = TableMock(self.database.get_schema(None), "SYSDUMMY1")
            pseudo.insert(())
            return pseudo
        if (
            self.dialect.name == "sqlite"
            and key in {
                "sqlite_master",
                "sqlite_schema",
                "sqlite_temp_master",
            }
            and (schema is None or identifier_key(schema) == "main")
        ):
            return self._sqlite_master_table(name)
        view = self.database.try_get_view(name, schema=schema)
        if view is None:
            return self.database.get_table(name, schema=schema)
        return self._materialize_view(view, self._execute_query(view.select), schema)

    def _sqlite_master_table(self, name: str) -> TableMock:
        """Build the ``sqlite_master`` catalog view used by SQLite tools."""

        master = TableMock(self.database.get_schema(None), name)
        master.add_column("type", DbType.STRING, size=20, nullable=False)
        master.add_column("name", DbType.STRING, size=255, nullable=False)
        master.add_column("tbl_name", DbType.STRING, size=255, nullable=False)
        master.add_column("rootpage", DbType.INT32)
        master.add_column("sql", DbType.STRING, size=4000)
        schemas = list(self.database.schemas)
        if identifier_key(name) == "sqlite_temp_master":
            schemas = [self.temp_schema] if self.temp_schema is not None else []
        for schema in schemas:
            for table in schema.tables:
                master.insert(
                    (
                        "table",
                        table.name,
                        table.name,
                        0,
                        f"CREATE TABLE {table.name} (...)",
                    )
                )
                for index in table.indexes:
                    master.insert(("index", index.name, table.name, 0, None))
                for trigger in table.triggers:
                    master.insert(("trigger", trigger.name, table.name, 0, None))
            for view in schema.views:
                master.insert(
                    (
                        "view",
                        view.name,
                        view.name,
                        0,
                        f"CREATE VIEW {view.name} AS ...",
                    )
                )
        return master

    def _execute_query(self, select) -> ResultSet:
        if isinstance(select, ast.SelectStatement):
            return self.execute_select(select)
        if isinstance(select, ast.UnionStatement):
            return self.execute_union(select)
        raise errors.ProgrammingError("A query expression must be a SELECT or a union")

    def _execute_subquery(self, select, context) -> ResultSet:
        previous = self._outer_scope
        self._outer_scope = context
        try:
            return self._execute_query(select)
        finally:
            self._outer_scope = previous

    def _build_ctes(self, ctes: Sequence[ast.Cte]) -> dict[str, TableMock]:
        scope = dict(self._cte_scope)
        for cte in ctes:
            self._cte_scope = scope
            if cte.recursive:
                table = self._build_recursive_cte(cte)
            else:
                table = self._materialize_result(
                    cte.name,
                    self._execute_query(cte.select),
                    cte.columns,
                )
            scope[identifier_key(cte.name)] = table
            self._cte_scope = scope
        return scope

    def _build_recursive_cte(self, cte: ast.Cte) -> TableMock:
        if not isinstance(cte.select, ast.UnionStatement) or not cte.select.parts:
            raise errors.ProgrammingError("A recursive CTE requires a UNION query")
        anchor = cte.select.parts[0]
        recursive_parts = list(cte.select.parts[1:])
        table = self._materialize_result(cte.name, self._execute_query(anchor), cte.columns)
        scope = dict(self._cte_scope)
        scope[identifier_key(cte.name)] = table
        self._cte_scope = scope
        for _ in range(1000):
            before = len(table._rows)
            for part in recursive_parts:
                result = self._execute_query(part)
                existing = set(_row_key(row, self.dialect.text_case_insensitive) for row in table._rows)
                for row in result.rows:
                    key = _row_key(row, self.dialect.text_case_insensitive)
                    if key not in existing:
                        existing.add(key)
                        table._rows.append(tuple(row))
            if len(table._rows) == before:
                break
        return table

    def _populate_table_from_result(self, table: TableMock, result: ResultSet) -> None:
        for info in result.columns:
            size = info.size
            if info.db_type in {
                DbType.STRING,
                DbType.ANSI_STRING,
                DbType.STRING_FIXED_LENGTH,
                DbType.ANSI_STRING_FIXED_LENGTH,
            } and size is None:
                size = 255
            scale = info.scale
            if info.db_type in {DbType.DECIMAL, DbType.CURRENCY, DbType.VAR_NUMERIC} and scale is None:
                scale = 2
            table.add_column(
                info.name,
                info.db_type,
                nullable=True,
                size=size,
                decimal_places=scale,
            )
        table._rows = [tuple(row) for row in result.rows]

    def _materialize_result(
        self,
        name: str,
        result: ResultSet,
        columns: Sequence[str] = (),
    ) -> TableMock:
        schema = self.temp_schema or self.database.get_schema(None)
        table = TableMock(schema, name)
        names = columns or tuple(column.name for column in result.columns)
        for index, info in enumerate(result.columns):
            column_name = names[index] if index < len(names) else info.name
            size = info.size
            if info.db_type in {
                DbType.STRING,
                DbType.ANSI_STRING,
                DbType.STRING_FIXED_LENGTH,
                DbType.ANSI_STRING_FIXED_LENGTH,
            } and size is None:
                size = 255
            scale = info.scale
            if info.db_type in {
                DbType.DECIMAL,
                DbType.CURRENCY,
                DbType.VAR_NUMERIC,
            } and scale is None:
                scale = 2
            table.add_column(
                column_name,
                info.db_type,
                nullable=True,
                size=size,
                decimal_places=scale,
            )
        table._rows = [tuple(row) for row in result.rows]
        return table

    def _table_for_write(self, name: str, schema: str | None) -> TableMock:
        if self.temp_schema is not None and (schema is None or identifier_key(schema) == identifier_key(self.temp_schema.name)):
            temporary = self.temp_schema.try_get_table(name)
            if temporary is not None:
                return temporary
        return self.database.get_table(name, schema=schema)

    def _materialize_view(
        self,
        view,
        result: ResultSet,
        schema: str | None,
    ) -> TableMock:
        return self._materialize_result(view.name, result, view.columns)

    def _join_matches(
        self,
        join: ast.Join,
        left: Scope,
        right: RowSource,
        combined: Scope,
    ) -> bool:
        if join.kind in {"CROSS", "CROSS APPLY", "OUTER APPLY"}:
            return True
        if join.using:
            for name in join.using:
                left_column = left.resolve_column(None, name)
                right_column = right.table.get_column(name)
                right_value = None if right.row is None else right.row[right_column.ordinal]
                if not self.values_equal(left_column[0], right_value):
                    return False
            return True
        if join.on is None:
            raise errors.ProgrammingError("JOIN requires an ON or USING clause")
        return truthy(self.evaluate(join.on, combined))

    def _project(
        self,
        items: Sequence[ast.SelectItem],
        context: Scope | GroupScope,
    ) -> tuple[tuple[object, ...], dict[str, object], tuple[ColumnInfo, ...]]:
        row: list[object] = []
        aliases: dict[str, object] = {}
        infos: list[ColumnInfo] = []
        for item in items:
            if isinstance(item.expr, ast.Star):
                visible = context.visible_columns(item.expr.qualifier)
                if not visible:
                    raise errors.ProgrammingError("SELECT * has no visible columns")
                for source, column in visible:
                    value = None if source.row is None else source.row[column.ordinal]
                    row.append(value)
                    aliases[identifier_key(column.name)] = value
                    infos.append(_column_info(column))
                continue
            if isinstance(item.expr, ast.ColumnRef) and not (
                item.expr.name.upper() in {
                    "@@ROWCOUNT",
                    "ROWCOUNT",
                    "@@IDENTITY",
                    "IDENTITY",
                    "SQLERRM",
                    "CURRENT_ROLE",
                    "CURRENT_USER",
                    "CURRENT_CATALOG",
                    "CURRENT_DATABASE",
                    "CURRENT_SCHEMA",
                    "DBTIMEZONE",
                }
                or (
                    item.expr.qualifier is not None
                    and item.expr.name.upper() in {"NEXTVAL", "CURRVAL"}
                )
            ):
                try:
                    value, column = context.resolve_column(item.expr.qualifier, item.expr.name)
                except errors.UnknownColumnError:
                    if self.procedure_scope is None:
                        raise
                    value, column = self.procedure_scope.resolve_column(
                        item.expr.qualifier, item.expr.name
                    )
                row.append(value)
                name = item.alias or column.name
                aliases[identifier_key(name)] = value
                if item.alias is not None:
                    aliases[identifier_key(column.name)] = value
                infos.append(
                    column
                    if isinstance(column, ColumnInfo)
                    else _column_info(column)
                    if item.alias is None
                    else ColumnInfo(
                        name,
                        column.db_type,
                        column.size,
                        column.decimal_places,
                        column.nullable,
                    )
                )
                continue
            value = self.evaluate(item.expr, context)
            row.append(value)
            name = item.alias or _expression_name(item.expr)
            aliases[identifier_key(name)] = value
            infos.append(_expression_info(item.expr, name))
        return tuple(row), aliases, tuple(infos)

    def _order(
        self,
        projected: Sequence[tuple[tuple[object, ...], object, dict[str, object]]],
        order_by: Sequence[ast.OrderByItem],
    ) -> list[tuple[tuple[object, ...], object, dict[str, object]]]:
        values: list[list[object]] = []
        for row, context, aliases in projected:
            row_values: list[object] = []
            for item in order_by:
                row_values.append(self._order_value(item.expr, row, context, aliases))
            values.append(row_values)

        indexed = list(zip(projected, values))

        def compare(left: tuple[Any, list[object]], right: tuple[Any, list[object]]) -> int:
            for position, item in enumerate(order_by):
                comparison = self._compare_order_values(
                    left[1][position], right[1][position], item
                )
                if comparison:
                    return comparison
            return 0

        indexed.sort(key=cmp_to_key(compare))
        return [item[0] for item in indexed]

    def _order_value(
        self,
        expr: ast.Expr,
        row: tuple[object, ...],
        context: Scope | GroupScope,
        aliases: Mapping[str, object],
    ) -> object:
        if isinstance(expr, ast.Literal) and isinstance(expr.value, int) and not isinstance(expr.value, bool):
            index = expr.value
            if not 1 <= index <= len(row):
                raise errors.ProgrammingError(f"ORDER BY position {index} is out of range")
            return row[index - 1]
        if isinstance(expr, ast.ColumnRef) and expr.qualifier is None:
            alias_value = aliases.get(identifier_key(expr.name))
            if alias_value is not None or identifier_key(expr.name) in aliases:
                return alias_value
        return self.evaluate(expr, context, aliases=aliases)

    def _compare_order_values(self, left: object, right: object, item: ast.OrderByItem) -> int:
        if left is None and right is None:
            return 0
        nulls_first = item.nulls_first if item.nulls_first is not None else not item.desc
        if left is None:
            return -1 if nulls_first else 1
        if right is None:
            return 1 if nulls_first else -1
        comparison = compare_values(
            left,
            right,
            case_insensitive=self.dialect.text_case_insensitive,
            implicit_numeric_string=self.dialect.implicit_numeric_string,
        )
        if comparison is None:
            return 0
        return -comparison if item.desc else comparison

    def _constant_int(self, expr: ast.Expr, label: str) -> int:
        value = self.evaluate(expr, Scope(()))
        if isinstance(value, bool) or not isinstance(value, int):
            raise errors.ProgrammingError(f"{label} requires an integer value")
        if value < 0:
            raise errors.ProgrammingError(f"{label} cannot be negative")
        return value

    def execute_union(self, statement: ast.UnionStatement) -> ResultSet:
        """Execute a compound query and apply the trailing order and limit."""

        previous = self._cte_scope
        if statement.ctes:
            merged = dict(previous)
            merged.update(self._build_ctes(statement.ctes))
            self._cte_scope = merged
        try:
            return self._execute_union_body(statement)
        finally:
            self._cte_scope = previous

    def _execute_union_body(self, statement: ast.UnionStatement) -> ResultSet:
        results = [self.execute_select(part) for part in statement.parts]
        first = results[0]
        columns = first.columns
        for result in results[1:]:
            if len(result.columns) != len(columns):
                raise errors.ProgrammingError(
                    "As consultas compostas devem ter a mesma quantidade de colunas"
                )

        rows = list(first.rows)
        groups: list[tuple[list[tuple[object, ...]], str | None]] = [(rows, None)]
        for index, operator in enumerate(statement.operators):
            other = list(results[index + 1].rows)
            if operator in {"INTERSECT", "INTERSECT ALL"}:
                rows = _set_intersect_rows(
                    rows,
                    other,
                    operator == "INTERSECT ALL",
                    self.dialect.text_case_insensitive,
                )
                groups[-1] = (rows, groups[-1][1])
                continue
            groups.append((other, operator))
            rows = other
        rows = groups[0][0]
        for group_rows, operator in groups[1:]:
            if operator == "UNION ALL":
                rows = rows + group_rows
            elif operator == "UNION":
                rows = _set_union_rows(
                    rows, group_rows, self.dialect.text_case_insensitive
                )
            elif operator == "EXCEPT ALL":
                rows = _set_except_rows(
                    rows, group_rows, True, self.dialect.text_case_insensitive
                )
            elif operator == "EXCEPT":
                rows = _set_except_rows(
                    rows, group_rows, False, self.dialect.text_case_insensitive
                )

        if statement.order_by:
            rows = self._order_compound(rows, columns, statement.order_by)
        offset = self._constant_int(statement.offset, "OFFSET") if statement.offset is not None else 0
        limit = self._constant_int(statement.limit, "LIMIT") if statement.limit is not None else None
        if offset:
            rows = rows[offset:]
        if limit is not None:
            rows = rows[: max(0, limit)]
        self.last_found_rows = len(rows)
        return ResultSet(columns=columns, rows=rows, rowcount=len(rows))

    def _order_compound(
        self,
        rows: list[tuple[object, ...]],
        columns: tuple[ColumnInfo, ...],
        order_by: Sequence[ast.OrderByItem],
    ) -> list[tuple[object, ...]]:
        positions: list[tuple[int, ast.OrderByItem]] = []
        names = {identifier_key(column.name): index for index, column in enumerate(columns)}
        for item in order_by:
            if isinstance(item.expr, ast.Literal) and isinstance(item.expr.value, int) and not isinstance(item.expr.value, bool):
                position = item.expr.value - 1
            elif isinstance(item.expr, ast.ColumnRef) and item.expr.qualifier is None and identifier_key(item.expr.name) in names:
                position = names[identifier_key(item.expr.name)]
            else:
                raise errors.ProgrammingError(
                    "ORDER BY de consulta composta aceita apenas ordinal ou nome de coluna"
                )
            if not 0 <= position < len(columns):
                raise errors.ProgrammingError(f"ORDER BY position {position + 1} is out of range")
            positions.append((position, item))

        def compare(left: tuple[object, ...], right: tuple[object, ...]) -> int:
            for position, item in positions:
                comparison = self._compare_order_values(left[position], right[position], item)
                if comparison:
                    return comparison
            return 0

        return sorted(rows, key=cmp_to_key(compare))


    def execute_insert(self, statement: ast.InsertStatement) -> ResultSet:
        table = self._table_for_write(statement.source.name, statement.source.schema)
        partition_names = statement.partition_names or statement.source.partitions
        if partition_names:
            available = {identifier_key(name) for name in table.partition_names}
            missing = [
                name for name in partition_names
                if identifier_key(name) not in available
            ]
            if missing:
                raise errors.ProgrammingError(
                    f"Unknown partition '{missing[0]}'.",
                    provider=self.dialect.name,
                    code=None,
                )
        proposed: list[dict[str, object]] = []

        if statement.default_values:
            proposed.append({})
        elif statement.select is not None:
            result = self.execute_select(statement.select) if isinstance(statement.select, ast.SelectStatement) else self.execute_union(statement.select)
            for row in result.rows:
                proposed.append(self._map_insert_row(table, statement.columns, row))
        else:
            for row_values in statement.rows:
                proposed.append(self._evaluate_insert_row(table, statement.columns, row_values))

        inserted: list[tuple[object, ...]] = []
        updated: list[tuple[object, ...]] = []
        changed_updates = 0
        snapshot = tuple(table.rows)
        next_identity = table.next_identity
        for values in proposed:
            outcome = self._insert_or_conflict(
                table,
                values,
                statement,
                partition_names[0] if partition_names else None,
            )
            if outcome is None:
                continue
            row, was_update, changed = outcome
            if was_update:
                updated.append(row)
                if changed:
                    changed_updates += 1
            else:
                inserted.append(row)
                self._fire_triggers(table, "INSERT", new_row=row)

        lastrowid = table.last_insert_id
        self.last_insert_id = lastrowid
        try:
            self._validate_functional_unique(table)
        except Exception:
            table._rows = list(snapshot)
            table.next_identity = next_identity
            raise
        rows_for_returning = inserted + updated
        columns, returned = self._project_returning(statement.returning, table, rows_for_returning)
        if (
            self.dialect.name in {"mysql", "mariadb"}
            and statement.on_duplicate_assignments
        ):
            rowcount = len(inserted) + 2 * changed_updates
        else:
            rowcount = len(inserted) + len(updated)
        return ResultSet(
            columns=columns,
            rows=returned,
            rowcount=rowcount,
            lastrowid=lastrowid,
        )

    def _evaluate_insert_row(
        self,
        table: TableMock,
        columns: Sequence[str],
        row_values: Sequence[ast.Expr],
    ) -> dict[str, object]:
        if columns:
            targets = [table.get_column(name) for name in columns]
            if len(targets) != len(row_values):
                raise errors.ProgrammingError(errors.column_count_does_not_match_select_list())
        else:
            targets = table._implicit_insert_targets(len(row_values))
        values: dict[str, object] = {}
        for column, expression in zip(targets, row_values):
            if isinstance(expression, ast.DefaultValue):
                continue
            values[column.name] = self.evaluate(
                expression, Scope(self._trigger_scope_sources())
            )
        return values

    def _map_insert_row(
        self,
        table: TableMock,
        columns: Sequence[str],
        row: Sequence[object],
    ) -> dict[str, object]:
        if columns:
            targets = [table.get_column(name) for name in columns]
            if len(targets) != len(row):
                raise errors.ProgrammingError(errors.column_count_does_not_match_select_list())
        else:
            targets = table._implicit_insert_targets(len(row))
        return {column.name: value for column, value in zip(targets, row)}

    def _insert_or_conflict(
        self,
        table: TableMock,
        values: Mapping[str, object],
        statement: ast.InsertStatement,
        partition: str | None = None,
    ) -> tuple[tuple[object, ...], bool] | None:
        conflict_index = self._conflict_index(
            table,
            values,
            statement.conflict_target_columns,
            statement.conflict_constraint,
        )
        if conflict_index is not None and statement.conflict_target_where is not None:
            existing_scope = Scope(
                (RowSource(table, table.name, table.rows[conflict_index]),)
            )
            if not truthy(
                self.evaluate(statement.conflict_target_where, existing_scope)
            ):
                conflict_index = None
        if conflict_index is None:
            table.insert(values, partition=partition)
            return table.rows[-1], False, True

        action = (statement.conflict_action or "").upper()
        if action == "IGNORE":
            return None
        if action == "REPLACE":
            table.delete_row(conflict_index)
            table.insert(values, partition=partition)
            return table.rows[-1], False, True
        if action in {"ROLLBACK", "ABORT", "FAIL"}:
            table.insert(values, partition=partition)

        if statement.on_conflict_do_nothing:
            return None

        assignments = statement.on_conflict_assignments or statement.on_duplicate_assignments
        if not assignments:
            table.insert(values)
            return table.rows[-1], False, True

        existing = table.rows[conflict_index]
        proposed = list(existing)
        for name, value in values.items():
            column = table.get_column(name)
            if column.identity and not table.allow_identity_insert:
                continue
            proposed[column.ordinal] = column.coerce(value)
        excluded_scope = Scope(
            (
                RowSource(table, table.name, existing),
                RowSource(table, "excluded", tuple(proposed), hidden_unqualified=True),
            )
        )
        if statement.conflict_update_where is not None and not truthy(
            self.evaluate(statement.conflict_update_where, excluded_scope)
        ):
            return None
        updates = {
            name: self.evaluate(expression, excluded_scope)
            for name, expression in assignments
        }
        table.update_row(conflict_index, updates)
        changed = tuple(existing) != tuple(table.rows[conflict_index])
        return table.rows[conflict_index], True, changed

    def _conflict_index(
        self,
        table: TableMock,
        values: Mapping[str, object],
        target_columns: Sequence[str] = (),
        constraint_name: str | None = None,
    ) -> int | None:
        candidates: list[tuple[int, ...]] = []
        if constraint_name is not None:
            key = identifier_key(str(constraint_name).split(".")[-1])
            candidates.extend(
                constraint.columns
                for constraint in table.unique_constraints
                if identifier_key(constraint.name) == key
            )
        elif target_columns:
            wanted = tuple(identifier_key(name) for name in target_columns)
            if table.primary_key:
                names = tuple(
                    identifier_key(column.name) for column in table.primary_key
                )
                if names == wanted:
                    candidates.append(
                        tuple(column.ordinal for column in table.primary_key)
                    )
            candidates.extend(
                constraint.columns
                for constraint in table.unique_constraints
                if tuple(
                    identifier_key(name) for name in constraint.column_names
                ) == wanted
            )
        else:
            if table.primary_key:
                candidates.append(tuple(column.ordinal for column in table.primary_key))
            for constraint in table.unique_constraints:
                candidates.append(constraint.columns)
        for columns in candidates:
            names = [table._columns[ordinal].name for ordinal in columns]
            if any(name not in values for name in names):
                continue
            key = tuple(values[name] for name in names)
            if any(value is None for value in key):
                continue
            for index, row in enumerate(table.rows):
                existing = tuple(row[ordinal] for ordinal in columns)
                if all(self.values_equal(left, right) for left, right in zip(key, existing)):
                    return index
        return None

    def _project_returning(
        self,
        items: Sequence[ast.SelectItem],
        table: TableMock,
        rows: Sequence[tuple[object, ...]],
        deleted_rows: Sequence[tuple[object, ...]] | None = None,
    ) -> tuple[tuple[ColumnInfo, ...], list[tuple[object, ...]]]:
        if not items or not rows:
            return (), []
        columns: tuple[ColumnInfo, ...] | None = None
        projected: list[tuple[object, ...]] = []
        for index, row in enumerate(rows):
            deleted = (
                deleted_rows[index]
                if deleted_rows is not None and index < len(deleted_rows)
                else row
            )
            values, _aliases, infos = self._project(
                items,
                Scope(
                    (
                        RowSource(table, table.name, row),
                        RowSource(table, "inserted", row, hidden_unqualified=True),
                        RowSource(table, "deleted", deleted, hidden_unqualified=True),
                    )
                ),
            )
            if columns is None:
                columns = infos
            projected.append(values)
        return columns or (), projected

    def execute_update(self, statement: ast.UpdateStatement) -> ResultSet:
        base_source = statement.source
        joins = tuple(statement.leading_joins)
        if statement.from_source is not None:
            if identifier_key(statement.source.name) == identifier_key(
                statement.from_source.effective_name
            ):
                base_source = statement.from_source
            joins = joins + tuple(statement.from_joins)
        if joins:
            return self._execute_join_update(statement, base_source, joins)
        table = self._table_for_write(statement.source.name, statement.source.schema)
        alias = statement.source.effective_name
        source_table = None
        source_alias = None
        if statement.from_source is not None:
            source_table = self._resolve_source_table(
                statement.from_source.name, statement.from_source.schema
            )
            source_alias = statement.from_source.effective_name
        updates = 0
        returned: list[tuple[object, ...]] = []
        deleted_rows: list[tuple[object, ...]] = []
        snapshot = tuple(table.rows)
        candidates = self.partition_candidates(statement.where, table)
        for index, row in enumerate(table.rows):
            if not table.row_matches_partitions(index, statement.source.partitions):
                continue
            if candidates is not None and table.row_partition(index) not in candidates:
                continue
            scope = Scope((RowSource(table, alias, row), *self._trigger_scope_sources()))
            matched_scope = scope
            if source_table is not None:
                matched_scope = None
                for source_row in source_table.rows:
                    combined = Scope(
                        (
                            RowSource(table, alias, row),
                            RowSource(source_table, source_alias, source_row),
                        )
                    )
                    if statement.where is None or truthy(self.evaluate(statement.where, combined)):
                        matched_scope = combined
                        break
                if matched_scope is None:
                    continue
            elif statement.where is not None and not truthy(self.evaluate(statement.where, scope)):
                continue
            values = {
                column: self.evaluate(expression, matched_scope)
                for column, expression in statement.assignments
            }
            new_row = list(row)
            for name, value in values.items():
                column = table.get_column(name)
                new_row[column.ordinal] = column.coerce(value)
            self._check_update_restrictions(table, row, tuple(new_row))
            table.update_row(index, values)
            self._apply_update_actions(table, row, tuple(new_row))
            self._fire_triggers(table, "UPDATE", old_row=row, new_row=table.rows[index])
            updates += 1
            if statement.returning:
                returned.append(table.rows[index])
                deleted_rows.append(row)
        columns, projected = self._project_returning(
            statement.returning, table, returned, deleted_rows
        )
        try:
            self._validate_functional_unique(table)
        except Exception:
            table._rows = list(snapshot)
            raise
        return ResultSet(columns=columns, rows=projected, rowcount=updates)

    def _execute_join_update(
        self,
        statement: ast.UpdateStatement,
        base_source: ast.TableSource,
        joins: tuple[ast.Join, ...],
    ) -> ResultSet:
        """Execute UPDATE with JOIN targets or UPDATE ... FROM ... JOIN."""

        table = self._resolve_source_table(base_source.name, base_source.schema)
        shape = ast.SelectStatement(
            items=(),
            source=base_source,
            joins=joins,
            where=statement.where,
        )
        scopes = self._source_scopes(shape)
        index_by_identity = {
            id(row): index for index, row in enumerate(table.rows)
        }
        snapshot = tuple(table.rows)
        processed: set[int] = set()
        returned: list[tuple[object, ...]] = []
        deleted_rows: list[tuple[object, ...]] = []
        updates = 0
        for scope in scopes:
            target_source = scope.sources[0]
            index = index_by_identity.get(id(target_source.row))
            if index is None or index in processed:
                continue
            if statement.where is not None and not truthy(
                self.evaluate(statement.where, scope)
            ):
                continue
            row = table.rows[index]
            values = {
                column: self.evaluate(expression, scope)
                for column, expression in statement.assignments
            }
            new_row = list(row)
            for name, value in values.items():
                column = table.get_column(name)
                new_row[column.ordinal] = column.coerce(value)
            self._check_update_restrictions(table, row, tuple(new_row))
            table.update_row(index, values)
            self._apply_update_actions(table, row, tuple(new_row))
            self._fire_triggers(
                table, "UPDATE", old_row=row, new_row=table.rows[index]
            )
            processed.add(index)
            updates += 1
            if statement.returning:
                returned.append(table.rows[index])
                deleted_rows.append(row)
        columns, projected = self._project_returning(
            statement.returning, table, returned, deleted_rows
        )
        try:
            self._validate_functional_unique(table)
        except Exception:
            table._rows = list(snapshot)
            raise
        return ResultSet(columns=columns, rows=projected, rowcount=updates)

    def execute_block(self, statement: ast.ExecuteBlockStatement) -> ResultSet:
        """Execute an EXECUTE BLOCK body with variables and loops."""

        variables: dict[str, object] = {}
        bound = self.parameters
        for index, parameter in enumerate(statement.parameters):
            value = None
            found = False
            if isinstance(bound, Mapping):
                for key in (parameter.name, parameter.name.casefold()):
                    if key in bound:
                        value = bound[key]
                        found = True
                        break
            elif index < len(bound):
                value = bound[index]
                found = True
            if not found and parameter.default is not None:
                value = self.evaluate(parameter.default, Scope(()))
            variables[identifier_key(parameter.name)] = value
        for parameter in statement.returns:
            variables.setdefault(identifier_key(parameter.name), None)
        variables["_block_rowcount"] = 0
        execute_procedural_block(self, statement.body_sql, variables)
        return ResultSet(rowcount=int(variables.get("_block_rowcount", 0)))

    def execute_call(self, statement: ast.CallStatement) -> ResultSet:
        """Execute a registered procedure and return its outputs."""

        arguments = [self.evaluate(argument, Scope(())) for argument in statement.args]
        return self.execute_procedure(statement.name, arguments)

    def execute_procedure(self, name: str, arguments: object) -> ResultSet:
        """Execute a procedure with already evaluated arguments."""

        procedure = self.database.get_procedure(name)
        if hasattr(procedure, "required_in"):
            result = execute_definition(procedure, arguments, provider=self.dialect.name)
            if getattr(procedure, "body_sql", ""):
                all_parameters = (
                    tuple(procedure.required_in)
                    + tuple(procedure.optional_in)
                    + tuple(procedure.out_params)
                )
                if isinstance(arguments, Mapping):
                    variables = {
                        parameter.name: arguments.get(parameter.name)
                        for parameter in all_parameters
                    }
                else:
                    argument_values = list(arguments or ())
                    variables = {
                        parameter.name: (
                            argument_values[index]
                            if index < len(argument_values)
                            else None
                        )
                        for index, parameter in enumerate(all_parameters)
                    }
                execute_procedural_block(self, procedure.body_sql, variables)
                result = replace(
                    result,
                    parameters=tuple(
                        variables.get(parameter.name)
                        for parameter in all_parameters
                    ),
                )
            columns = tuple(ColumnInfo(column) for column in result.columns)
            return ResultSet(
                columns=columns,
                rows=list(result.rows),
                rowcount=result.rowcount,
                procedure_parameters=result.parameters,
                return_value=result.return_value,
                has_result_set=result.has_result_set,
            )
        if callable(procedure):
            if isinstance(arguments, Mapping):
                outcome = procedure(**{str(key): value for key, value in arguments.items()})
            else:
                outcome = procedure(*(arguments or ()))
            if isinstance(outcome, ProcedureResult):
                columns = tuple(ColumnInfo(column) for column in outcome.columns)
                return ResultSet(
                    columns=columns,
                    rows=list(outcome.rows),
                    rowcount=outcome.rowcount,
                    procedure_parameters=outcome.parameters,
                    return_value=outcome.return_value,
                    has_result_set=outcome.has_result_set,
                )
            if isinstance(outcome, tuple):
                return ResultSet(procedure_parameters=outcome)
            if outcome is None:
                return ResultSet(procedure_parameters=tuple(arguments) if not isinstance(arguments, Mapping) else tuple(arguments.values()))
            return ResultSet(
                procedure_parameters=tuple(arguments) if not isinstance(arguments, Mapping) else tuple(arguments.values()),
                return_value=outcome,
            )
        raise errors.ProgrammingError(f"PROCEDURE {name} does not exist")

    def execute_merge(self, statement: ast.MergeStatement) -> ResultSet:
        """Execute MERGE with ordered actions, source-only rows and subquery sources."""

        target = self._table_for_write(statement.target.name, statement.target.schema)
        source = self._resolve_source(statement.source)
        target_alias = statement.target.effective_name
        source_alias = statement.source.effective_name
        target_rows = list(target.rows)
        source_rows = list(source.rows)
        matched_sources: set[int] = set()
        operations: list[tuple[str, tuple[object, ...], dict[str, object] | None]] = []
        inserts: list[dict[str, object]] = []
        affected = 0

        def target_scope(row: tuple[object, ...]) -> Scope:
            return Scope((RowSource(target, target_alias, row),))

        def matched_scope(
            target_row: tuple[object, ...], source_row: tuple[object, ...]
        ) -> Scope:
            return Scope(
                (
                    RowSource(target, target_alias, target_row),
                    RowSource(source, source_alias, source_row),
                )
            )

        def source_scope(row: tuple[object, ...]) -> Scope:
            return Scope((RowSource(source, source_alias, row),))

        def clause_matches(clause: ast.MergeClause, scope: Scope) -> bool:
            return clause.condition is None or truthy(
                self.evaluate(clause.condition, scope)
            )

        for target_row in target_rows:
            matches = [
                index
                for index, source_row in enumerate(source_rows)
                if truthy(
                    self.evaluate(
                        statement.on, matched_scope(target_row, source_row)
                    )
                )
            ]
            if matches:
                matched_sources.update(matches)
                scope = matched_scope(target_row, source_rows[matches[0]])
                for clause in statement.clauses:
                    if clause.kind != "MATCHED" or not clause_matches(clause, scope):
                        continue
                    if clause.action in {"UPDATE", "UPDATE_DELETE"}:
                        values = {
                            name: self.evaluate(expression, scope)
                            for name, expression in clause.assignments
                        }
                        if clause.action == "UPDATE_DELETE" and (
                            clause.delete_condition is None
                            or truthy(self.evaluate(clause.delete_condition, scope))
                        ):
                            operations.append(("UPDATE_DELETE", target_row, values))
                        else:
                            operations.append(("UPDATE", target_row, values))
                    elif clause.action == "DELETE":
                        if clause.delete_condition is not None and not truthy(
                            self.evaluate(clause.delete_condition, scope)
                        ):
                            break
                        operations.append(("DELETE", target_row, None))
                    break
                continue
            scope = target_scope(target_row)
            for clause in statement.clauses:
                if clause.kind != "NOT_MATCHED_SOURCE" or not clause_matches(clause, scope):
                    continue
                if clause.action == "UPDATE":
                    values = {
                        name: self.evaluate(expression, scope)
                        for name, expression in clause.assignments
                    }
                    operations.append(("UPDATE", target_row, values))
                elif clause.action == "DELETE":
                    operations.append(("DELETE", target_row, None))
                break

        for source_index, source_row in enumerate(source_rows):
            if source_index in matched_sources:
                continue
            scope = source_scope(source_row)
            for clause in statement.clauses:
                if clause.kind != "NOT_MATCHED_TARGET" or not clause_matches(clause, scope):
                    continue
                if clause.action != "INSERT":
                    break
                if clause.columns:
                    columns = [target.get_column(name) for name in clause.columns]
                else:
                    columns = target._implicit_insert_targets(len(clause.values))
                inserts.append(
                    {
                        column.name: self.evaluate(expression, scope)
                        for column, expression in zip(columns, clause.values)
                    }
                )
                break

        for action, target_row, values in operations:
            current = next(
                (
                    index
                    for index, candidate in enumerate(target.rows)
                    if candidate is target_row
                ),
                None,
            )
            if current is None:
                continue
            if action in {"UPDATE", "UPDATE_DELETE"}:
                previous = target.rows[current]
                target.update_row(current, values or {})
                affected += 1
                self._fire_triggers(
                    target, "UPDATE", old_row=previous, new_row=target.rows[current]
                )
                if action == "UPDATE_DELETE":
                    self._apply_delete_actions(target, target.rows[current], set())
                    target.delete_row(current)
                    affected += 1
            elif action == "DELETE":
                self._apply_delete_actions(target, target_row, set())
                current = next(
                    (
                        index
                        for index, candidate in enumerate(target.rows)
                        if candidate is target_row
                    ),
                    None,
                )
                if current is None:
                    continue
                target.delete_row(current)
                affected += 1
                self._fire_triggers(target, "DELETE", old_row=target_row)

        for values in inserts:
            target.insert(values)
            affected += 1
        return ResultSet(rowcount=affected)

    def execute_delete(self, statement: ast.DeleteStatement) -> ResultSet:
        table = self._table_for_write(statement.source.name, statement.source.schema)
        alias = statement.source.effective_name
        if statement.delete_joins:
            shape = ast.SelectStatement(
                items=(),
                source=statement.source,
                joins=statement.delete_joins,
                where=statement.where,
            )
            targets = []
            seen_targets: set[int] = set()
            for scope in self._source_scopes(shape):
                row = scope.sources[0].row
                if row is None or id(row) in seen_targets:
                    continue
                if statement.where is not None and not truthy(
                    self.evaluate(statement.where, scope)
                ):
                    continue
                seen_targets.add(id(row))
                targets.append(row)
        else:
            source_table = None
            source_alias = None
            candidates = self.partition_candidates(statement.where, table)
            if statement.using_source is not None:
                source_table = self._resolve_source(statement.using_source)
                source_alias = statement.using_source.effective_name

            def matches(row: tuple[object, ...]) -> bool:
                if source_table is None:
                    return statement.where is None or truthy(
                        self.evaluate(
                            statement.where,
                            Scope((RowSource(table, alias, row), *self._trigger_scope_sources())),
                        )
                    )
                for source_row in source_table.rows:
                    combined = Scope(
                        (
                            RowSource(table, alias, row),
                            RowSource(source_table, source_alias, source_row),
                            *self._trigger_scope_sources(),
                        )
                    )
                    if statement.where is None or truthy(self.evaluate(statement.where, combined)):
                        return True
                return False

            targets = [
                row
                for index, row in enumerate(table.rows)
                if table.row_matches_partitions(index, statement.source.partitions)
                and (
                    candidates is None or table.row_partition(index) in candidates
                )
                and matches(row)
            ]
        deleted_rows: list[tuple[object, ...]] = []
        visited: set[tuple[int, int]] = set()
        for target in targets:
            key = (id(table), id(target))
            if key in visited:
                continue
            visited.add(key)
            self._apply_delete_actions(table, target, visited)
            current = next(
                (index for index, candidate in enumerate(table.rows) if candidate is target),
                None,
            )
            if current is not None:
                table.delete_row(current)
                deleted_rows.append(target)
                self._fire_triggers(table, "DELETE", old_row=target)
            visited.discard(key)
        columns, returned = self._project_returning(statement.returning, table, deleted_rows)
        return ResultSet(columns=columns, rows=returned, rowcount=len(deleted_rows))

    # --- DDL -------------------------------------------------------------

    def execute_create_table(self, statement: ast.CreateTableStatement) -> ResultSet:
        if statement.temporary and self.temp_schema is not None:
            schema = self.temp_schema
        else:
            schema = self.database.get_schema(statement.source.schema)
        existing = schema.try_get_table(statement.source.name)
        if existing is not None:
            if statement.if_not_exists:
                return ResultSet(rowcount=0)
            raise errors.ProgrammingError(
                errors.table_already_exists(statement.source.name),
                provider=self.dialect.name,
                code=None,
            )

        table = schema.add_table(statement.source.name)
        table.partition_clause = statement.partition_clause
        if statement.as_select is not None:
            result = self._execute_query(statement.as_select)
            self._populate_table_from_result(table, result)
            return ResultSet(rowcount=len(result.rows))

        for spec in statement.columns:
            if spec.computed is not None:
                raise errors.UnsupportedFeatureError(
                    "Computed columns are not supported by the native engine yet",
                    provider=self.dialect.name,
                    code=None,
                )
            default_value = (
                self.evaluate(spec.default, Scope(())) if spec.default is not None else None
            )
            table.add_column_sql(
                spec.name,
                spec.sql_type,
                nullable=spec.nullable,
                identity=spec.identity,
                default=default_value,
                raw_args=spec.raw_args,
            )

        primary_key = list(statement.primary_key)
        primary_key.extend(spec.name for spec in statement.columns if spec.primary_key)
        if primary_key:
            table.set_primary_key(primary_key)

        if statement.partition_kind and statement.partition_column:
            table.configure_partition(
                statement.partition_kind,
                statement.partition_column,
                tuple(
                    PartitionDef(
                        partition.name,
                        partition.kind,
                        partition.bound,
                        partition.values,
                    )
                    for partition in statement.partitions
                ),
                statement.partition_count,
                statement.partition_function,
            )

        for spec in statement.columns:
            if spec.unique:
                table.add_unique((spec.name,))
            if spec.references is not None:
                reference = spec.references
                table.add_foreign_key(
                    reference.columns,
                    reference.referenced_table.name,
                    reference.referenced_columns,
                    name=reference.name,
                    referenced_schema=reference.referenced_table.schema or table.schema.name,
                    on_delete=reference.on_delete,
                    on_update=reference.on_update,
                )
            if spec.check is not None:
                table.add_check(spec.check)

        for unique in statement.unique_constraints:
            table.add_unique(unique.columns, name=unique.name)
        for reference in statement.foreign_keys:
            table.add_foreign_key(
                reference.columns,
                reference.referenced_table.name,
                reference.referenced_columns,
                name=reference.name,
                referenced_schema=reference.referenced_table.schema or table.schema.name,
                on_delete=reference.on_delete,
                on_update=reference.on_update,
            )
        for check in statement.check_constraints:
            table.add_check(check.expression, name=check.name)

        if table.check_constraints:
            table.check_validator = self._validate_check_row
        return ResultSet(rowcount=0)

    def execute_drop_table(self, statement: ast.DropTableStatement) -> ResultSet:
        if statement.temporary and self.temp_schema is not None:
            self.temp_schema.drop_table(statement.source.name, if_exists=statement.if_exists)
        elif self.temp_schema is not None and self.temp_schema.try_get_table(statement.source.name) is not None:
            self.temp_schema.drop_table(statement.source.name, if_exists=statement.if_exists)
        else:
            self.database.drop_table(
                statement.source.name,
                schema=statement.source.schema,
                if_exists=statement.if_exists,
            )
        return ResultSet(rowcount=0)

    def _validate_check_row(self, table: TableMock, row: tuple[object, ...]) -> None:
        scope = Scope((RowSource(table, table.name, row),))
        for constraint in table.check_constraints:
            value = self.evaluate(constraint.expression, scope)
            if value is not None and not truthy(value):
                raise errors.CheckConstraintError(
                    f"CHECK constraint '{constraint.name}' was violated on table '{table.name}'.",
                    provider=self.dialect.name,
                    code=None,
                )

    def _referencing_foreign_keys(self, parent: TableMock):
        """Yield child tables and foreign keys that reference ``parent``."""

        for child in self.database.iter_tables():
            for constraint in child.foreign_keys:
                if (
                    identifier_key(constraint.referenced_table) == identifier_key(parent.name)
                    and identifier_key(constraint.referenced_schema) == identifier_key(parent.schema.name)
                ):
                    yield child, constraint

    def _parent_key(self, parent: TableMock, constraint, row: Sequence[object]) -> tuple[object, ...]:
        return tuple(
            row[parent.get_column(name).ordinal] for name in constraint.referenced_columns
        )

    def _child_rows_matching(
        self,
        child: TableMock,
        constraint,
        parent_values: Sequence[object],
    ) -> list[int]:
        if any(value is None for value in parent_values):
            return []
        matches: list[int] = []
        for index, row in enumerate(child.rows):
            child_values = tuple(row[ordinal] for ordinal in constraint.columns)
            if all(
                self.values_equal(left, right)
                for left, right in zip(child_values, parent_values)
            ):
                matches.append(index)
        return matches

    def _apply_delete_actions(
        self,
        parent: TableMock,
        row: Sequence[object],
        visiting: set[tuple[int, int]],
    ) -> None:
        for child, constraint in self._referencing_foreign_keys(parent):
            parent_values = self._parent_key(parent, constraint, row)
            matches = self._child_rows_matching(child, constraint, parent_values)
            if not matches:
                continue
            action = constraint.on_delete.upper()
            if action in {"NO ACTION", "RESTRICT"}:
                raise errors.ReferencedRowError(
                    errors.referenced_row(parent.name),
                    provider=self.dialect.name,
                    code=errors.CODE_REFERENCED_ROW,
                )
            if action == "CASCADE":
                for index in reversed(matches):
                    child_row = child.rows[index]
                    key = (id(child), id(child_row))
                    if key in visiting:
                        continue
                    visiting.add(key)
                    self._apply_delete_actions(child, child_row, visiting)
                    current = next(
                        (i for i, candidate in enumerate(child.rows) if candidate is child_row),
                        None,
                    )
                    if current is not None:
                        child.delete_row(current)
                    visiting.discard(key)
            elif action == "SET NULL":
                for index in matches:
                    child.update_row(
                        index,
                        {name: None for name in constraint.column_names},
                    )
            elif action == "SET DEFAULT":
                for index in matches:
                    child.update_row(
                        index,
                        {
                            name: child.get_column(name).default
                            for name in constraint.column_names
                        },
                    )

    def _check_update_restrictions(
        self,
        parent: TableMock,
        old_row: Sequence[object],
        new_row: Sequence[object],
    ) -> None:
        for child, constraint in self._referencing_foreign_keys(parent):
            old_values = self._parent_key(parent, constraint, old_row)
            new_values = self._parent_key(parent, constraint, new_row)
            if all(self.values_equal(left, right) for left, right in zip(old_values, new_values)):
                continue
            matches = self._child_rows_matching(child, constraint, old_values)
            if matches and constraint.on_update.upper() in {"NO ACTION", "RESTRICT"}:
                raise errors.ReferencedRowError(
                    errors.referenced_row(parent.name),
                    provider=self.dialect.name,
                    code=errors.CODE_REFERENCED_ROW,
                )

    def _apply_update_actions(
        self,
        parent: TableMock,
        old_row: Sequence[object],
        new_row: Sequence[object],
    ) -> None:
        for child, constraint in self._referencing_foreign_keys(parent):
            old_values = self._parent_key(parent, constraint, old_row)
            new_values = self._parent_key(parent, constraint, new_row)
            if all(self.values_equal(left, right) for left, right in zip(old_values, new_values)):
                continue
            matches = self._child_rows_matching(child, constraint, old_values)
            if not matches:
                continue
            action = constraint.on_update.upper()
            if action in {"NO ACTION", "RESTRICT"}:
                continue
            if action == "CASCADE":
                for index in matches:
                    child.update_row(
                        index,
                        dict(zip(constraint.column_names, new_values)),
                    )
            elif action == "SET NULL":
                for index in matches:
                    child.update_row(
                        index,
                        {name: None for name in constraint.column_names},
                    )
            elif action == "SET DEFAULT":
                for index in matches:
                    child.update_row(
                        index,
                        {
                            name: child.get_column(name).default
                            for name in constraint.column_names
                        },
                    )

    def execute_truncate(self, statement: ast.TruncateTableStatement) -> ResultSet:
        """Remove every row, honoring foreign key delete actions and resetting identity."""

        table = self._table_for_write(statement.source.name, statement.source.schema)
        visiting: set[tuple[int, int]] = set()
        for row in list(table.rows):
            self._apply_delete_actions(table, row, visiting)
        count = len(table.rows)
        table._rows.clear()
        table.next_identity = 1
        table.last_insert_id = None
        return ResultSet(rowcount=count)

    def execute_create_schema(self, statement: ast.CreateSchemaStatement) -> ResultSet:
        self.database.create_schema(statement.name, if_not_exists=statement.if_not_exists)
        return ResultSet(rowcount=0)

    def execute_create_sequence(self, statement: ast.CreateSequenceStatement) -> ResultSet:
        self.database.add_sequence(
            statement.name,
            start=statement.start,
            increment=statement.increment,
            if_not_exists=statement.if_not_exists,
        )
        return ResultSet(rowcount=0)

    def execute_create_view(self, statement: ast.CreateViewStatement) -> ResultSet:
        schema = self.database.get_schema(statement.source.schema)
        schema.add_view(
            statement.source.name,
            statement.select,
            columns=statement.columns,
            or_replace=statement.or_replace,
            if_not_exists=statement.if_not_exists,
        )
        return ResultSet(rowcount=0)

    def execute_drop_view(self, statement: ast.DropViewStatement) -> ResultSet:
        self.database.get_schema(statement.source.schema).drop_view(
            statement.source.name,
            if_exists=statement.if_exists,
        )
        return ResultSet(rowcount=0)

    def execute_create_index(self, statement: ast.CreateIndexStatement) -> ResultSet:
        table = self._table_for_write(statement.source.name, statement.source.schema)
        if statement.if_not_exists and table.try_get_index(statement.name) is not None:
            return ResultSet(rowcount=0)
        table.add_index(statement.name, statement.columns, unique=statement.unique, expressions=statement.expressions)
        self._validate_functional_unique(table)
        return ResultSet(rowcount=0)

    def _validate_functional_unique(self, table: TableMock) -> None:
        """Enforce uniqueness of expression-based indexes."""

        for index in table.indexes:
            if not index.unique or not index.expressions:
                continue
            seen: set[object] = set()
            for row in table.rows:
                scope = Scope((RowSource(table, table.name, row),))
                values = tuple(
                    self.evaluate(expression, scope)
                    for expression in index.expressions
                )
                if any(value is None for value in values):
                    continue
                key = _row_key(values, self.dialect.text_case_insensitive)
                if key in seen:
                    raise errors.DuplicateKeyError(
                        f"Entrada duplicada para o indice funcional '{index.name}'",
                        provider=self.dialect.name,
                        code=errors.CODE_DUPLICATE_KEY,
                    )
                seen.add(key)

    def execute_drop_index(self, statement: ast.DropIndexStatement) -> ResultSet:
        if statement.source is not None:
            table = self.database.get_table(
                statement.source.name, schema=statement.source.schema
            )
            table.drop_index(statement.name, if_exists=statement.if_exists)
            return ResultSet(rowcount=0)
        for table in self.database.iter_tables():
            if table.try_get_index(statement.name) is not None:
                table.drop_index(statement.name)
                return ResultSet(rowcount=0)
        if statement.if_exists:
            return ResultSet(rowcount=0)
        raise errors.ProgrammingError(
            f"O índice '{statement.name}' não existe.",
            provider=self.dialect.name,
            code=None,
        )

    def execute_create_procedure(
        self, statement: ast.CreateProcedureStatement
    ) -> ResultSet:
        """Register a procedure signature parsed from CREATE PROCEDURE."""

        existing = None
        try:
            existing = self.database.get_procedure(statement.name)
        except errors.TableNotFoundError:
            existing = None
        if existing is not None and not statement.or_replace:
            raise errors.ProgrammingError(
                f"A procedure '{statement.name}' already exists.",
                provider=self.dialect.name,
            )
        required_in = tuple(
            ProcedureParameter(parameter.name, str)
            for parameter in statement.parameters
            if parameter.default is None
        )
        optional_in = tuple(
            ProcedureParameter(parameter.name, str)
            for parameter in statement.parameters
            if parameter.default is not None
        )
        out_params = tuple(
            ProcedureParameter(parameter.name, str)
            for parameter in statement.out_parameters
        )
        self.database.add_procedure(
            ProcedureDef(
                statement.name,
                required_in,
                optional_in,
                out_params,
                body_sql=statement.body_sql,
            )
        )
        return ResultSet(rowcount=0)

    def execute_drop_procedure(
        self, statement: ast.DropProcedureStatement
    ) -> ResultSet:
        """Remove a procedure registered by CREATE PROCEDURE."""

        self.database.drop_procedure(
            statement.name, if_exists=statement.if_exists
        )
        return ResultSet(rowcount=0)

    def execute_create_function(self, statement: ast.CreateFunctionStatement) -> ResultSet:
        existing = self.database.try_get_function(statement.name)
        if existing is not None and not statement.or_replace:
            raise errors.ProgrammingError(
                f"A função '{statement.name}' já existe.",
                provider=self.dialect.name,
                code=None,
            )
        parameters = tuple(
            FunctionParameter(
                parameter.name,
                parameter.type_name,
                None,
                parameter.default,
            )
            for parameter in statement.parameters
        )
        self.database.add_function(
            FunctionDef(
                statement.name,
                statement.body_sql,
                parameters,
                statement.returns,
                statement.body_ast,
            )
        )
        return ResultSet(rowcount=0)

    def execute_drop_function(self, statement: ast.DropFunctionStatement) -> ResultSet:
        self.database.drop_function(statement.name, if_exists=statement.if_exists)
        return ResultSet(rowcount=0)

    def execute_create_trigger(self, statement: ast.CreateTriggerStatement) -> ResultSet:
        table = self._table_for_write(statement.source.name, statement.source.schema)
        table.add_trigger(
            statement.name.split(".")[-1],
            statement.timing,
            statement.event,
            statement.body_sql,
            when=statement.when,
            if_not_exists=statement.if_not_exists,
            or_replace=statement.or_replace,
        )
        return ResultSet(rowcount=0)

    def execute_drop_trigger(self, statement: ast.DropTriggerStatement) -> ResultSet:
        if statement.source is not None:
            table = self._table_for_write(statement.source.name, statement.source.schema)
            table.drop_trigger(statement.name.split(".")[-1], if_exists=statement.if_exists)
            return ResultSet(rowcount=0)
        for table in self.database.iter_tables():
            if table.try_get_trigger(statement.name.split(".")[-1]) is not None:
                table.drop_trigger(statement.name.split(".")[-1])
                return ResultSet(rowcount=0)
        if statement.if_exists:
            return ResultSet(rowcount=0)
        raise errors.ProgrammingError(
            f"O trigger '{statement.name}' não existe.",
            provider=self.dialect.name,
            code=None,
        )

    def _trigger_scope_sources(self) -> tuple[RowSource, ...]:
        sources: list[RowSource] = []
        if self._trigger_new_table is not None and self._trigger_new is not None:
            sources.append(
                RowSource(self._trigger_new_table, "NEW", self._trigger_new, hidden_unqualified=True)
            )
        if self._trigger_old_table is not None and self._trigger_old is not None:
            sources.append(
                RowSource(self._trigger_old_table, "OLD", self._trigger_old, hidden_unqualified=True)
            )
        return tuple(sources)

    def _make_trigger_table(
        self,
        name: str,
        source: TableMock,
        row: tuple[object, ...] | None,
    ) -> TableMock:
        table = TableMock(source.schema, name)
        for column in source.columns:
            table.add_column(
                column.name,
                column.db_type,
                nullable=True,
                size=column.size,
                decimal_places=column.decimal_places,
            )
        table._rows = [] if row is None else [tuple(row)]
        return table

    def _fire_triggers(
        self,
        table: TableMock,
        event: str,
        *,
        old_row: tuple[object, ...] | None = None,
        new_row: tuple[object, ...] | None = None,
    ) -> None:
        triggers = [
            trigger
            for trigger in table.triggers
            if trigger.timing in {"AFTER", "INSTEAD OF"} and trigger.event == event.upper()
        ]
        if not triggers:
            return
        if self._trigger_depth >= 16:
            raise errors.ProgrammingError("Trigger recursion limit exceeded")
        previous = (
            self._trigger_table,
            self._trigger_old,
            self._trigger_new,
            self._trigger_old_table,
            self._trigger_new_table,
        )
        self._trigger_table = table
        self._trigger_old = old_row
        self._trigger_new = new_row
        self._trigger_old_table = (
            None if old_row is None else self._make_trigger_table("OLD", table, old_row)
        )
        self._trigger_new_table = (
            None if new_row is None else self._make_trigger_table("NEW", table, new_row)
        )
        self._trigger_depth += 1
        try:
            for trigger in triggers:
                if trigger.when is not None:
                    sources = (
                        RowSource(table, table.name, new_row or old_row),
                        *self._trigger_scope_sources(),
                    )
                    if not truthy(self.evaluate(trigger.when, Scope(sources))):
                        continue
                for text in split_statements(trigger.body_sql, self.dialect):
                    self.execute(parse(text, self.dialect))
        finally:
            self._trigger_depth -= 1
            (
                self._trigger_table,
                self._trigger_old,
                self._trigger_new,
                self._trigger_old_table,
                self._trigger_new_table,
            ) = previous

    def execute_drop_sequence(self, statement: ast.DropSequenceStatement) -> ResultSet:
        self.database.drop_sequence(statement.name, if_exists=statement.if_exists)
        return ResultSet(rowcount=0)

    def execute_alter_sequence(self, statement: ast.AlterSequenceStatement) -> ResultSet:
        self.database.alter_sequence(
            statement.name,
            restart=statement.restart,
            increment=statement.increment,
        )
        return ResultSet(rowcount=0)

    def execute_alter_function(self, statement: ast.AlterFunctionStatement) -> ResultSet:
        self.database.rename_function(statement.name, statement.new_name)
        return ResultSet(rowcount=0)

    def execute_alter_table_add_column(self, statement: ast.AlterTableAddColumnStatement) -> ResultSet:
        table = self._table_for_write(statement.source.name, statement.source.schema)
        spec = statement.column
        default_value = (
            self.evaluate(spec.default, Scope(())) if spec.default is not None else None
        )
        table.add_column_sql(
            spec.name,
            spec.sql_type,
            nullable=spec.nullable,
            identity=spec.identity,
            default=default_value,
            raw_args=spec.raw_args,
        )
        return ResultSet(rowcount=0)

    def execute_alter_table_add_constraint(self, statement: ast.AlterTableAddConstraintStatement) -> ResultSet:
        table = self._table_for_write(statement.source.name, statement.source.schema)
        if statement.primary_key:
            table.set_primary_key(statement.primary_key)
        for unique in statement.unique_constraints:
            table.add_unique(unique.columns, name=unique.name)
        for reference in statement.foreign_keys:
            table.add_foreign_key(
                reference.columns,
                reference.referenced_table.name,
                reference.referenced_columns,
                name=reference.name,
                referenced_schema=reference.referenced_table.schema or table.schema.name,
                on_delete=reference.on_delete,
                on_update=reference.on_update,
            )
        for check in statement.check_constraints:
            table.add_check(check.expression, name=check.name)
        if table.check_constraints:
            table.check_validator = self._validate_check_row
        return ResultSet(rowcount=0)

    def execute_alter_table_drop_column(self, statement: ast.AlterTableDropColumnStatement) -> ResultSet:
        table = self._table_for_write(statement.source.name, statement.source.schema)
        if statement.if_exists and table.try_get_column(statement.column) is None:
            return ResultSet(rowcount=0)
        table.drop_column(statement.column)
        return ResultSet(rowcount=0)

    def execute_alter_table_rename_column(self, statement: ast.AlterTableRenameColumnStatement) -> ResultSet:
        table = self._table_for_write(statement.source.name, statement.source.schema)
        table.rename_column(statement.old_name, statement.new_name)
        return ResultSet(rowcount=0)

    def execute_alter_table_rename(self, statement: ast.AlterTableRenameStatement) -> ResultSet:
        schema = self.database.get_schema(statement.source.schema)
        schema.rename_table(statement.source.name, statement.new_name)
        return ResultSet(rowcount=0)

    # --- expressions -----------------------------------------------------

    def evaluate(
        self,
        expr: ast.Expr,
        context: Scope | GroupScope,
        *,
        aliases: Mapping[str, object] | None = None,
    ) -> object:
        """Evaluate one expression against a row or group context."""

        if isinstance(expr, ast.Literal):
            return expr.value
        if isinstance(expr, ast.DefaultValue):
            raise errors.ProgrammingError("DEFAULT is only valid inside INSERT values")
        if isinstance(expr, ast.Star):
            raise errors.ProgrammingError("'*' is only valid in a projection or COUNT(*)")
        if isinstance(expr, ast.NextValue):
            return self._sequence_value(expr.name, expr.operation)
        if isinstance(expr, ast.SubqueryExpr):
            result = self._execute_subquery(expr.select, context)
            if not result.rows:
                return None
            if len(result.rows) > 1:
                raise errors.ProgrammingError("Scalar subquery returned more than one row")
            return result.rows[0][0]
        if isinstance(expr, ast.ExistsExpr):
            return bool(self._execute_subquery(expr.select, context).rows)
        if isinstance(expr, ast.InSubquery):
            value = self.evaluate(expr.operand, context, aliases=aliases)
            result = self._execute_subquery(expr.select, context)
            found = False
            has_null = False
            for row in result.rows:
                candidate = row[0]
                if candidate is None:
                    has_null = True
                elif self.values_equal(value, candidate):
                    found = True
                    break
            if found:
                return False if expr.negated else True
            if value is None or has_null:
                return None
            return True if expr.negated else False
        if isinstance(expr, ast.ColumnRef):
            if expr.name.upper() in {"@@ROWCOUNT", "ROWCOUNT"}:
                return self.last_rowcount
            if expr.name.upper() in {"@@IDENTITY", "IDENTITY"}:
                return self.last_insert_id
            if expr.name.upper() == "SQLERRM":
                return self.procedure_error_message
            if expr.qualifier is None:
                key = expr.name.upper()
                if key == "CURRENT_ROLE":
                    if self.dialect.name == "firebird":
                        return "NONE"
                    if self.dialect.name == "postgresql":
                        return "user_postgres"
                    return "dbo" if self.dialect.name in {"sqlserver", "sqlazure"} else "root"
                if key == "CURRENT_USER":
                    if self.dialect.name == "firebird":
                        return "SYSDBA"
                    if self.dialect.name == "postgresql":
                        return "user_postgres"
                    if self.dialect.name in {"mysql", "mariadb"}:
                        return "root@localhost"
                    if self.dialect.name in {"sqlserver", "sqlazure"}:
                        return "dbo"
                    if self.dialect.name == "oracle":
                        return "SYS"
                    return "root"
                if key in {"CURRENT_CATALOG", "CURRENT_DATABASE"}:
                    return "postgres" if self.dialect.name == "postgresql" else self.dialect.default_schema
                if key == "CURRENT_SCHEMA":
                    return self.dialect.default_schema
                if key == "DBTIMEZONE" and self.dialect.name == "oracle":
                    return "+00:00"
            if expr.qualifier is not None and expr.name.upper() in {"NEXTVAL", "CURRVAL"}:
                return self._sequence_value(expr.qualifier, expr.name)
            if aliases is not None and expr.qualifier is None:
                key = identifier_key(expr.name)
                if key in aliases:
                    return aliases[key]
            try:
                return context.resolve(expr.qualifier, expr.name)
            except errors.UnknownColumnError:
                if self.procedure_scope is not None:
                    return self.procedure_scope.resolve(expr.qualifier, expr.name)
                raise
        if isinstance(expr, ast.ParameterRef):
            return self._bind_parameter(expr)
        if isinstance(expr, ast.UnaryOp):
            value = self.evaluate(expr.operand, context, aliases=aliases)
            if expr.op == "NOT":
                return None if value is None else not truthy(value)
            if expr.op == "-":
                if value is None:
                    return None
                return -self._number(value)
            if expr.op == "+":
                return self._number(value) if value is not None else None
            raise errors.ProgrammingError(f"Operador unário não suportado: {expr.op}")
        if isinstance(expr, ast.BinaryOp):
            return self._evaluate_binary(expr, context, aliases)
        if isinstance(expr, ast.IsNull):
            value = self.evaluate(expr.operand, context, aliases=aliases)
            result = value is None
            return not result if expr.negated else result
        if isinstance(expr, ast.InList):
            return self._evaluate_in(expr, context, aliases)
        if isinstance(expr, ast.Like):
            value = self.evaluate(expr.operand, context, aliases=aliases)
            pattern = self.evaluate(expr.pattern, context, aliases=aliases)
            escape = (
                self.evaluate(expr.escape, context, aliases=aliases)
                if expr.escape is not None
                else None
            )
            if value is None or pattern is None:
                return None
            if escape is not None and (not isinstance(escape, str) or len(escape) != 1):
                raise errors.ProgrammingError(
                    "LIKE ESCAPE expression must evaluate to a single character."
                )
            result = like_match(
                value,
                pattern,
                escape=escape,
                case_insensitive=self.dialect.like_case_insensitive,
            )
            return not result if expr.negated else result
        if isinstance(expr, ast.Between):
            value = self.evaluate(expr.operand, context, aliases=aliases)
            low = self.evaluate(expr.low, context, aliases=aliases)
            high = self.evaluate(expr.high, context, aliases=aliases)
            if value is None or low is None or high is None:
                return None
            lower = compare_values(value, low, case_insensitive=self.dialect.text_case_insensitive)
            upper = compare_values(value, high, case_insensitive=self.dialect.text_case_insensitive)
            result = lower is not None and upper is not None and lower >= 0 and upper <= 0
            return not result if expr.negated else result
        if isinstance(expr, ast.Case):
            return self._evaluate_case(expr, context, aliases)
        if isinstance(expr, ast.Interval):
            return provider_functions.IntervalValue(
                self.evaluate(expr.value, context, aliases=aliases), expr.unit
            )
        if isinstance(expr, ast.ArrayLiteral):
            return [
                self.evaluate(item, context, aliases=aliases) for item in expr.items
            ]
        if isinstance(expr, ast.Cast):
            return self._evaluate_cast(expr, context, aliases)
        if isinstance(expr, ast.WindowFunctionCall):
            return self._evaluate_window(expr)
        if isinstance(expr, ast.FunctionCall):
            if _is_aggregate_name(expr.name):
                if not isinstance(context, GroupScope):
                    raise errors.ProgrammingError(
                        f"A função agregada {expr.name} exige um contexto agrupado"
                    )
                if expr.filter is not None:
                    filtered = tuple(
                        scope
                        for scope in context.rows
                        if truthy(self.evaluate(expr.filter, scope))
                    )
                    return GroupScope(self, filtered).aggregate(
                        expr.name, expr.args, expr.distinct
                    )
                return context.aggregate(expr.name, expr.args, expr.distinct)
            return self._evaluate_function(expr, context, aliases)
        raise errors.ProgrammingError(f"Expressão não suportada: {type(expr).__name__}")

    def _evaluate_window(self, expr: ast.WindowFunctionCall) -> object:
        """Evaluate one window function for the current source row."""

        if self._window_scopes is None:
            raise errors.ProgrammingError("Window function used outside a SELECT query")
        cache_key = (id(expr), self._current_row_index)
        if cache_key in self._window_cache:
            return self._window_cache[cache_key]
        current = self._window_scopes[self._current_row_index]

        partition = [
            scope
            for scope in self._window_scopes
            if all(
                self.values_equal(self.evaluate(part, scope), self.evaluate(part, current))
                for part in expr.spec.partition_by
            )
        ]
        if expr.spec.order_by:
            partition = sorted(
                partition,
                key=cmp_to_key(
                    lambda left, right: self._compare_window_rows(
                        left, right, expr.spec.order_by
                    )
                ),
            )
        position = next(
            index for index, scope in enumerate(partition) if scope is current
        )
        name = expr.name.upper()
        count = len(partition)

        if name == "ROW_NUMBER":
            result: object = position + 1
        elif name == "NTILE":
            buckets = int(self.evaluate(expr.args[0], current)) if expr.args else 1
            if buckets <= 0:
                raise errors.ProgrammingError(
                    "NTILE requires a positive integer expression."
                )
            result = (position * buckets) // count + 1
        elif name in {"RANK", "DENSE_RANK", "PERCENT_RANK", "CUME_DIST"}:
            rank = 1 + sum(
                1
                for index in range(position)
                if self._compare_window_rows(partition[index], current, expr.spec.order_by) != 0
            )
            if name == "DENSE_RANK":
                distinct = 1
                for index in range(1, position + 1):
                    if self._compare_window_rows(partition[index - 1], partition[index], expr.spec.order_by) != 0:
                        distinct += 1
                result = distinct
            elif name == "PERCENT_RANK":
                result = 0.0 if count <= 1 else (rank - 1) / (count - 1)
            elif name == "CUME_DIST":
                first = position
                while first > 0 and self._compare_window_rows(
                    partition[first - 1], current, expr.spec.order_by
                ) == 0:
                    first -= 1
                last = position
                while last + 1 < count and self._compare_window_rows(
                    partition[last + 1], current, expr.spec.order_by
                ) == 0:
                    last += 1
                result = (last + 1) / count
            else:
                result = rank
        elif name in {"LAG", "LEAD"}:
            if not expr.args:
                result = None
            else:
                offset = (
                    int(self.evaluate(expr.args[1], current))
                    if len(expr.args) > 1
                    else 1
                )
                if offset < 0:
                    raise errors.ProgrammingError(
                        "LAG and LEAD require a non-negative integer expression."
                    )
                target = position - offset if name == "LAG" else position + offset
                if 0 <= target < count:
                    result = self.evaluate(expr.args[0], partition[target])
                elif len(expr.args) > 2:
                    result = self.evaluate(expr.args[2], current)
                else:
                    result = None
        elif name in {"FIRST_VALUE", "LAST_VALUE", "NTH_VALUE"}:
            start, end = self._window_frame(expr.spec, position, count)
            frame = partition[start:end + 1]
            if name == "FIRST_VALUE":
                target = frame[0] if frame else None
            elif name == "LAST_VALUE":
                target = frame[-1] if frame else None
            else:
                index = (
                    int(self.evaluate(expr.args[1], current)) - 1
                    if len(expr.args) > 1
                    else 0
                )
                if index < 0:
                    raise errors.ProgrammingError(
                        "NTH_VALUE requires a positive integer expression."
                    )
                target = frame[index] if 0 <= index < len(frame) else None
            result = None if target is None else self.evaluate(expr.args[0], target)
        elif name in {"COUNT", "COUNT_BIG", "SUM", "AVG", "MIN", "MAX"}:
            start, end = self._window_frame(expr.spec, position, count)
            frame = partition[start:end + 1]
            if name in {"COUNT", "COUNT_BIG"} and len(expr.args) == 1 and isinstance(expr.args[0], ast.Star):
                result = len(frame)
            else:
                values = [
                    self.evaluate(expr.args[0], scope)
                    for scope in frame
                ] if expr.args else []
                values = [value for value in values if value is not None]
                if name in {"COUNT", "COUNT_BIG"}:
                    result = len(values)
                elif name in {"SUM", "AVG"}:
                    if not values:
                        result = None
                    else:
                        total = self._number(values[0])
                        for value in values[1:]:
                            total = self.add_numbers(total, value)
                        result = total if name == "SUM" else (
                            Decimal(total) / Decimal(len(values))
                            if isinstance(total, int)
                            else total / Decimal(len(values)) if isinstance(total, Decimal) else total / len(values)
                        )
                elif name == "MIN":
                    result = min(
                        values,
                        key=cmp_to_key(lambda a, b: compare_values(a, b, case_insensitive=self.dialect.text_case_insensitive) or 0),
                    ) if values else None
                else:
                    result = max(
                        values,
                        key=cmp_to_key(lambda a, b: compare_values(a, b, case_insensitive=self.dialect.text_case_insensitive) or 0),
                    ) if values else None
        else:
            raise errors.ProgrammingError(f"Função de janela não suportada: {expr.name}")

        self._window_cache[cache_key] = result
        return result

    def _compare_window_rows(
        self,
        left: Scope,
        right: Scope,
        order_by: Sequence[ast.OrderByItem],
    ) -> int:
        for item in order_by:
            left_value = self.evaluate(item.expr, left)
            right_value = self.evaluate(item.expr, right)
            comparison = self._compare_order_values(left_value, right_value, item)
            if comparison:
                return comparison
        return 0

    def _window_frame(self, spec: ast.WindowSpec, position: int, count: int) -> tuple[int, int]:
        if not spec.frame:
            return (0, position) if spec.order_by else (0, count - 1)
        text = spec.frame.upper()
        start = 0
        end = position

        def parse_bound(tokens: list[str], current: int) -> int:
            if not tokens:
                return current
            if tokens[0] == "UNBOUNDED" and "PRECEDING" in tokens:
                return 0
            if tokens[0] == "UNBOUNDED" and "FOLLOWING" in tokens:
                return count - 1
            if tokens[0] == "CURRENT":
                return position
            if tokens[0].isdigit():
                offset = int(tokens[0])
                if "PRECEDING" in tokens:
                    return max(0, position - offset)
                if "FOLLOWING" in tokens:
                    return min(count - 1, position + offset)
            return current

        if "BETWEEN" in text:
            before, _, after = text.partition("BETWEEN")[2].partition(" AND ")
            start = parse_bound(before.split(), start)
            end = parse_bound(after.split(), end)
        elif "PRECEDING" in text or "FOLLOWING" in text:
            start = parse_bound(text.split(), start)
            end = position
        return max(0, min(start, count - 1)), max(0, min(end, count - 1))

    def _evaluate_binary(
        self,
        expr: ast.BinaryOp,
        context: Scope | GroupScope,
        aliases: Mapping[str, object] | None,
    ) -> object:
        op = expr.op
        if op in {"AND", "OR"}:
            left = self.evaluate(expr.left, context, aliases=aliases)
            left_value = None if left is None else truthy(left)
            if op == "AND" and left_value is False:
                return False
            if op == "OR" and left_value is True:
                return True
            right = self.evaluate(expr.right, context, aliases=aliases)
            right_value = None if right is None else truthy(right)
            if op == "AND":
                if right_value is False:
                    return False
                if left_value is None or right_value is None:
                    return None
                return True
            if right_value is True:
                return True
            if left_value is None or right_value is None:
                return None
            return False

        left = self.evaluate(expr.left, context, aliases=aliases)
        right = self.evaluate(expr.right, context, aliases=aliases)

        if op in {"REGEXP", "MATCH_AGAINST"}:
            if left is None or right is None:
                return None
            try:
                return re.search(self._text(right), self._text(left), re.IGNORECASE) is not None
            except re.error:
                return False

        if op == "<=>":
            if left is None and right is None:
                return True
            if left is None or right is None:
                return False
            return self.values_equal(left, right)

        if op in {"=", "<>", "!=", "<", "<=", ">", ">="}:
            if left is None or right is None:
                return None
            comparison = compare_values(
                left,
                right,
                case_insensitive=self.dialect.text_case_insensitive,
                implicit_numeric_string=self.dialect.implicit_numeric_string,
            )
            if comparison is None:
                return None
            return {
                "=": comparison == 0,
                "<>": comparison != 0,
                "!=": comparison != 0,
                "<": comparison < 0,
                "<=": comparison <= 0,
                ">": comparison > 0,
                ">=": comparison >= 0,
            }[op]

        if op in {"->", "->>"}:
            if left is None or right is None:
                return None
            return self._json_access(left, right, op == "->>")

        if op == "||" and not self.dialect.pipe_concat:
            left_value = None if left is None else truthy(left)
            right_value = None if right is None else truthy(right)
            if left_value is True or right_value is True:
                return True
            if left_value is None or right_value is None:
                return None
            return False

        if op == "||":
            if self.dialect.plus_concat_null_on_null and (left is None or right is None):
                return None
            return self._text(left) + self._text(right)

        if op == "+" and self.dialect.plus_concat and (
            isinstance(left, str) or isinstance(right, str)
        ):
            if self.dialect.plus_concat_null_on_null and (left is None or right is None):
                return None
            return self._text(left) + self._text(right)

        if left is None or right is None:
            return None
        if op in {"+", "-", "*", "/", "%"}:
            return self._arithmetic(op, left, right)
        raise errors.ProgrammingError(f"Operador binário não suportado: {op}")

    def _evaluate_in(
        self,
        expr: ast.InList,
        context: Scope | GroupScope,
        aliases: Mapping[str, object] | None,
    ) -> object:
        value = self.evaluate(expr.operand, context, aliases=aliases)
        if value is None:
            return None
        has_null = False
        found = False
        for item in expr.items:
            candidate = self.evaluate(item, context, aliases=aliases)
            if candidate is None:
                has_null = True
                continue
            if self.values_equal(value, candidate):
                found = True
                break
        if found:
            return False if expr.negated else True
        if has_null:
            return None
        return True if expr.negated else False

    def _evaluate_case(
        self,
        expr: ast.Case,
        context: Scope | GroupScope,
        aliases: Mapping[str, object] | None,
    ) -> object:
        operand = (
            self.evaluate(expr.operand, context, aliases=aliases)
            if expr.operand is not None
            else None
        )
        for condition, value in expr.branches:
            if expr.operand is None:
                matched = truthy(self.evaluate(condition, context, aliases=aliases))
            else:
                candidate = self.evaluate(condition, context, aliases=aliases)
                matched = self.values_equal(operand, candidate)
            if matched:
                return self.evaluate(value, context, aliases=aliases)
        if expr.default is not None:
            return self.evaluate(expr.default, context, aliases=aliases)
        return None

    def _evaluate_cast(
        self,
        expr: ast.Cast,
        context: Scope | GroupScope,
        aliases: Mapping[str, object] | None,
    ) -> object:
        value = self.evaluate(expr.operand, context, aliases=aliases)
        db_type, _size, _scale = parse_sql_type(expr.type_name, expr.raw_args)
        if value is None:
            return None
        if expr.type_name.strip().endswith("[]"):
            if isinstance(value, list):
                return value
            return provider_functions.parse_text_array(value)
        try:
            return convert_value(value, db_type)
        except (ValueError, TypeError, ArithmeticError):
            if expr.safe:
                return None
            raise errors.DataError(
                f"Valor inválido para CAST({expr.type_name}): {value!r}",
                provider=self.dialect.name,
                code=None,
            )

    def _sqlserver_objects(self) -> list[tuple[int, str, str, str]]:
        """Return SQL Server-style object ids for tables and views."""

        entries: list[tuple[int, str, str, str]] = []
        identifier = 1
        for schema in sorted(self.database.schemas, key=lambda item: item.name.casefold()):
            for table in sorted(schema.tables, key=lambda item: item.name.casefold()):
                entries.append((identifier, schema.name, table.name, "TABLE"))
                identifier += 1
            for view in sorted(schema.views, key=lambda item: item.name.casefold()):
                entries.append((identifier, schema.name, view.name, "VIEW"))
                identifier += 1
        for key in sorted(self.database._procedures):
            definition = self.database._procedures[key]
            name = getattr(definition, "name", key)
            entries.append((identifier, self.dialect.default_schema, str(name), "PROCEDURE"))
            identifier += 1
        for key in sorted(self.database._functions):
            definition = self.database._functions[key]
            name = getattr(definition, "name", key)
            entries.append((identifier, self.dialect.default_schema, str(name), "FUNCTION"))
            identifier += 1
        return entries

    def _resolve_sqlserver_table(self, object_name: object) -> TableMock | None:
        text = str(object_name).strip().strip("[]")
        matches = [
            table
            for schema in self.database.schemas
            for table in schema.tables
            if table.name.casefold() == text.casefold()
            or f"{schema.name}.{table.name}".casefold() == text.casefold()
        ]
        return matches[0] if len(matches) == 1 else None

    def _sqlserver_metadata(
        self,
        name: str,
        args: Sequence[ast.Expr],
        context: Scope | GroupScope,
        aliases: Mapping[str, object] | None,
    ) -> object:
        values = [self.evaluate(argument, context, aliases=aliases) for argument in args]
        upper = name.upper()
        if upper == "CONTEXT_INFO":
            return getattr(self.session, "context_info", bytes(128))
        if upper == "HOST_ID":
            return os.getpid()
        if upper == "HOST_NAME":
            return socket.gethostname()
        if upper == "SESSION_CONTEXT":
            getter = getattr(self.session, "get_session_context", None)
            return getter(values[0]) if getter is not None and values else None
        if upper == "SESSION_ID":
            return 1
        if upper == "XACT_STATE":
            return 1 if getattr(self.session, "in_transaction", False) else 0
        if upper == "CURRENT_TRANSACTION_ID":
            return 1 if getattr(self.session, "in_transaction", False) else None
        if upper == "GETANSINULL":
            return 1
        if upper in {"GROUPING", "GROUPING_ID"}:
            return 0
        if upper in {"IS_MEMBER", "IS_ROLEMEMBER", "IS_SRVROLEMEMBER"}:
            role = str(values[0]).strip().upper() if values and values[0] is not None else ""
            if not role:
                return None
            if upper == "IS_SRVROLEMEMBER":
                return 1 if role == "SYSADMIN" else 0 if role == "SERVERADMIN" else None
            is_sqlserver = self.dialect.name == "sqlserver"
            if role == "PUBLIC":
                return 1
            if role == "DB_OWNER":
                return 1 if (upper == "IS_ROLEMEMBER" or is_sqlserver) else 0
            if role == "DB_DATAREADER":
                return 1 if is_sqlserver else 0
            if role == "DB_DATAWRITER":
                return 0
            return None
        if upper == "DB_ID":
            return 1
        if upper in {"DB_NAME", "ORIGINAL_DB_NAME"}:
            return "DefaultSchema"
        if upper == "SCHEMA_ID":
            return 1
        if upper == "SCHEMA_NAME":
            return "dbo"
        if upper in {"USER_ID", "SUSER_ID"}:
            return 1
        if upper in {"USER_NAME"}:
            return "dbo"
        if upper in {"SUSER_NAME", "SUSER_SNAME", "ORIGINAL_LOGIN"}:
            return "sa"
        if upper == "SUSER_SID":
            return b"\x01"
        if upper == "CURRENT_REQUEST_ID":
            return 1
        if upper == "APP_NAME":
            return "DbSqlLikeMem"
        if upper == "SERVERPROPERTY":
            property_name = str(values[0]).upper() if values else ""
            if property_name == "PRODUCTVERSION":
                return self.dialect.version
            if property_name == "PRODUCTLEVEL":
                return "RTM"
            if property_name == "SERVERNAME":
                return "DbSqlLikeMem"
            if property_name == "PRODUCTNAME":
                return "Microsoft SQL Server"
            if property_name == "EDITION":
                return "Developer Edition"
            if property_name == "ENGINEEDITION":
                return 3
            if property_name == "COLLATION":
                return "SQL_Latin1_General_CP1_CI_AS"
            if property_name == "ISINTEGRATEDSECURITYONLY":
                return 1
            if property_name == "ISSINGLEUSER":
                return 0
            if property_name == "MACHINENAME":
                return socket.gethostname()
            if property_name == "PROCESSID":
                return os.getpid()
            if property_name == "INSTANCENAME":
                return "MSSQLSERVER"
            return None
        if upper == "SESSIONPROPERTY":
            property_name = str(values[0]).upper() if values else ""
            if property_name in {
                "ANSI_NULLS",
                "QUOTED_IDENTIFIER",
                "ARITHABORT",
                "ANSI_WARNINGS",
                "ANSI_PADDING",
                "CONCAT_NULL_YIELDS_NULL",
                "NUMERIC_ROUNDABORT",
            }:
                return 0 if property_name == "NUMERIC_ROUNDABORT" else 1
            return None
        if upper == "CONNECTIONPROPERTY":
            property_name = str(values[0]).lower() if values else ""
            if property_name == "local_net_address":
                return "127.0.0.1"
            if property_name == "net_transport":
                return "TCP"
            if property_name == "protocol_type":
                return "TSQL"
            return None
        if upper == "DATABASEPROPERTYEX":
            property_name = str(values[1]).upper() if len(values) > 1 else ""
            if property_name == "STATUS":
                return "ONLINE"
            if property_name == "UPDATEABILITY":
                return "READ_WRITE"
            if property_name == "VERSION":
                return self.dialect.version
            if property_name == "COLLATION":
                return "SQL_Latin1_General_CP1_CI_AS"
            if property_name == "EDITION":
                return "Developer Edition"
            if property_name == "ISREADONLY":
                return 0
            if property_name == "RECOVERY":
                return "SIMPLE"
            if property_name == "USERACCESS":
                return "MULTI_USER"
            return None
        if upper == "DATABASE_PRINCIPAL_ID":
            return 1
        objects = self._sqlserver_objects()
        if upper == "OBJECT_ID":
            requested = str(values[0]).strip() if values and values[0] is not None else ""
            requested = requested.strip("[]")
            matches = [
                entry
                for entry in objects
                if requested.casefold()
                in {entry[2].casefold(), f"{entry[1]}.{entry[2]}".casefold()}
            ]
            return matches[0][0] if len(matches) == 1 else None
        if upper in {"OBJECT_NAME", "OBJECT_SCHEMA_NAME"}:
            if not values or values[0] is None:
                return None
            try:
                identifier = int(values[0])
            except (TypeError, ValueError):
                return None
            match = next((entry for entry in objects if entry[0] == identifier), None)
            if match is None:
                return None
            if upper == "OBJECT_NAME":
                return match[2]
            return "DefaultSchema" if match[1].casefold() == self.dialect.default_schema.casefold() else match[1]
        if upper in {"OBJECTPROPERTY", "OBJECTPROPERTYEX"}:
            if len(values) < 2 or values[0] is None:
                return None
            try:
                identifier = int(values[0])
            except (TypeError, ValueError):
                return None
            match = next((entry for entry in objects if entry[0] == identifier), None)
            if match is None:
                return None
            property_name = str(values[1]).upper()
            if property_name in {"ISTABLE", "ISUSERTABLE"}:
                return 1 if match[3] == "TABLE" else 0
            if property_name == "ISVIEW":
                return 1 if match[3] == "VIEW" else 0
            if property_name == "ISPROCEDURE":
                return 1 if match[3] == "PROCEDURE" else 0
            if property_name in {"ISSCALARFUNCTION", "ISINLINEFUNCTION"}:
                return 1 if match[3] == "FUNCTION" else 0
            if property_name in {
                "ISTRIGGER",
                "ISCHECK",
                "ISDEFAULT",
                "ISPRIMARYKEY",
                "ISUNIQUE",
                "ISFOREIGNKEY",
                "HASAFTERTRIGGER",
                "EXECISQUOTEDIDENTON",
                "ISYSTEMTABLE",
                "ISMSHIPPED",
            }:
                return 0
            return None
        if upper in {"COLUMNPROPERTY", "COL_LENGTH", "COL_NAME"}:
            if not values or values[0] is None:
                return None
            if upper == "COL_LENGTH":
                table = self._resolve_sqlserver_table(values[0])
                if table is None:
                    return None
                column_name = str(values[1]) if len(values) > 1 else ""
                column = table.try_get_column(column_name)
                if column is None:
                    return None
                return self._sqlserver_column_length(column)
            if upper == "COLUMNPROPERTY" and isinstance(values[0], str):
                table = self._resolve_sqlserver_table(values[0])
                if table is None:
                    return None
            else:
                try:
                    identifier = int(values[0])
                except (TypeError, ValueError):
                    return None
                match = next((entry for entry in objects if entry[0] == identifier), None)
                if match is None:
                    return None
                table = next(
                    (
                        item
                        for schema in self.database.schemas
                        if schema.name.casefold() == match[1].casefold()
                        for item in schema.tables
                        if item.name.casefold() == match[2].casefold()
                    ),
                    None,
                )
                if table is None:
                    return None
            if upper == "COL_NAME":
                try:
                    ordinal = int(values[1])
                except (TypeError, ValueError):
                    return None
                return table.columns[ordinal - 1].name if 1 <= ordinal <= len(table.columns) else None
            column_name = str(values[1]) if len(values) > 1 else ""
            property_name = str(values[2]).upper() if len(values) > 2 else ""
            column = table.try_get_column(column_name)
            if column is None:
                return None
            if property_name == "COLUMNID":
                return column.ordinal + 1
            if property_name == "ISIDENTITY":
                return 1 if column.identity else 0
            if property_name == "ALLOWSNULL":
                return 1 if column.nullable else 0
            if property_name == "PRECISION":
                return column.size if column.size is not None else self._sqlserver_column_length(column)
            if property_name == "SCALE":
                return column.decimal_places or 0
            if property_name in {
                "ISCOMPUTED",
                "ISROWGUIDCOL",
                "ISFULLTEXTINDEXED",
                "ISCURSORTYPE",
                "ISCOLUMNSET",
                "ISXMLINDEXED",
            }:
                return 0
            if property_name == "MAXLENGTH":
                return self._sqlserver_column_length(column)
            return None
        if upper == "TYPE_ID":
            type_name = str(values[0]).lower() if values else ""
            return {
                "bigint": 127,
                "bit": 104,
                "date": 40,
                "datetime": 61,
                "datetime2": 42,
                "datetimeoffset": 43,
                "decimal": 106,
                "numeric": 106,
                "float": 62,
                "int": 56,
                "nchar": 239,
                "nvarchar": 231,
                "real": 59,
                "smallint": 52,
                "time": 41,
                "tinyint": 48,
                "uniqueidentifier": 36,
                "varchar": 167,
            }.get(type_name)
        if upper == "TYPE_NAME":
            if not values or values[0] is None:
                return None
            return {
                36: "uniqueidentifier",
                40: "date",
                41: "time",
                42: "datetime2",
                43: "datetimeoffset",
                48: "tinyint",
                52: "smallint",
                56: "int",
                59: "real",
                61: "datetime",
                62: "float",
                104: "bit",
                106: "decimal",
                127: "bigint",
                167: "varchar",
                231: "nvarchar",
                239: "nchar",
            }.get(int(values[0]))
        if upper == "TYPEPROPERTY":
            type_name = str(values[0]).lower() if values else ""
            property_name = str(values[1]).upper() if len(values) > 1 else ""
            known_types = {
                "bigint", "bit", "date", "datetime", "datetime2",
                "datetimeoffset", "decimal", "numeric", "float", "int",
                "nchar", "nvarchar", "real", "smallint", "time", "tinyint",
                "uniqueidentifier", "varchar",
            }
            if property_name == "OWNERID":
                return 1 if type_name in known_types else None
            if property_name == "PRECISION":
                return {
                    "bigint": 19,
                    "bit": 1,
                    "date": 10,
                    "datetime": 23,
                    "datetime2": 27,
                    "datetimeoffset": 34,
                    "decimal": 38,
                    "numeric": 38,
                    "float": 53,
                    "int": 10,
                    "real": 24,
                    "smallint": 5,
                    "time": 16,
                    "tinyint": 3,
                }.get(type_name)
            if property_name == "ALLOWSNULL":
                return 1 if type_name in known_types else None
            if property_name in {"ISCOMPUTED", "ISCURSORTYPE", "ISTABLETYPE"}:
                return 0 if type_name in known_types else None
            if property_name == "SCALE":
                return 0 if type_name in {
                    "int", "bigint", "smallint", "tinyint"
                } else None
            if property_name == "MAXLENGTH":
                return {
                    "int": 4,
                    "bigint": 8,
                    "smallint": 2,
                    "tinyint": 1,
                    "varchar": 8000,
                    "nvarchar": 8000,
                    "datetime": 8,
                    "date": 3,
                }.get(type_name)
            return None
        return None

    @staticmethod
    def _sqlserver_column_length(column: ColumnDef) -> int:
        if column.size is not None:
            return column.size
        name = column.db_type.name
        return {
            "INT16": 2,
            "INT32": 4,
            "INT64": 8,
            "BYTE": 1,
            "SBYTE": 1,
            "BOOLEAN": 1,
            "DATE": 3,
            "DATETIME": 8,
            "DATETIME2": 8,
            "DECIMAL": 9,
            "DOUBLE": 8,
            "SINGLE": 4,
            "GUID": 16,
        }.get(name, 0)

    def _temporal_now(self) -> datetime:
        if self.dialect.name in {
            "sqlite",
            "sqlserver",
            "sqlazure",
            "postgresql",
            "mysql",
            "mariadb",
            "db2",
        }:
            return datetime.now(timezone.utc).replace(tzinfo=None)
        return datetime.now()

    def _evaluate_function(
        self,
        expr: ast.FunctionCall,
        context: Scope | GroupScope,
        aliases: Mapping[str, object] | None,
    ) -> object:
        name = expr.name.upper()
        args = expr.args

        if name == "VALUES" and len(args) == 1 and isinstance(args[0], ast.ColumnRef):
            return context.resolve("excluded", args[0].name)
        if name == "MATCH":
            values = [self.evaluate(argument, context, aliases=aliases) for argument in args]
            return " ".join(self._text(value) for value in values if value is not None)
        if name == "FOUND_ROWS" and not args:
            return self.last_found_rows
        if name in {"ROWCOUNT", "ROWCOUNT_BIG", "ROW_COUNT", "CHANGES"} and not args:
            return self.last_rowcount
        if name == "CURRENT_QUERY" and not args:
            return self.current_query_text
        if name in {"SQLERRM", "RDB$ERROR"} and not args:
            return self.procedure_error_message
        if name in {"NEXTVAL", "CURRVAL"} and len(args) == 1:
            sequence_name = self._text(self.evaluate(args[0], context, aliases=aliases))
            return self._sequence_value(sequence_name, name)
        if name == "LASTVAL" and not args:
            if self.last_sequence_value is None:
                raise errors.ProgrammingError("lastval is not yet defined in this session")
            return self.last_sequence_value
        if name == "SETVAL" and len(args) in {2, 3}:
            sequence = self.database.get_sequence(
                self._text(self.evaluate(args[0], context, aliases=aliases))
            )
            value = int(self.evaluate(args[1], context, aliases=aliases))
            is_called = True
            if len(args) == 3:
                is_called = truthy(self.evaluate(args[2], context, aliases=aliases))
            result = sequence.set_value(value, is_called)
            self.last_sequence_value = result
            return result
        if name in {"GEN_ID", "GENID"} and len(args) == 2:
            sequence = self.database.get_sequence(
                self._text(self.evaluate(args[0], context, aliases=aliases))
            )
            step = int(self.evaluate(args[1], context, aliases=aliases))
            base = sequence.current if sequence.is_called else (sequence.start - sequence.increment)
            result = sequence.set_value((base or 0) + step, True)
            self.last_sequence_value = result
            return result
        if name in {"COALESCE", "IFNULL", "ISNULL", "NVL"}:
            for argument in args:
                value = self.evaluate(argument, context, aliases=aliases)
                if value is not None:
                    return value
            return None
        if name == "NVL2" and len(args) >= 3:
            value = self.evaluate(args[0], context, aliases=aliases)
            return self.evaluate(
                args[2] if value is None else args[1], context, aliases=aliases
            )
        if name == "NULLIF" and len(args) == 2:
            left = self.evaluate(args[0], context, aliases=aliases)
            right = self.evaluate(args[1], context, aliases=aliases)
            return None if self.values_equal(left, right) else left
        if name in {"IF", "IIF"} and len(args) == 3:
            condition = self.evaluate(args[0], context, aliases=aliases)
            branch = args[1] if truthy(condition) else args[2]
            return self.evaluate(branch, context, aliases=aliases)
        if name in {"CURRENT_DATE", "CURDATE"}:
            return self._temporal_now().date()
        if name in {"CURRENT_TIME", "CURTIME", "LOCALTIME"}:
            return self._temporal_now().time().replace(microsecond=0)
        if name in {"CURRENT_TIMESTAMP", "NOW", "GETDATE", "SYSDATETIME", "LOCALTIMESTAMP"}:
            return self._temporal_now().replace(microsecond=0)
        if name in {"GETUTCDATE", "SYSUTCDATETIME", "UTC_TIMESTAMP"}:
            return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
        if name == "UTC_DATE":
            return datetime.now(timezone.utc).date()
        if name == "UTC_TIME":
            return datetime.now(timezone.utc).time().replace(microsecond=0)
        if name == "SYSDATETIMEOFFSET":
            if self.dialect.name in {
                "sqlite",
                "sqlserver",
                "sqlazure",
                "postgresql",
                "mysql",
                "mariadb",
                "db2",
            }:
                return datetime.now(timezone.utc).replace(microsecond=0)
            return datetime.now().astimezone().replace(microsecond=0)
        if name in {
            "SYSDATE",
            "SYSTEMDATE",
            "SYSTIMESTAMP",
            "STATEMENT_TIMESTAMP",
            "TRANSACTION_TIMESTAMP",
            "CLOCK_TIMESTAMP",
        }:
            return self._temporal_now().replace(microsecond=0)
        if name in {"CURRENT_USER", "SESSION_USER", "SYSTEM_USER", "USER"}:
            if self.dialect.name == "firebird":
                return "SYSDBA"
            if self.dialect.name == "postgresql":
                return "user_postgres"
            if self.dialect.name in {"mysql", "mariadb"}:
                return "root@localhost"
            if self.dialect.name in {"sqlserver", "sqlazure"}:
                return "sa" if name == "SYSTEM_USER" else "dbo"
            if self.dialect.name == "oracle":
                return "SYS"
            return "root"
        if name in {"USERENV", "SYS_CONTEXT"} and self.dialect.name in {"oracle", "db2"}:
            values = [self.evaluate(argument, context, aliases=aliases) for argument in args]
            if name == "SYS_CONTEXT" and len(values) >= 2:
                if str(values[0]).upper() == "USERENV" and str(values[1]).upper() in {
                    "CURRENT_SCHEMA",
                    "SESSION_USER",
                }:
                    return "SYS"
                return None
            if values and str(values[0]).upper() in {"CURRENT_SCHEMA", "SESSION_USER"}:
                return "SYS"
            return None
        if name in {"ORA_INVOKING_USER", "ORA_INVOKING_USERID"}:
            return "SYS" if name == "ORA_INVOKING_USER" else 1
        if name in {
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
            "ORIGINAL_DB_NAME",
            "SCHEMA_ID",
            "SCHEMA_NAME",
            "USER_ID",
            "USER_NAME",
            "SUSER_ID",
            "SUSER_NAME",
            "SUSER_SID",
            "SUSER_SNAME",
            "ORIGINAL_LOGIN",
            "SERVERPROPERTY",
            "APP_NAME",
            "CONNECTIONPROPERTY",
            "DATABASEPROPERTYEX",
            "DATABASE_PRINCIPAL_ID",
            "TYPE_ID",
            "TYPE_NAME",
            "TYPEPROPERTY",
            "SESSIONPROPERTY",
            "CURRENT_REQUEST_ID",
            "CONTEXT_INFO",
            "HOST_ID",
            "HOST_NAME",
            "IS_MEMBER",
            "IS_ROLEMEMBER",
            "IS_SRVROLEMEMBER",
            "SESSION_CONTEXT",
            "SESSION_ID",
            "XACT_STATE",
            "CURRENT_TRANSACTION_ID",
            "GETANSINULL",
            "GROUPING",
            "GROUPING_ID",
        } and self.dialect.name in {"sqlserver", "sqlazure"}:
            return self._sqlserver_metadata(name, args, context, aliases)
        if self.dialect.name == "postgresql":
            if name in {"CURRENT_DATABASE", "CURRENT_CATALOG", "DATABASE"} and not args:
                return "postgres"
            if name in {"CURRENT_ROLE", "CURRENT_USER", "USER"} and not args:
                return "user_postgres"
            if name == "CURRENT_SCHEMAS":
                return ["public"]
            if name == "CURRENT_SETTING":
                if not args:
                    return None
                setting = self._text(
                    self.evaluate(args[0], context, aliases=aliases)
                ).strip().lower()
                return {
                    "application_name": "DbSqlLikeMem",
                    "search_path": '"$user", public',
                    "server_version": str(self.dialect.version),
                    "server_version_num": str(int(self.dialect.version) * 10000),
                }.get(setting)
        if name in {"DATABASE", "SCHEMA", "CURRENT_DATABASE", "CURRENT_SCHEMA"} and not args:
            return self.dialect.default_schema
        if name == "CONNECTION_ID" and not args:
            return 1
        if name == "VERSION" and not args:
            if self.dialect.name in {"mysql", "mariadb"}:
                return f"MySQL {self.dialect.version}"
            if self.dialect.name == "postgresql":
                return f"PostgreSQL {self.dialect.version}"
            return f"{self.dialect.name} {self.dialect.version}"
        if name in {"LAST_INSERT_ID", "SCOPE_IDENTITY", "@@IDENTITY"} and not args:
            return self.last_insert_id
        if name == "IDENT_CURRENT" and len(args) == 1:
            table_name = self._text(self.evaluate(args[0], context, aliases=aliases))
            return self.database.get_table(table_name).last_insert_id
        if name == "JSON_OBJECT":
            values = [self.evaluate(argument, context, aliases=aliases) for argument in args]
            if len(values) % 2:
                raise errors.ProgrammingError("JSON_OBJECT requires key/value pairs")
            return json.dumps(
                {str(values[index]): values[index + 1] for index in range(0, len(values), 2)},
                ensure_ascii=False,
                separators=(",", ":"),
            )
        if name == "JSON_ARRAY":
            values = [self.evaluate(argument, context, aliases=aliases) for argument in args]
            return json.dumps(values, ensure_ascii=False, separators=(",", ":"))
        if name in {"JSON_EXTRACT", "JSON_VALUE", "JSON_QUERY"} and len(args) >= 2:
            document = self.evaluate(args[0], context, aliases=aliases)
            path = self.evaluate(args[1], context, aliases=aliases)
            value = self._json_lookup(document, path)
            if value is None:
                return None
            if name == "JSON_QUERY":
                return (
                    json.dumps(value, ensure_ascii=False)
                    if isinstance(value, (dict, list))
                    else None
                )
            if name == "JSON_VALUE":
                if isinstance(value, (dict, list)):
                    return None
                return self._text(value)
            if isinstance(value, (dict, list)):
                return json.dumps(value, ensure_ascii=False)
            return value
        if name == "JSON_VALID" and len(args) == 1:
            value = self.evaluate(args[0], context, aliases=aliases)
            if value is None:
                return None
            try:
                json.loads(self._text(value))
                return 1
            except (TypeError, ValueError):
                return 0
        if name == "JSON_TYPE" and len(args) == 1:
            value = self.evaluate(args[0], context, aliases=aliases)
            if value is None:
                return None
            try:
                parsed = json.loads(self._text(value))
            except (TypeError, ValueError):
                return None
            if parsed is None:
                return "NULL"
            if isinstance(parsed, bool):
                return "BOOLEAN"
            if isinstance(parsed, int):
                return "INTEGER"
            if isinstance(parsed, float):
                return "DOUBLE"
            if isinstance(parsed, str):
                return "STRING"
            if isinstance(parsed, list):
                return "ARRAY"
            return "OBJECT"
        if name == "JSON_LENGTH" and len(args) in {1, 2}:
            value = self.evaluate(args[0], context, aliases=aliases)
            if value is None:
                return None
            try:
                parsed = json.loads(self._text(value))
            except (TypeError, ValueError):
                return None
            if len(args) == 2:
                path = self.evaluate(args[1], context, aliases=aliases)
                parsed = self._json_lookup(parsed, path)
                if parsed is None:
                    return None
            if isinstance(parsed, (dict, list)):
                return len(parsed)
            return 1
        if name == "CONCAT":
            values = [self.evaluate(argument, context, aliases=aliases) for argument in args]
            if self.dialect.plus_concat_null_on_null and any(value is None for value in values):
                return None
            return "".join(self._text(value) for value in values)

        raw = provider_functions.evaluate_raw(
            name,
            args,
            self.dialect.name,
            lambda index: self.evaluate(args[index], context, aliases=aliases),
        )
        if raw is not provider_functions.NOT_HANDLED:
            return raw

        values = [self.evaluate(argument, context, aliases=aliases) for argument in args]

        if name == "LIKE" and len(values) in {2, 3}:
            if values[0] is None or values[1] is None:
                return None
            escape = self._text(values[2]) if len(values) == 3 and values[2] is not None else None
            return 1 if like_match(
                values[0],
                values[1],
                escape=escape,
                case_insensitive=self.dialect.text_case_insensitive,
            ) else 0

        callback = self.python_functions.get(name.upper())
        if callback is not None:
            arity, handler = callback
            if arity not in (-1, len(values)):
                raise errors.ProgrammingError(
                    f"Function {name} expects {arity} arguments, received {len(values)}"
                )
            return handler(*values)

        stored = self.database.try_get_function(name)
        if stored is not None:
            return self._evaluate_stored_function(stored, values)

        extra = provider_functions.evaluate(
            name, tuple(values), self.dialect.name, self.dialect.version_tuple
        )
        if extra is not provider_functions.NOT_HANDLED:
            return extra

        if name in {"YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"} and len(values) == 1:
            return None if values[0] is None else _temporal_part(name, values[0])
        if name in {"LOWER", "LCASE"} and len(values) == 1:
            return None if values[0] is None else self._text(values[0]).lower()
        if name in {"UPPER", "UCASE"} and len(values) == 1:
            return None if values[0] is None else self._text(values[0]).upper()
        if name in {"LENGTH", "LEN", "CHAR_LENGTH", "CHARACTER_LENGTH"} and len(values) == 1:
            if values[0] is None:
                return None
            if isinstance(values[0], (bytes, bytearray)):
                return len(values[0])
            return len(self._text(values[0]))
        if name in {"TRIM", "BTRIM"} and len(values) == 1:
            return None if values[0] is None else self._text(values[0]).strip()
        if name == "LTRIM" and len(values) == 1:
            return None if values[0] is None else self._text(values[0]).lstrip()
        if name == "RTRIM" and len(values) == 1:
            return None if values[0] is None else self._text(values[0]).rstrip()
        if name == "REPLACE" and len(values) == 3:
            if any(value is None for value in values):
                return None
            return self._text(values[0]).replace(self._text(values[1]), self._text(values[2]))
        if name in {"SUBSTRING", "SUBSTR", "MID"} and len(values) in {2, 3}:
            if any(value is None for value in values):
                return None
            text = self._text(values[0])
            start = int(values[1]) if not isinstance(values[1], bool) else int(values[1])
            start = max(1, start)
            if len(values) == 2:
                return text[start - 1:]
            length = int(values[2])
            return text[start - 1:start - 1 + max(0, length)]
        if name == "ABS" and len(values) == 1:
            return None if values[0] is None else abs(self._number(values[0]))
        if name == "SIGN" and len(values) == 1:
            if values[0] is None:
                return None
            number = self._number(values[0])
            return (number > 0) - (number < 0)
        if name in {"CEIL", "CEILING"} and len(values) == 1:
            return None if values[0] is None else _ceil(self._number(values[0]))
        if name == "FLOOR" and len(values) == 1:
            return None if values[0] is None else _floor(self._number(values[0]))
        if name in {"ROUND", "TRUNC", "TRUNCATE"} and len(values) in {1, 2}:
            if values[0] is None:
                return None
            digits = int(values[1]) if len(values) == 2 and values[1] is not None else 0
            return _round(self._number(values[0]), digits, name)
        if name == "MOD" and len(values) == 2:
            if values[0] is None or values[1] is None:
                return None
            try:
                left = Decimal(self._text(self._number(values[0])))
                right = Decimal(self._text(self._number(values[1])))
            except (ArithmeticError, ValueError):
                return None
            if right == 0:
                return None
            return left % right
        if name in {"POWER", "POW"} and len(values) == 2:
            if values[0] is None or values[1] is None:
                return None
            try:
                result = float(self._number(values[0])) ** float(self._number(values[1]))
            except OverflowError:
                return float("inf")
            except ZeroDivisionError:
                return float("inf")
            return float("nan") if isinstance(result, complex) else result
        if name == "SQRT" and len(values) == 1:
            if values[0] is None:
                return None
            number = float(self._number(values[0]))
            return None if number < 0 else math.sqrt(number)
        if name == "GREATEST" and values:
            return _extreme(self, values, greatest=True)
        if name == "LEAST" and values:
            return _extreme(self, values, greatest=False)

        raise errors.ProgrammingError(f"Função não suportada pelo motor nativo: {expr.name}")

    # --- value helpers ---------------------------------------------------

    def _json_lookup(self, document: object, path: object) -> object:
        """Navigate a JSON document using a simple dot/bracket path."""

        if document is None:
            return None
        parsed = document
        if isinstance(document, (str, bytes, bytearray)):
            try:
                parsed = json.loads(self._text(document))
            except (TypeError, ValueError):
                return None
        if isinstance(path, int):
            parts: list[object] = [path]
        else:
            text = self._text(path).strip()
            if text.startswith("$"):
                text = text[1:]
            if text.startswith("."):
                text = text[1:]
            parts = []
            token = ""
            index = 0
            while index < len(text):
                char = text[index]
                if char == ".":
                    if token:
                        parts.append(token)
                        token = ""
                    index += 1
                    continue
                if char == "[":
                    if token:
                        parts.append(token)
                        token = ""
                    end = text.find("]", index)
                    if end < 0:
                        return None
                    parts.append(int(text[index + 1:end]))
                    index = end + 1
                    continue
                token += char
                index += 1
            if token:
                parts.append(token)
        value = parsed
        for part in parts:
            if isinstance(part, int):
                if not isinstance(value, list) or not 0 <= part < len(value):
                    return None
                value = value[part]
            else:
                if not isinstance(value, dict) or part not in value:
                    return None
                value = value[part]
        return value

    def _json_access(self, document: object, path: object, unquote: bool) -> object:
        value = self._json_lookup(document, path)
        if value is None:
            return None
        if unquote:
            if isinstance(value, str):
                return value
            if isinstance(value, (dict, list)):
                return json.dumps(value, ensure_ascii=False)
            return value
        return json.dumps(value, ensure_ascii=False)

    def _sequence_value(self, name: str, operation: str) -> int:
        """Advance or read a sequence and remember its last value."""

        sequence = self.database.get_sequence(name)
        upper = operation.upper()
        if upper in {"NEXT", "NEXTVAL"}:
            value = sequence.next_value()
        elif upper in {"PREVIOUS", "CURRVAL", "CURRENT"}:
            value = sequence.current_value()
        else:
            raise errors.ProgrammingError(f"Operação de sequência não suportada: {operation}")
        self.last_sequence_value = value
        return value

    def _evaluate_stored_function(self, function: FunctionDef, values: Sequence[object]) -> object:
        """Bind arguments to a stored function and evaluate its scalar body."""

        try:
            function.validate_arity(len(values))
        except ValueError as error:
            raise errors.ProgrammingError(str(error), provider=self.dialect.name, code=None) from error
        bound: dict[str, object] = {}
        for index, parameter in enumerate(function.parameters):
            if index < len(values):
                bound[parameter.name] = values[index]
            elif getattr(parameter, "default_ast", None) is not None:
                bound[parameter.name] = self.evaluate(parameter.default_ast, Scope(()))
            elif parameter.default_sql:
                statement = parse(f"SELECT {parameter.default_sql}", self.dialect)
                if not isinstance(statement, ast.SelectStatement) or len(statement.items) != 1:
                    raise errors.ProgrammingError("Invalid stored function default expression")
                bound[parameter.name] = self.evaluate(statement.items[0].expr, Scope(()))
            else:
                raise errors.ParameterError(
                    errors.parameter_not_found(parameter.name),
                    provider=self.dialect.name,
                    code=None,
                )
        scope = ParameterScope(bound)
        body_ast = getattr(function, "body_ast", None)
        if body_ast is not None:
            return self.evaluate(body_ast, scope)
        body = function.body_sql.strip()
        if not body:
            raise errors.ProgrammingError("A stored function requires a scalar SQL body")
        statement = parse(body if body.upper().startswith("SELECT") else f"SELECT {body}", self.dialect)
        if not isinstance(statement, ast.SelectStatement) or len(statement.items) != 1:
            raise errors.ProgrammingError("A stored function requires one scalar SQL expression")
        return self.evaluate(statement.items[0].expr, scope)

    def _bind_parameter(self, expr: ast.ParameterRef) -> object:
        parameters = self.parameters
        if expr.positional:
            if isinstance(parameters, Mapping) or isinstance(parameters, (str, bytes, bytearray)):
                raise errors.ParameterError(
                    "Positional placeholders require a sequence",
                    provider=self.dialect.name,
                    code=None,
                )
            try:
                return parameters[expr.key]  # type: ignore[index]
            except (IndexError, KeyError, TypeError):
                raise errors.ParameterError(
                    errors.parameter_not_found(str(expr.key)),
                    provider=self.dialect.name,
                    code=None,
                ) from None
        if not isinstance(parameters, Mapping):
            raise errors.ParameterError(
                errors.parameter_not_found(str(expr.key)),
                provider=self.dialect.name,
                code=None,
            )
        key = str(expr.key)
        if key in parameters:
            return parameters[key]
        for candidate, value in parameters.items():
            if str(candidate).casefold() == key.casefold():
                return value
        raise errors.ParameterError(
            errors.parameter_not_found(key),
            provider=self.dialect.name,
            code=None,
        )

    def values_equal(self, left: object, right: object) -> bool:
        """Compare two values using the dialect collation rules."""

        if left is None or right is None:
            return left is None and right is None
        comparison = compare_values(
            left,
            right,
            case_insensitive=self.dialect.text_case_insensitive,
            implicit_numeric_string=self.dialect.implicit_numeric_string,
        )
        return comparison == 0

    def add_numbers(self, left: object, right: object) -> object:
        """Add two numeric values preserving integer and decimal types."""

        left_number = self._number(left)
        right_number = self._number(right)
        return left_number + right_number

    def _arithmetic(self, op: str, left: object, right: object) -> object:
        if op == "+" and isinstance(left, str) and isinstance(right, str):
            return left + right
        left_number = self._number(left)
        right_number = self._number(right)
        if isinstance(left_number, Decimal) or isinstance(right_number, Decimal):
            left_number = Decimal(left_number)
            right_number = Decimal(right_number)
        if op == "+":
            return left_number + right_number
        if op == "-":
            return left_number - right_number
        if op == "*":
            return left_number * right_number
        if op == "/":
            if right_number == 0:
                return None
            if isinstance(left_number, int) and isinstance(right_number, int):
                return Decimal(left_number) / Decimal(right_number)
            return left_number / right_number
        if op == "%":
            if right_number == 0:
                return None
            return left_number % right_number
        raise errors.ProgrammingError(f"Operador aritmético não suportado: {op}")

    @staticmethod
    def _number(value: object) -> int | float | Decimal:
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, (int, float, Decimal)):
            return value
        if isinstance(value, str):
            text = value.strip()
            try:
                return int(text)
            except ValueError:
                pass
            try:
                return Decimal(text)
            except Exception:
                pass
        raise errors.DataError(f"Valor não numérico: {value!r}", provider="generic", code=None)

    @staticmethod
    def _text(value: object) -> str:
        if value is None:
            return ""
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, datetime):
            return value.isoformat(sep=" ")
        if isinstance(value, (date, time)):
            return value.isoformat()
        return str(value)


def _contains_window(expr: ast.Expr) -> bool:
    if isinstance(expr, ast.WindowFunctionCall):
        return True
    if isinstance(expr, ast.FunctionCall):
        return any(_contains_window(argument) for argument in expr.args)
    if isinstance(expr, ast.BinaryOp):
        return _contains_window(expr.left) or _contains_window(expr.right)
    if isinstance(expr, ast.UnaryOp):
        return _contains_window(expr.operand)
    if isinstance(expr, ast.IsNull):
        return _contains_window(expr.operand)
    if isinstance(expr, ast.InList):
        return _contains_window(expr.operand) or any(_contains_window(item) for item in expr.items)
    if isinstance(expr, ast.InSubquery):
        return _contains_window(expr.operand)
    if isinstance(expr, ast.Like):
        return _contains_window(expr.operand) or _contains_window(expr.pattern) or (
            expr.escape is not None and _contains_window(expr.escape)
        )
    if isinstance(expr, ast.Between):
        return (
            _contains_window(expr.operand)
            or _contains_window(expr.low)
            or _contains_window(expr.high)
        )
    if isinstance(expr, ast.Case):
        return (
            (expr.operand is not None and _contains_window(expr.operand))
            or any(
                _contains_window(condition) or _contains_window(value)
                for condition, value in expr.branches
            )
            or (expr.default is not None and _contains_window(expr.default))
        )
    if isinstance(expr, ast.Cast):
        return _contains_window(expr.operand)
    return False


def _contains_aggregate(expr: ast.Expr) -> bool:
    if isinstance(expr, ast.FunctionCall):
        if _is_aggregate_name(expr.name):
            return True
        return any(_contains_aggregate(argument) for argument in expr.args)
    if isinstance(expr, ast.BinaryOp):
        return _contains_aggregate(expr.left) or _contains_aggregate(expr.right)
    if isinstance(expr, ast.UnaryOp):
        return _contains_aggregate(expr.operand)
    if isinstance(expr, ast.IsNull):
        return _contains_aggregate(expr.operand)
    if isinstance(expr, ast.InList):
        return _contains_aggregate(expr.operand) or any(_contains_aggregate(item) for item in expr.items)
    if isinstance(expr, ast.Like):
        return _contains_aggregate(expr.operand) or _contains_aggregate(expr.pattern) or (
            expr.escape is not None and _contains_aggregate(expr.escape)
        )
    if isinstance(expr, ast.Between):
        return (
            _contains_aggregate(expr.operand)
            or _contains_aggregate(expr.low)
            or _contains_aggregate(expr.high)
        )
    if isinstance(expr, ast.Case):
        return (
            (expr.operand is not None and _contains_aggregate(expr.operand))
            or any(
                _contains_aggregate(condition) or _contains_aggregate(value)
                for condition, value in expr.branches
            )
            or (expr.default is not None and _contains_aggregate(expr.default))
        )
    if isinstance(expr, ast.Cast):
        return _contains_aggregate(expr.operand)
    return False


def _expression_name(expr: ast.Expr) -> str:
    if isinstance(expr, ast.ColumnRef):
        return expr.name
    if isinstance(expr, ast.FunctionCall):
        return expr.name.lower()
    if isinstance(expr, ast.Literal):
        return str(expr.value) if expr.value is not None else "NULL"
    if isinstance(expr, ast.Cast):
        return "cast"
    return "column"


def _expression_info(expr: ast.Expr, name: str) -> ColumnInfo:
    if isinstance(expr, ast.ColumnRef):
        return ColumnInfo(name)
    if isinstance(expr, ast.Literal):
        return ColumnInfo(name, infer_db_type(expr.value))
    if isinstance(expr, ast.FunctionCall):
        upper = expr.name.upper()
        if upper in {"COUNT", "COUNT_BIG"}:
            return ColumnInfo(name, DbType.INT64)
        if upper in {"AVG", "SUM", "MIN", "MAX", "TOTAL"}:
            return ColumnInfo(name, DbType.DECIMAL)
        if upper in {"LOWER", "UPPER", "CONCAT", "SUBSTRING", "SUBSTR", "TRIM"}:
            return ColumnInfo(name, DbType.STRING, size=255)
        if upper in {"LENGTH", "LEN"}:
            return ColumnInfo(name, DbType.INT64)
    return ColumnInfo(name)


def _column_info(column: ColumnDef) -> ColumnInfo:
    return ColumnInfo(
        column.name,
        column.db_type,
        column.size,
        column.decimal_places,
        column.nullable,
    )


def _pragma_type_name(column: ColumnDef) -> str:
    """Return a SQLite-style declared type for PRAGMA table_info output."""

    db_type = column.db_type
    if db_type in {DbType.INT16, DbType.INT32}:
        return "INTEGER"
    if db_type in {DbType.INT64, DbType.UINT64}:
        return "BIGINT"
    if db_type is DbType.BOOLEAN:
        return "BOOLEAN"
    if db_type is DbType.DECIMAL:
        if column.size is not None and column.decimal_places is not None:
            return f"DECIMAL({column.size},{column.decimal_places})"
        return "DECIMAL"
    if db_type in {
        DbType.STRING,
        DbType.ANSI_STRING,
        DbType.STRING_FIXED_LENGTH,
        DbType.ANSI_STRING_FIXED_LENGTH,
    }:
        return f"VARCHAR({column.size})" if column.size else "TEXT"
    if db_type is DbType.BINARY:
        return "BLOB"
    if db_type is DbType.DATE:
        return "DATE"
    if db_type in {DbType.DATETIME, DbType.DATETIME2}:
        return "DATETIME"
    if db_type is DbType.TIME:
        return "TIME"
    if db_type is DbType.DOUBLE:
        return "DOUBLE"
    if db_type is DbType.SINGLE:
        return "REAL"
    return column.db_type.name.upper()


def _group_key(values: Sequence[object], case_insensitive: bool = True) -> tuple[object, ...]:
    return tuple(_value_key(value, case_insensitive) for value in values)


def _row_key(values: Sequence[object], case_insensitive: bool = True) -> tuple[object, ...]:
    return tuple(_value_key(value, case_insensitive) for value in values)


def _value_key(value: object, case_insensitive: bool = True) -> object:
    if value is None:
        return ("null",)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float, Decimal)):
        try:
            return ("number", Decimal(str(value)))
        except Exception:
            return ("number", str(value))
    if isinstance(value, (bytes, bytearray)):
        return ("bytes", bytes(value))
    text = str(value)
    return ("text", text.casefold() if case_insensitive else text)


def _set_union_rows(
    left: list[tuple[object, ...]],
    right: list[tuple[object, ...]],
    case_insensitive: bool,
) -> list[tuple[object, ...]]:
    seen: set[object] = set()
    combined: list[tuple[object, ...]] = []
    for row in [*left, *right]:
        key = _row_key(row, case_insensitive)
        if key in seen:
            continue
        seen.add(key)
        combined.append(row)
    return combined


def _set_intersect_rows(
    left: list[tuple[object, ...]],
    right: list[tuple[object, ...]],
    all_rows: bool,
    case_insensitive: bool,
) -> list[tuple[object, ...]]:
    counts: dict[object, int] = {}
    for row in right:
        key = _row_key(row, case_insensitive)
        counts[key] = counts.get(key, 0) + 1
    result: list[tuple[object, ...]] = []
    seen: set[object] = set()
    for row in left:
        key = _row_key(row, case_insensitive)
        if all_rows:
            if counts.get(key, 0) <= 0:
                continue
            counts[key] -= 1
            result.append(row)
            continue
        if counts.get(key, 0) > 0 and key not in seen:
            seen.add(key)
            result.append(row)
    return result


def _set_except_rows(
    left: list[tuple[object, ...]],
    right: list[tuple[object, ...]],
    all_rows: bool,
    case_insensitive: bool,
) -> list[tuple[object, ...]]:
    counts: dict[object, int] = {}
    for row in right:
        key = _row_key(row, case_insensitive)
        counts[key] = counts.get(key, 0) + 1
    result: list[tuple[object, ...]] = []
    seen: set[object] = set()
    for row in left:
        key = _row_key(row, case_insensitive)
        remaining = counts.get(key, 0)
        if all_rows:
            if remaining > 0:
                counts[key] = remaining - 1
                continue
            result.append(row)
            continue
        if remaining > 0 or key in seen:
            continue
        seen.add(key)
        result.append(row)
    return result


def _distinct_values(values: Sequence[object], case_insensitive: bool = True) -> list[object]:
    seen: set[object] = set()
    result: list[object] = []
    for value in values:
        key = _value_key(value, case_insensitive)
        if key in seen:
            continue
        seen.add(key)
        result.append(value)
    return result


def _ceil(value: object) -> object:
    if isinstance(value, int):
        return value
    if isinstance(value, Decimal):
        return value.to_integral_value(rounding="ROUND_CEILING")
    return math.ceil(value)


def _floor(value: object) -> object:
    if isinstance(value, int):
        return value
    if isinstance(value, Decimal):
        return value.to_integral_value(rounding="ROUND_FLOOR")
    return math.floor(value)


def _round(value: object, digits: int, name: str) -> object:
    truncate = name in {"TRUNC", "TRUNCATE"}
    if isinstance(value, int):
        if digits >= 0:
            return value
        factor = 10 ** (-digits)
        return int(value / factor) * factor
    if isinstance(value, Decimal):
        if truncate:
            return value.quantize(Decimal(1).scaleb(-digits), rounding="ROUND_DOWN")
        return value.quantize(Decimal(1).scaleb(-digits), rounding="ROUND_HALF_UP")
    quantum = Decimal(1).scaleb(-digits)
    return float(
        Decimal(str(value)).quantize(
            quantum, rounding="ROUND_DOWN" if truncate else "ROUND_HALF_UP"
        )
    )


def _extreme(executor: Executor, values: Sequence[object], *, greatest: bool) -> object:
    result = None
    for value in values:
        if value is None:
            return None
        if result is None:
            result = value
            continue
        comparison = compare_values(
            value,
            result,
            case_insensitive=executor.dialect.text_case_insensitive,
        )
        if comparison is not None and (
            (greatest and comparison > 0) or (not greatest and comparison < 0)
        ):
            result = value
    return result


__all__ = ["ColumnInfo", "Executor", "GroupScope", "ResultSet", "RowSource", "Scope"]
