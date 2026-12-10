"""Schema, table, column and sequence models for the native engine.

The model mirrors the state held by ``DbMock``, ``SchemaMock`` and
``TableMock`` in the C# implementation: rows are positional arrays, columns
keep their ordinal, and every mutation validates the same constraints.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from threading import RLock
from typing import TYPE_CHECKING, Any, Callable, Iterable, Iterator, Mapping, Sequence
from uuid import UUID
from zlib import crc32

from . import errors
from .db_types import (
    DbType,
    DECIMAL_TYPES,
    TEXT_TYPES,
    compare_values,
    convert_value,
    decimal_scale,
    parse_sql_type,
)

if TYPE_CHECKING:
    from .dialect import Dialect


_WRAPPERS = (('"', '"'), ("`", "`"), ("[", "]"))


def normalize_identifier(name: str) -> str:
    """Strip identifier wrappers and surrounding whitespace."""

    if not isinstance(name, str):
        raise TypeError("An SQL identifier must be a string")
    normalized = name.strip()
    while len(normalized) >= 2:
        first, last = normalized[0], normalized[-1]
        if not any(first == left and last == right for left, right in _WRAPPERS):
            break
        normalized = normalized[1:-1].strip()
    return normalized


def identifier_key(name: str) -> str:
    """Return the case-insensitive lookup key of one identifier."""

    return normalize_identifier(name).casefold()


def split_qualified_name(name: str) -> tuple[str, str]:
    """Split ``schema.table`` while preserving quoted dots."""

    parts: list[str] = []
    current: list[str] = []
    quote: str | None = None
    index = 0
    while index < len(name):
        char = name[index]
        if quote is None and char in ('"', "`", "["):
            quote = "]" if char == "[" else char
            current.append(char)
        elif quote is not None and char == quote:
            quote = None
            current.append(char)
        elif quote is None and char == ".":
            parts.append("".join(current))
            current = []
        else:
            current.append(char)
        index += 1
    parts.append("".join(current))
    stripped = [normalize_identifier(part) for part in parts if part.strip()]
    if not stripped:
        raise ValueError("An SQL object name must be nonempty")
    if len(stripped) == 1:
        return "", stripped[0]
    return stripped[-2], stripped[-1]


@dataclass(frozen=True)
class UniqueConstraint:
    """Describe a unique constraint over column ordinals."""

    name: str
    columns: tuple[int, ...]
    column_names: tuple[str, ...]


@dataclass(frozen=True)
class ForeignKeyDef:
    """Describe a foreign key owned by one table."""

    name: str
    columns: tuple[int, ...]
    column_names: tuple[str, ...]
    referenced_schema: str
    referenced_table: str
    referenced_columns: tuple[str, ...]
    on_delete: str = "NO ACTION"
    on_update: str = "NO ACTION"


@dataclass(frozen=True)
class CheckConstraint:
    """Describe a check constraint expression."""

    name: str
    expression: object


@dataclass(frozen=True)
class IndexDef:
    """Describe a table index and whether it enforces uniqueness."""

    name: str
    columns: tuple[int, ...]
    column_names: tuple[str, ...]
    unique: bool = False
    expressions: tuple[object, ...] = ()
    include_columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class ViewDef:
    """Describe a stored view definition."""

    name: str
    select: object
    columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class TriggerDef:
    """Describe a row-level trigger attached to one table."""

    name: str
    timing: str
    event: str
    table_name: str
    body_sql: str
    when: object | None = None


@dataclass(frozen=True)
class PartitionDef:
    """Describe one table partition and its routing rule."""

    name: str
    kind: str
    bound: object = None
    values: tuple[object, ...] = ()


class ColumnDef:
    """Describe one column and validate values assigned to it."""

    def __init__(
        self,
        table: "TableMock",
        name: str,
        ordinal: int,
        db_type: DbType,
        nullable: bool = True,
        size: int | None = None,
        decimal_places: int | None = None,
        identity: bool = False,
        default: object = None,
        computed: str | None = None,
        enum_values: Sequence[str] = (),
    ) -> None:
        normalized = normalize_identifier(name)
        if not normalized:
            raise ValueError("A column name must be nonempty")
        if db_type in TEXT_TYPES and (size is None or size <= 0):
            raise ValueError(errors.string_column_size_required())
        if db_type in DECIMAL_TYPES and decimal_places is None:
            raise ValueError(errors.decimal_places_required(db_type))
        enum_tuple = tuple(item.strip() for item in enum_values)
        enum_keys = {item.casefold() for item in enum_tuple}
        if len(enum_keys) != len(enum_tuple):
            raise ValueError(errors.duplicate_enum_items())

        self.table = table
        self.name = normalized
        self.ordinal = ordinal
        self.db_type = db_type
        self.nullable = nullable
        self.size = size
        self.decimal_places = decimal_places
        self.identity = identity
        self.default = default
        self.computed = computed
        self.enum_values = enum_tuple
        self._enum_keys = enum_keys

    def __repr__(self) -> str:
        return f"ColumnDef({self.name!r}, {self.db_type.name}, ordinal={self.ordinal})"

    @property
    def provider(self) -> str:
        """Return the provider name of the owning database."""

        return self.table.schema.database.provider

    def coerce(self, value: object) -> object:
        """Convert and validate a value against this column contract."""

        if value is None:
            if self.identity:
                raise self._error(
                    errors.NullViolationError,
                    errors.column_cannot_be_null(self.name),
                    errors.CODE_COLUMN_CANNOT_BE_NULL,
                )
            if not self.nullable:
                raise self._error(
                    errors.NullViolationError,
                    errors.column_cannot_be_null(self.name),
                    errors.CODE_COLUMN_CANNOT_BE_NULL,
                )
            return None

        if value is not None and self.enum_values:
            text = str(value)
            if text.casefold() not in self._enum_keys:
                raise self._error(
                    errors.DataTruncatedError,
                    f"Invalid enum value '{text}' for column '{self.name}'",
                    errors.CODE_INVALID_ENUM_OR_SET,
                )
            return next(
                item for item in self.enum_values if item.casefold() == text.casefold()
            )

        if (
            self.db_type in {DbType.DATETIME, DbType.DATETIME2}
            and isinstance(value, datetime)
            and value.tzinfo is not None
            and self.table.schema.database.provider in {"mysql", "mariadb"}
        ):
            value = value.replace(tzinfo=None)

        try:
            converted = convert_value(value, self.db_type)
        except (ValueError, TypeError, ArithmeticError) as error:
            raise self._error(
                errors.DataError,
                f"Valor inválido para a coluna '{self.name}': {value!r}",
                None,
            ) from error

        if converted is None:
            return self.coerce(None)

        if self.size is not None and self.db_type in TEXT_TYPES | {DbType.BINARY}:
            length = len(converted)  # type: ignore[arg-type]
            if length > self.size:
                raise self._error(
                    errors.DataTooLongError,
                    errors.data_too_long_for_column(self.name),
                    errors.CODE_DATA_TOO_LONG,
                )

        if self.decimal_places is not None and hasattr(converted, "as_tuple"):
            if decimal_scale(converted) > self.decimal_places:  # type: ignore[arg-type]
                raise self._error(
                    errors.DataTruncatedError,
                    errors.data_truncated_for_column(self.name),
                    errors.CODE_DATA_TRUNCATED,
                )

        return converted

    def _error(self, kind: type[errors.SqlMockError], message: str, code: int | None) -> errors.SqlMockError:
        return kind(message, provider=self.provider, code=code)


class TableMock:
    """Hold the rows and metadata of one table."""

    def __init__(self, schema: "SchemaMock", name: str) -> None:
        normalized = normalize_identifier(name)
        if not normalized:
            raise ValueError("A table name must be nonempty")
        self.schema = schema
        self.name = normalized
        self._columns: list[ColumnDef] = []
        self._columns_by_key: dict[str, ColumnDef] = {}
        self._rows: list[tuple[object, ...]] = []
        self.primary_key: tuple[ColumnDef, ...] = ()
        self.identity_column: ColumnDef | None = None
        self.next_identity = 1
        self.allow_identity_insert = False
        self.last_insert_id: int | None = None
        self.unique_constraints: list["UniqueConstraint"] = []
        self.foreign_keys: list["ForeignKeyDef"] = []
        self.check_constraints: list["CheckConstraint"] = []
        self.indexes: list["IndexDef"] = []
        self.triggers: list["TriggerDef"] = []
        self.check_validator: Callable[["TableMock", tuple[object, ...]], None] | None = None
        self.partition_clause: str | None = None
        self.partition_kind: str | None = None
        self.partition_column: ColumnDef | None = None
        self.partition_function: str | None = None
        self.partitions: list["PartitionDef"] = []
        self.partition_count = 0
        self._row_partitions: list[str | None] = []

    def __repr__(self) -> str:
        return f"TableMock({self.schema.name!r}, {self.name!r}, columns={len(self._columns)})"

    @property
    def database(self) -> "DatabaseMock":
        """Return the database that owns this table."""

        return self.schema.database

    @property
    def dialect(self) -> "Dialect":
        """Return the dialect of the owning database."""

        return self.schema.database.dialect

    @property
    def columns(self) -> tuple[ColumnDef, ...]:
        """Return columns in ordinal order."""

        return tuple(self._columns)

    @property
    def rows(self) -> tuple[tuple[object, ...], ...]:
        """Return a read-only view of the stored rows."""

        return tuple(self._rows)

    @property
    def row_count(self) -> int:
        """Return the number of stored rows."""

        return len(self._rows)

    @property
    def partition_names(self) -> tuple[str, ...]:
        """Return the configured partition names."""

        return tuple(partition.name for partition in self.partitions)

    def configure_partition(
        self,
        kind: str,
        column: str,
        partitions: Sequence["PartitionDef"],
        count: int = 0,
        function: str | None = None,
    ) -> None:
        """Configure range/list/hash routing metadata for this table."""

        self.partition_kind = kind.upper()
        self.partition_column = self.get_column(column)
        self.partition_function = None if function is None else function.upper()
        self.partitions = list(partitions)
        self.partition_count = count or len(self.partitions)
        if self.partition_kind == "HASH" and not self.partitions:
            self.partitions = [
                PartitionDef(f"p{index}", "HASH") for index in range(self.partition_count)
            ]

    def partition_value(self, value: object) -> object:
        """Apply the partition expression (for example ``YEAR(column)``) to a value."""

        function = self.partition_function
        if function is None or value is None:
            return value
        if function == "YEAR":
            if isinstance(value, (date, datetime)):
                return value.year
            if isinstance(value, int):
                return value
            text = str(value).strip()
            if len(text) >= 4 and text[:4].isdigit():
                return int(text[:4])
        if function == "MONTH":
            if isinstance(value, (date, datetime)):
                return value.month
            text = str(value).strip()
            if len(text) >= 7 and text[5:7].isdigit():
                return int(text[5:7])
        if function == "DAY":
            if isinstance(value, (date, datetime)):
                return value.day
            text = str(value).strip()
            if len(text) >= 10 and text[8:10].isdigit():
                return int(text[8:10])
        return value

    def _route_partition(
        self,
        row: Sequence[object],
        explicit: str | None = None,
    ) -> str | None:
        if self.partition_kind is None:
            if explicit is not None:
                raise errors.ProgrammingError(
                    f"A tabela '{self.name}' não possui partições"
                )
            return None
        if explicit is not None:
            partition = next(
                (item for item in self.partitions if identifier_key(item.name) == identifier_key(explicit)),
                None,
            )
            if partition is None:
                raise errors.ProgrammingError(f"Unknown partition '{explicit}'.")
            return partition.name
        column = self.partition_column
        if column is None:
            return None
        value = self.partition_value(row[column.ordinal])
        if self.partition_kind == "RANGE":
            for partition in self.partitions:
                if partition.bound is None:
                    return partition.name
                comparison = compare_values(
                    value,
                    partition.bound,
                    case_insensitive=self.dialect.text_case_insensitive,
                )
                if comparison is not None and comparison < 0:
                    return partition.name
            raise errors.ProgrammingError("INSERT row does not belong to any defined partition.")
        if self.partition_kind == "LIST":
            for partition in self.partitions:
                if any(self._values_equal(value, candidate) for candidate in partition.values):
                    return partition.name
            raise errors.ProgrammingError("INSERT row does not belong to any defined partition.")
        if self.partition_kind == "HASH":
            count = max(1, self.partition_count or len(self.partitions))
            index = crc32(str(value).encode("utf-8")) % count
            return self.partitions[index].name
        return None

    def row_partition(self, index: int) -> str | None:
        """Return the partition assigned to one row index."""

        return self._row_partitions[index] if index < len(self._row_partitions) else None

    def row_matches_partitions(self, index: int, names: Sequence[str]) -> bool:
        """Return whether a row belongs to one of the selected partitions."""

        if not names:
            return True
        partition = self.row_partition(index)
        return partition is not None and any(
            identifier_key(partition) == identifier_key(name) for name in names
        )

    def add_column(
        self,
        name: str,
        db_type: DbType | str,
        *,
        nullable: bool = True,
        size: int | None = None,
        decimal_places: int | None = None,
        identity: bool = False,
        default: object = None,
        computed: str | None = None,
        enum_values: Sequence[str] = (),
    ) -> ColumnDef:
        """Add a column, rejecting duplicates and invalid type metadata."""

        key = identifier_key(name)
        if key in self._columns_by_key:
            raise errors.ProgrammingError(
                errors.column_already_exists(normalize_identifier(name), self.name)
            )
        resolved = DbType(db_type) if isinstance(db_type, str) else db_type
        column = ColumnDef(
            self,
            name,
            len(self._columns),
            resolved,
            nullable=nullable,
            size=size,
            decimal_places=decimal_places,
            identity=identity,
            default=default,
            computed=computed,
            enum_values=enum_values,
        )
        if identity:
            if self.identity_column is not None:
                raise errors.ProgrammingError(
                    f"A tabela '{self.name}' já possui uma coluna identity"
                )
            self.identity_column = column
        if self._rows:
            if not nullable and default is None:
                raise errors.ProgrammingError(
                    f"A coluna '{column.name}' exige um default para preencher as linhas existentes"
                )
            fill = column.default
            self._rows = [(*row, fill) for row in self._rows]
        self._columns.append(column)
        self._columns_by_key[key] = column
        return column

    def drop_column(self, name: str) -> None:
        """Remove one column and its values from every row."""

        column = self.get_column(name)
        if any(item is column for item in self.primary_key):
            raise errors.ProgrammingError(
                f"A coluna '{column.name}' participa da chave primária"
            )
        if any(column.ordinal in constraint.columns for constraint in self.unique_constraints):
            raise errors.ProgrammingError(
                f"A coluna '{column.name}' participa de uma constraint UNIQUE"
            )
        if any(column.ordinal in constraint.columns for constraint in self.foreign_keys):
            raise errors.ProgrammingError(
                f"A coluna '{column.name}' participa de uma chave estrangeira"
            )
        del self._columns_by_key[identifier_key(column.name)]
        self._columns.remove(column)
        for index, item in enumerate(self._columns):
            item.ordinal = index
        self._rows = [
            tuple(value for position, value in enumerate(row) if position != column.ordinal)
            for row in self._rows
        ]
        if self.identity_column is column:
            self.identity_column = None
        if self.partition_column is column:
            self.partition_column = None
            self.partition_kind = None
            self.partitions = []
            self._row_partitions = [None for _ in self._rows]

    def rename_column(self, old_name: str, new_name: str) -> None:
        """Rename one column and keep lookups consistent."""

        column = self.get_column(old_name)
        normalized = normalize_identifier(new_name)
        if identifier_key(normalized) in self._columns_by_key:
            raise errors.ProgrammingError(
                errors.column_already_exists(normalized, self.name)
            )
        del self._columns_by_key[identifier_key(column.name)]
        column.name = normalized
        self._columns_by_key[identifier_key(normalized)] = column


    def add_column_sql(
        self,
        name: str,
        sql_type: str,
        *,
        nullable: bool = True,
        identity: bool = False,
        default: object = None,
        enum_values: Sequence[str] = (),
        raw_args: str | None = None,
    ) -> ColumnDef:
        """Add a column from a SQL type name and optional type arguments."""

        if raw_args is None and "(" in sql_type and sql_type.rstrip().endswith(")"):
            type_name, _, arguments = sql_type.partition("(")
            sql_type = type_name.strip()
            raw_args = arguments.rstrip()[:-1]
        db_type, size, decimal_places = parse_sql_type(sql_type, raw_args)
        return self.add_column(
            name,
            db_type,
            nullable=nullable,
            size=size,
            decimal_places=decimal_places,
            identity=identity,
            default=default,
            enum_values=enum_values,
        )

    def get_column(self, name: str) -> ColumnDef:
        """Resolve a column by name or raise ``UnknownColumnError``."""

        column = self._columns_by_key.get(identifier_key(name))
        if column is None:
            raise self._error(
                errors.UnknownColumnError,
                errors.unknown_column(normalize_identifier(name)),
                errors.CODE_UNKNOWN_COLUMN,
            )
        return column

    def try_get_column(self, name: str) -> ColumnDef | None:
        """Resolve a column by name, returning ``None`` when absent."""

        return self._columns_by_key.get(identifier_key(name))

    def set_primary_key(self, names: Sequence[str]) -> None:
        """Define the primary key and ensure its columns exist."""

        columns = tuple(self.get_column(name) for name in names)
        if not columns:
            self.primary_key = ()
            return
        if len({column.ordinal for column in columns}) != len(columns):
            raise errors.ProgrammingError("A chave primária possui colunas duplicadas")
        self.primary_key = columns
        for column in columns:
            if column.nullable:
                column.nullable = False

    def add_unique(
        self,
        columns: Sequence[str],
        *,
        name: str | None = None,
    ) -> "UniqueConstraint":
        """Register a unique constraint over the supplied columns."""

        resolved = tuple(self.get_column(column) for column in columns)
        if not resolved:
            raise errors.ProgrammingError("A unique constraint requires at least one column")
        constraint = UniqueConstraint(
            name or f"UQ_{self.name}_{'_'.join(column.name for column in resolved)}",
            tuple(column.ordinal for column in resolved),
            tuple(column.name for column in resolved),
        )
        for index, row in enumerate(self._rows):
            values = tuple(row[ordinal] for ordinal in constraint.columns)
            if any(value is None for value in values):
                continue
            for other in self._rows[index + 1:]:
                other_values = tuple(other[ordinal] for ordinal in constraint.columns)
                if all(
                    self._values_equal(left, right)
                    for left, right in zip(values, other_values)
                ):
                    raise self._error(
                        errors.DuplicateKeyError,
                        errors.duplicate_key(
                            values[0] if len(values) == 1 else values,
                            constraint.name,
                        ),
                        errors.CODE_DUPLICATE_KEY,
                    )
        self.unique_constraints.append(constraint)
        return constraint

    def add_foreign_key(
        self,
        columns: Sequence[str],
        referenced_table: str,
        referenced_columns: Sequence[str],
        *,
        name: str | None = None,
        referenced_schema: str | None = None,
        on_delete: str = "NO ACTION",
        on_update: str = "NO ACTION",
    ) -> "ForeignKeyDef":
        """Register a foreign key owned by this table."""

        resolved = tuple(self.get_column(column) for column in columns)
        targets = tuple(normalize_identifier(column) for column in referenced_columns)
        if not resolved:
            raise errors.ProgrammingError("A foreign key requires at least one column")
        if len(resolved) != len(targets):
            raise errors.ProgrammingError(
                "A foreign key requires the same number of child and parent columns"
            )
        constraint = ForeignKeyDef(
            name or f"FK_{self.name}_{'_'.join(column.name for column in resolved)}",
            tuple(column.ordinal for column in resolved),
            tuple(column.name for column in resolved),
            normalize_identifier(referenced_schema or self.schema.name),
            normalize_identifier(referenced_table),
            targets,
            on_delete.upper(),
            on_update.upper(),
        )
        self.foreign_keys.append(constraint)
        return constraint

    def add_check(self, expression: object, *, name: str | None = None) -> "CheckConstraint":
        """Register a check constraint expression evaluated by the executor."""

        constraint = CheckConstraint(name or f"CK_{self.name}_{len(self.check_constraints) + 1}", expression)
        self.check_constraints.append(constraint)
        return constraint

    def add_index(
        self,
        name: str,
        columns: Sequence[str],
        *,
        unique: bool = False,
        expressions: Sequence[object] = (),
        include_columns: Sequence[str] = (),
    ) -> IndexDef:
        """Register an index; unique indexes also enforce uniqueness."""

        resolved = tuple(self.get_column(column) for column in columns)
        if len({column.ordinal for column in resolved}) != len(resolved):
            raise self.database.error(
                errors.ProgrammingError,
                "An index cannot contain duplicate key columns.",
                None,
            )
        included = tuple(self.get_column(column) for column in include_columns)
        if len({column.ordinal for column in included}) != len(included):
            raise self.database.error(
                errors.ProgrammingError,
                "An index cannot contain duplicate include columns.",
                None,
            )
        if {column.ordinal for column in resolved} & {
            column.ordinal for column in included
        }:
            raise self.database.error(
                errors.ProgrammingError,
                "Include columns cannot overlap key columns.",
                None,
            )
        normalized = normalize_identifier(name)
        if any(index.name.casefold() == normalized.casefold() for index in self.indexes):
            raise self.database.error(
                errors.ProgrammingError,
                f"O índice '{normalized}' já existe.",
                None,
            )
        index = IndexDef(
            normalized,
            tuple(column.ordinal for column in resolved),
            tuple(column.name for column in resolved),
            unique,
            tuple(expressions),
            tuple(column.name for column in included),
        )
        self.indexes.append(index)
        if unique and resolved:
            self.add_unique(columns, name=normalized)
        return index

    def drop_index(self, name: str, *, if_exists: bool = False) -> None:
        """Remove an index by name."""

        key = identifier_key(name)
        for index, definition in enumerate(self.indexes):
            if identifier_key(definition.name) == key:
                del self.indexes[index]
                if definition.unique:
                    self.unique_constraints = [
                        constraint
                        for constraint in self.unique_constraints
                        if identifier_key(constraint.name) != key
                    ]
                return
        if if_exists:
            return
        raise self.database.error(
            errors.ProgrammingError,
            f"O índice '{normalize_identifier(name)}' não existe.",
            None,
        )

    def try_get_index(self, name: str) -> IndexDef | None:
        """Resolve an index by name, returning ``None`` when absent."""

        key = identifier_key(name)
        return next(
            (index for index in self.indexes if identifier_key(index.name) == key),
            None,
        )

    def add_trigger(
        self,
        name: str,
        timing: str,
        event: str,
        body_sql: str,
        *,
        when: object | None = None,
        if_not_exists: bool = False,
        or_replace: bool = False,
    ) -> TriggerDef:
        """Attach a trigger definition to this table."""

        normalized = normalize_identifier(name)
        key = identifier_key(normalized)
        existing = self.try_get_trigger(normalized)
        if existing is not None:
            if if_not_exists:
                return existing
            if not or_replace:
                raise self.database.error(
                    errors.ProgrammingError,
                    f"O trigger '{normalized}' já existe.",
                    None,
                )
            self.triggers.remove(existing)
        trigger = TriggerDef(
            normalized,
            timing.upper(),
            event.upper(),
            self.name,
            body_sql,
            when,
        )
        self.triggers.append(trigger)
        return trigger

    def try_get_trigger(self, name: str) -> TriggerDef | None:
        """Resolve a trigger by name, returning ``None`` when absent."""

        key = identifier_key(name)
        return next(
            (trigger for trigger in self.triggers if identifier_key(trigger.name) == key),
            None,
        )

    def drop_trigger(self, name: str, *, if_exists: bool = False) -> None:
        """Remove a trigger by name."""

        key = identifier_key(name)
        for index, trigger in enumerate(self.triggers):
            if identifier_key(trigger.name) == key:
                del self.triggers[index]
                return
        if if_exists:
            return
        raise self.database.error(
            errors.ProgrammingError,
            f"O trigger '{normalize_identifier(name)}' não existe.",
            None,
        )

    def insert(
        self,
        values: Sequence[object] | Mapping[str, object],
        columns: Sequence[str] | None = None,
        *,
        partition: str | None = None,
    ) -> int:
        """Insert one row and return its index.

        Values are validated in column order. When ``columns`` is omitted the
        identity column is skipped if the value count matches the non-identity
        columns, matching the C# insert strategy.
        """

        provided: dict[int, object] = {}
        explicit_columns: set[int] = set()
        if isinstance(values, Mapping):
            for name, value in values.items():
                column = self.get_column(name)
                provided[column.ordinal] = value
                explicit_columns.add(column.ordinal)
        else:
            raw = list(values)
            if columns:
                targets = [self.get_column(name) for name in columns]
                if len(raw) != len(targets):
                    raise errors.ProgrammingError(
                        f"Column count ({len(targets)}) does not match value count ({len(raw)})."
                    )
            else:
                targets = self._implicit_insert_targets(len(raw))
            for column, value in zip(targets, raw):
                provided[column.ordinal] = value
                explicit_columns.add(column.ordinal)

        row: list[object] = [None] * len(self._columns)
        last_insert_id: int | None = None
        for column in self._columns:
            if column.ordinal in provided:
                raw_value = provided[column.ordinal]
            else:
                raw_value = None

            if column.identity:
                if self.allow_identity_insert and column.ordinal in explicit_columns and raw_value is not None:
                    row[column.ordinal] = column.coerce(raw_value)
                    self._bump_identity(row[column.ordinal])
                else:
                    row[column.ordinal] = self.next_identity
                    self.next_identity += 1
                last_insert_id = int(row[column.ordinal])  # type: ignore[arg-type]
                continue

            if column.ordinal not in explicit_columns and raw_value is None:
                if column.default is not None:
                    raw_value = column.default
            row[column.ordinal] = column.coerce(raw_value)

        self._validate_primary_key(row)
        self._validate_row_constraints(row)
        assigned_partition = self._route_partition(row, partition)
        self._rows.append(tuple(row))
        self._row_partitions.append(assigned_partition)
        self.last_insert_id = last_insert_id
        return len(self._rows) - 1

    def _implicit_insert_targets(self, value_count: int) -> list[ColumnDef]:
        all_columns = list(self._columns)
        non_identity = [column for column in all_columns if not column.identity]
        if value_count == len(all_columns):
            return all_columns
        if value_count == len(non_identity):
            return non_identity
        if value_count < len(all_columns):
            return all_columns
        raise errors.ProgrammingError(
            f"Column count ({len(all_columns)}) does not match value count ({value_count})."
        )

    def _bump_identity(self, value: object) -> None:
        if isinstance(value, bool) or not isinstance(value, int):
            return
        if value >= self.next_identity:
            self.next_identity = value + 1

    def _validate_primary_key(self, row: Sequence[object]) -> None:
        if not self.primary_key:
            return
        key_values = tuple(row[column.ordinal] for column in self.primary_key)
        if any(value is None for value in key_values):
            missing = next(
                column.name for column in self.primary_key if row[column.ordinal] is None
            )
            raise self._error(
                errors.NullViolationError,
                errors.column_cannot_be_null(missing),
                errors.CODE_COLUMN_CANNOT_BE_NULL,
            )
        for index, existing in enumerate(self._rows):
            existing_key = tuple(existing[column.ordinal] for column in self.primary_key)
            if existing_key == key_values:
                key_name = ", ".join(column.name for column in self.primary_key)
                raise self._error(
                    errors.DuplicateKeyError,
                    errors.duplicate_key(key_values[0] if len(key_values) == 1 else key_values, key_name),
                    errors.CODE_DUPLICATE_KEY,
                )

    def seed(self, columns: Sequence[str], rows: Iterable[Sequence[object]]) -> None:
        """Insert several rows using the same validation as regular inserts."""

        for row in rows:
            self.insert(row, columns)

    def update_row(self, index: int, assignments: Mapping[str, object]) -> None:
        """Update one row in place, validating every assigned column."""

        row = list(self._rows[index])
        for name, value in assignments.items():
            column = self.get_column(name)
            row[column.ordinal] = column.coerce(value)
        self._validate_primary_key_at(row, index)
        self._validate_row_constraints(row, ignore_index=index)
        if self.partition_kind is not None:
            self._row_partitions[index] = self._route_partition(row)
        self._rows[index] = tuple(row)

    def _validate_primary_key_at(self, row: Sequence[object], index: int) -> None:
        if not self.primary_key:
            return
        key_values = tuple(row[column.ordinal] for column in self.primary_key)
        if any(value is None for value in key_values):
            missing = next(
                column.name for column in self.primary_key if row[column.ordinal] is None
            )
            raise self._error(
                errors.NullViolationError,
                errors.column_cannot_be_null(missing),
                errors.CODE_COLUMN_CANNOT_BE_NULL,
            )
        for other_index, existing in enumerate(self._rows):
            if other_index == index:
                continue
            existing_key = tuple(existing[column.ordinal] for column in self.primary_key)
            if existing_key == key_values:
                key_name = ", ".join(column.name for column in self.primary_key)
                raise self._error(
                    errors.DuplicateKeyError,
                    errors.duplicate_key(key_values[0] if len(key_values) == 1 else key_values, key_name),
                    errors.CODE_DUPLICATE_KEY,
                )

    def _validate_row_constraints(
        self,
        row: Sequence[object],
        *,
        ignore_index: int | None = None,
    ) -> None:
        self._validate_unique(row, ignore_index=ignore_index)
        self._validate_foreign_keys(row)
        if self.check_constraints:
            if self.check_validator is None:
                raise errors.InternalError(
                    f"A tabela '{self.name}' possui CHECK constraints sem validador.",
                    provider=self.database.provider,
                    code=None,
                )
            self.check_validator(self, tuple(row))

    def _validate_unique(
        self,
        row: Sequence[object],
        *,
        ignore_index: int | None = None,
    ) -> None:
        for constraint in self.unique_constraints:
            values = tuple(row[ordinal] for ordinal in constraint.columns)
            if any(value is None for value in values):
                continue
            for other_index, existing in enumerate(self._rows):
                if other_index == ignore_index:
                    continue
                other = tuple(existing[ordinal] for ordinal in constraint.columns)
                if all(
                    self._values_equal(left, right) for left, right in zip(values, other)
                ):
                    raise self._error(
                        errors.DuplicateKeyError,
                        errors.duplicate_key(
                            values[0] if len(values) == 1 else values,
                            constraint.name,
                        ),
                        errors.CODE_DUPLICATE_KEY,
                    )

    def _validate_foreign_keys(self, row: Sequence[object]) -> None:
        database = self.database
        for constraint in self.foreign_keys:
            values = tuple(row[ordinal] for ordinal in constraint.columns)
            if any(value is None for value in values):
                continue
            parent = database.get_table(
                constraint.referenced_table,
                schema=constraint.referenced_schema,
            )
            parent_columns = [parent.get_column(name) for name in constraint.referenced_columns]
            found = False
            for candidate in parent.rows:
                parent_values = tuple(candidate[column.ordinal] for column in parent_columns)
                if all(
                    self._values_equal(left, right)
                    for left, right in zip(values, parent_values)
                ):
                    found = True
                    break
            if not found:
                raise self._error(
                    errors.ForeignKeyViolationError,
                    errors.foreign_key_fails(
                        ", ".join(constraint.column_names),
                        constraint.referenced_table,
                    ),
                    errors.CODE_FOREIGN_KEY_FAILS,
                )

    def _values_equal(self, left: object, right: object) -> bool:
        if left is None or right is None:
            return left is None and right is None
        from .db_types import compare_values

        comparison = compare_values(
            left,
            right,
            case_insensitive=self.dialect.text_case_insensitive,
            implicit_numeric_string=self.dialect.implicit_numeric_string,
        )
        return comparison == 0

    def delete_row(self, index: int) -> None:
        """Remove one row by index."""

        del self._rows[index]
        if index < len(self._row_partitions):
            del self._row_partitions[index]

    def snapshot(self) -> tuple[tuple[tuple[object, ...], ...], tuple[str | None, ...], int, tuple[TriggerDef, ...]]:
        """Capture rows, partitions, identity and triggers for rollback."""

        return (
            tuple(self._rows),
            tuple(self._row_partitions),
            self.next_identity,
            tuple(self.triggers),
        )

    def restore(self, snapshot: tuple[tuple[tuple[object, ...], ...], tuple[str | None, ...], int, tuple[TriggerDef, ...]]) -> None:
        """Restore rows, partitions, identity and triggers captured by ``snapshot``."""

        rows, partitions, next_identity, triggers = snapshot
        self._rows = list(rows)
        self._row_partitions = list(partitions)
        self.next_identity = next_identity
        self.triggers = list(triggers)

    def _error(self, kind: type[errors.SqlMockError], message: str, code: int | None) -> errors.SqlMockError:
        return kind(message, provider=self.database.provider, code=code)


class SchemaMock:
    """Hold the tables of one schema."""

    def __init__(self, database: "DatabaseMock", name: str) -> None:
        normalized = normalize_identifier(name)
        if not normalized:
            raise ValueError("A schema name must be nonempty")
        self.database = database
        self.name = normalized
        self._tables: dict[str, TableMock] = {}
        self._views: dict[str, ViewDef] = {}

    def __repr__(self) -> str:
        return f"SchemaMock({self.name!r}, tables={len(self._tables)})"

    @property
    def tables(self) -> tuple[TableMock, ...]:
        """Return tables in insertion order."""

        return tuple(self._tables.values())

    @property
    def views(self) -> tuple[ViewDef, ...]:
        """Return views in insertion order."""

        return tuple(self._views.values())

    def add_view(
        self,
        name: str,
        select: object,
        *,
        columns: Sequence[str] = (),
        or_replace: bool = False,
        if_not_exists: bool = False,
    ) -> ViewDef:
        """Store a view definition."""

        key = identifier_key(name)
        existing = self._views.get(key)
        if existing is not None:
            if if_not_exists:
                return existing
            if not or_replace:
                raise self.database.error(
                    errors.ProgrammingError,
                    f"A view '{normalize_identifier(name)}' já existe.",
                    None,
                )
        view = ViewDef(
            normalize_identifier(name),
            select,
            tuple(normalize_identifier(column) for column in columns),
        )
        self._views[key] = view
        return view

    def get_view(self, name: str) -> ViewDef:
        """Resolve a view by name or raise ``TableNotFoundError``."""

        view = self._views.get(identifier_key(name))
        if view is None:
            raise self.database.error(
                errors.TableNotFoundError,
                f"A view '{normalize_identifier(name)}' não existe.",
                None,
            )
        return view

    def try_get_view(self, name: str) -> ViewDef | None:
        """Resolve a view by name, returning ``None`` when absent."""

        return self._views.get(identifier_key(name))

    def drop_view(self, name: str, *, if_exists: bool = False) -> None:
        """Remove a view definition."""

        key = identifier_key(name)
        if key not in self._views:
            if if_exists:
                return
            raise self.database.error(
                errors.TableNotFoundError,
                f"A view '{normalize_identifier(name)}' não existe.",
                None,
            )
        del self._views[key]

    def add_table(self, name: str, *, if_not_exists: bool = False) -> TableMock:
        """Create a table or return the existing one with ``IF NOT EXISTS``."""

        key = identifier_key(name)
        existing = self._tables.get(key)
        if existing is not None:
            if if_not_exists:
                return existing
            raise self.database.error(
                errors.ProgrammingError,
                errors.table_already_exists(normalize_identifier(name)),
                None,
            )
        table = TableMock(self, name)
        self._tables[key] = table
        return table

    def get_table(self, name: str) -> TableMock:
        """Resolve a table by name or raise ``TableNotFoundError``."""

        table = self._tables.get(identifier_key(name))
        if table is None:
            raise self.database.error(
                errors.TableNotFoundError,
                errors.table_does_not_exist(normalize_identifier(name)),
                None,
            )
        return table

    def try_get_table(self, name: str) -> TableMock | None:
        """Resolve a table by name, returning ``None`` when absent."""

        return self._tables.get(identifier_key(name))

    def drop_table(self, name: str, *, if_exists: bool = False) -> None:
        """Remove a table, optionally ignoring a missing name."""

        key = identifier_key(name)
        if key not in self._tables:
            if if_exists:
                return
            raise self.database.error(
                errors.TableNotFoundError,
                errors.table_does_not_exist(normalize_identifier(name)),
                None,
            )
        del self._tables[key]

    def rename_table(self, old_name: str, new_name: str) -> TableMock:
        """Rename a table while preserving its rows and constraints."""

        table = self.get_table(old_name)
        normalized = normalize_identifier(new_name)
        target_key = identifier_key(normalized)
        if target_key in self._tables:
            raise self.database.error(
                errors.ProgrammingError,
                errors.table_already_exists(normalized),
                None,
            )
        del self._tables[identifier_key(table.name)]
        table.name = normalized
        self._tables[target_key] = table
        return table

    def snapshot(self) -> dict[str, tuple[tuple[tuple[object, ...], ...], int]]:
        """Capture the rows of every table for rollback."""

        return {key: table.snapshot() for key, table in self._tables.items()}

    def restore(self, snapshot: Mapping[str, tuple[tuple[tuple[object, ...], ...], int]]) -> None:
        """Restore every table present in ``snapshot``."""

        for key, state in snapshot.items():
            table = self._tables.get(key)
            if table is not None:
                table.restore(state)


@dataclass
class SequenceDef:
    """Describe a sequence shared by the database sessions."""

    name: str
    start: int = 1
    increment: int = 1
    current: int | None = None
    is_called: bool = False
    owned_by: str | None = None

    def __post_init__(self) -> None:
        if not normalize_identifier(self.name):
            raise ValueError("A sequence name must be nonempty")
        if type(self.start) is not int or type(self.increment) is not int or self.increment == 0:
            raise ValueError("Sequence start and nonzero increment must be integers")

    def next_value(self) -> int:
        """Advance and return the next sequence value."""

        if not self.is_called:
            if self.current is None:
                self.current = self.start
            self.is_called = True
            return self.current
        self.current = (self.current or 0) + self.increment
        return self.current

    def current_value(self) -> int:
        """Return the last value produced by ``next_value``."""

        if not self.is_called:
            raise errors.ProgrammingError(
                f"currval of sequence \"{self.name}\" is not yet defined in this session"
            )
        return int(self.current or 0)

    def set_value(self, value: int, is_called: bool = True) -> int:
        """Set the sequence state and return the supplied value."""

        self.current = value
        self.is_called = is_called
        return value


class DatabaseMock:
    """Hold the schemas, tables and sequences shared by connections."""

    def __init__(self, provider: str = "sqlite", version: str | int | None = None, dialect: "Dialect | None" = None, locale: str = "pt") -> None:
        from .dialect import get_dialect

        self.provider = provider
        self.dialect = dialect or get_dialect(provider, version)
        self.version = self.dialect.version
        self.locale = locale
        self.lock = RLock()
        self._schemas: dict[str, SchemaMock] = {}
        self._sequences: dict[str, SequenceDef] = {}
        self._procedures: dict[str, object] = {}
        self._functions: dict[str, object] = {}
        self._create_schema(self.dialect.default_schema)
        self.global_temp_schema = SchemaMock(self, "global_temp")

    def __repr__(self) -> str:
        return f"DatabaseMock({self.provider!r}, {self.version!r}, schemas={len(self._schemas)})"

    @property
    def schemas(self) -> tuple[SchemaMock, ...]:
        """Return schemas in insertion order."""

        return tuple(self._schemas.values())

    @property
    def sequences(self) -> tuple[SequenceDef, ...]:
        """Return registered sequences in insertion order."""

        return tuple(self._sequences.values())

    def error(self, kind: type[errors.SqlMockError], message: str, code: int | None) -> errors.SqlMockError:
        """Create a provider-aware error."""

        return kind(message, provider=self.provider, code=code)

    def create_schema(self, name: str, *, if_not_exists: bool = False) -> SchemaMock:
        """Create a schema or return the existing one with ``IF NOT EXISTS``."""

        key = identifier_key(name)
        existing = self._schemas.get(key)
        if existing is not None:
            if if_not_exists:
                return existing
            raise self.error(
                errors.ProgrammingError,
                f"O schema '{normalize_identifier(name)}' já existe.",
                None,
            )
        return self._create_schema(name)

    def _create_schema(self, name: str) -> SchemaMock:
        schema = SchemaMock(self, name)
        self._schemas[identifier_key(name)] = schema
        return schema

    def get_schema(self, name: str | None = None) -> SchemaMock:
        """Resolve a schema by name, defaulting to the provider schema."""

        key = identifier_key(name) if name else identifier_key(self.dialect.default_schema)
        if key not in self._schemas:
            for alias in self.dialect.schema_aliases:
                if key == identifier_key(alias):
                    default_key = identifier_key(self.dialect.default_schema)
                    if default_key in self._schemas:
                        key = default_key
                    break
        schema = self._schemas.get(key)
        if schema is None:
            raise self.error(
                errors.TableNotFoundError,
                f"O schema '{normalize_identifier(name or self.dialect.default_schema)}' não existe.",
                None,
            )
        return schema

    def try_get_schema(self, name: str) -> SchemaMock | None:
        """Resolve a schema by name, returning ``None`` when absent."""

        return self._schemas.get(identifier_key(name))

    def add_table(self, name: str, *, schema: str | None = None, if_not_exists: bool = False) -> TableMock:
        """Create a table in the requested or default schema."""

        return self.get_schema(schema).add_table(name, if_not_exists=if_not_exists)

    def get_table(self, name: str, *, schema: str | None = None) -> TableMock:
        """Resolve a table, searching the default schema first."""

        if schema is not None:
            return self.get_schema(schema).get_table(name)
        default = self.get_schema(None).try_get_table(name)
        if default is not None:
            return default
        matches = [
            table
            for candidate in self._schemas.values()
            if (table := candidate.try_get_table(name)) is not None
        ]
        if not matches:
            raise self.error(
                errors.TableNotFoundError,
                errors.table_does_not_exist(normalize_identifier(name)),
                None,
            )
        if len(matches) > 1:
            raise self.error(
                errors.ProgrammingError,
                f"A tabela '{normalize_identifier(name)}' existe em mais de um schema.",
                None,
            )
        return matches[0]

    def try_get_table(self, name: str, *, schema: str | None = None) -> TableMock | None:
        """Resolve a table, returning ``None`` when absent."""

        try:
            return self.get_table(name, schema=schema)
        except errors.TableNotFoundError:
            return None

    def get_view(self, name: str, *, schema: str | None = None) -> ViewDef:
        """Resolve a view in the requested or default schema."""

        if schema is not None:
            return self.get_schema(schema).get_view(name)
        default = self.get_schema(None).try_get_view(name)
        if default is not None:
            return default
        matches = [
            view
            for candidate in self._schemas.values()
            if (view := candidate.try_get_view(name)) is not None
        ]
        if not matches:
            raise self.error(
                errors.TableNotFoundError,
                f"A view '{normalize_identifier(name)}' não existe.",
                None,
            )
        return matches[0]

    def try_get_view(self, name: str, *, schema: str | None = None) -> ViewDef | None:
        """Resolve a view, returning ``None`` when absent."""

        try:
            return self.get_view(name, schema=schema)
        except errors.TableNotFoundError:
            return None

    def drop_table(self, name: str, *, schema: str | None = None, if_exists: bool = False) -> None:
        """Remove a table from the requested schema."""

        self.get_schema(schema).drop_table(name, if_exists=if_exists)

    def add_sequence(self, name: str, *, start: int = 1, increment: int = 1, if_not_exists: bool = False, owned_by: str | None = None) -> SequenceDef:
        """Register a sequence shared by the database connections."""

        key = ".".join(identifier_key(part) for part in split_qualified_name(name) if part)
        existing = self._sequences.get(key)
        if existing is not None:
            if if_not_exists:
                return existing
            raise self.error(
                errors.ProgrammingError,
                f"A sequence '{normalize_identifier(name)}' já existe.",
                None,
            )
        sequence = SequenceDef(normalize_identifier(name), start=start, increment=increment, owned_by=owned_by)
        self._sequences[key] = sequence
        return sequence

    def get_sequence(self, name: str) -> SequenceDef:
        """Resolve a sequence by name."""

        schema, table = split_qualified_name(name)
        candidates = [table] if not schema else [f"{schema}.{table}", table]
        for candidate in candidates:
            sequence = self._sequences.get(identifier_key(candidate))
            if sequence is not None:
                return sequence
        raise self.error(
            errors.TableNotFoundError,
            f"A sequence '{normalize_identifier(name)}' não existe.",
            None,
        )

    def try_get_sequence(self, name: str) -> SequenceDef | None:
        """Resolve a sequence by name, returning ``None`` when absent."""

        try:
            return self.get_sequence(name)
        except errors.TableNotFoundError:
            return None

    def drop_sequence(self, name: str, *, if_exists: bool = False) -> None:
        """Remove a registered sequence."""

        schema, table = split_qualified_name(name)
        keys = [identifier_key(name)]
        if schema:
            keys.append(identifier_key(f"{schema}.{table}"))
        for key in keys:
            if key in self._sequences:
                del self._sequences[key]
                return
        if if_exists:
            return
        raise self.error(
            errors.TableNotFoundError,
            f"A sequence '{normalize_identifier(name)}' não existe.",
            None,
        )

    def alter_sequence(
        self,
        name: str,
        *,
        restart: int | None = None,
        increment: int | None = None,
        owned_by: str | None = None,
    ) -> SequenceDef:
        """Change the restart point or increment of a sequence."""

        sequence = self.get_sequence(name)
        if owned_by is not None:
            sequence.owned_by = owned_by or None
        if restart is not None:
            sequence.start = restart
            sequence.current = restart
            sequence.is_called = False
        if increment is not None:
            if increment == 0:
                raise errors.ProgrammingError("Sequence increment cannot be zero")
            sequence.increment = increment
        return sequence

    def add_procedure(self, definition: object) -> object:
        """Register a procedure signature or callback by name."""

        name = getattr(definition, "name", None)
        if not name:
            raise ValueError("A procedure requires a name")
        key = identifier_key(str(name))
        self._procedures[key] = definition
        return definition

    def register_procedure(self, name: str, handler: object) -> object:
        """Register a Python callback invoked by the native CALL statement."""

        key = identifier_key(name)
        self._procedures[key] = handler
        return handler

    def get_procedure(self, name: str) -> object:
        """Resolve a registered procedure by name."""

        key = identifier_key(name.split(".")[-1])
        procedure = self._procedures.get(key)
        if procedure is None:
            raise errors.TableNotFoundError(
                f"PROCEDURE {normalize_identifier(name)} does not exist",
                provider=self.provider,
                code=errors.CODE_PROCEDURE_NOT_FOUND,
            )
        return procedure

    def drop_procedure(self, name: str, *, if_exists: bool = False) -> None:
        """Remove a registered procedure by name."""

        key = identifier_key(name.split(".")[-1])
        if key not in self._procedures:
            if if_exists:
                return
            raise errors.TableNotFoundError(
                f"PROCEDURE {normalize_identifier(name)} does not exist",
                provider=self.provider,
                code=errors.CODE_PROCEDURE_NOT_FOUND,
            )
        del self._procedures[key]

    def add_function(self, definition: object) -> object:
        """Register a stored scalar function by name."""

        name = getattr(definition, "name", None)
        if not name:
            raise ValueError("A function requires a name")
        key = identifier_key(str(name))
        self._functions[key] = definition
        return definition

    def get_function(self, name: str) -> object:
        """Resolve a stored scalar function by name."""

        key = identifier_key(name)
        function = self._functions.get(key)
        if function is None and "." in name:
            function = self._functions.get(identifier_key(name.split(".")[-1]))
        if function is None:
            raise errors.ProgrammingError(
                f"Função não suportada: {normalize_identifier(name)}",
                provider=self.provider,
                code=None,
            )
        return function

    def try_get_function(self, name: str) -> object | None:
        """Resolve a stored scalar function, returning ``None`` when absent."""

        key = identifier_key(name)
        return self._functions.get(key) or self._functions.get(
            identifier_key(name.split(".")[-1])
        )

    def drop_function(self, name: str, *, if_exists: bool = False) -> None:
        """Remove a stored scalar function."""

        key = identifier_key(name)
        if key not in self._functions:
            key = identifier_key(name.split(".")[-1])
        if key not in self._functions:
            if if_exists:
                return
            raise errors.TableNotFoundError(
                f"Função '{normalize_identifier(name)}' não existe.",
                provider=self.provider,
                code=None,
            )
        del self._functions[key]

    def rename_function(self, old_name: str, new_name: str) -> object:
        """Rename a registered stored function."""

        key = identifier_key(old_name)
        if key not in self._functions:
            key = identifier_key(old_name.split(".")[-1])
        function = self._functions.get(key)
        if function is None:
            raise errors.TableNotFoundError(
                f"Função '{normalize_identifier(old_name)}' não existe.",
                provider=self.provider,
                code=None,
            )
        del self._functions[key]
        target = identifier_key(new_name)
        function.name = new_name
        self._functions[target] = function
        return function

    def iter_tables(self) -> Iterator[TableMock]:
        """Yield every table of every schema."""

        for schema in self._schemas.values():
            yield from schema.tables

    def snapshot(self) -> dict[str, object]:
        """Capture tables, sequences, procedures and functions for rollback."""

        captured: dict[str, object] = {
            key: schema.snapshot() for key, schema in self._schemas.items()
        }
        captured["__sequences__"] = {
            key: (
                sequence.current,
                sequence.is_called,
                sequence.start,
                sequence.increment,
            )
            for key, sequence in self._sequences.items()
        }
        captured["__procedures__"] = dict(self._procedures)
        captured["__functions__"] = dict(self._functions)
        return captured

    def restore(self, snapshot: Mapping[str, object]) -> None:
        """Restore tables, sequences, procedures and functions from ``snapshot``."""

        procedures = snapshot.get("__procedures__")
        if isinstance(procedures, Mapping):
            self._procedures = dict(procedures)
        functions = snapshot.get("__functions__")
        if isinstance(functions, Mapping):
            self._functions = dict(functions)
        sequences = snapshot.get("__sequences__")
        if isinstance(sequences, Mapping):
            for key, state in sequences.items():
                sequence = self._sequences.get(key)
                if sequence is None or not isinstance(state, tuple):
                    continue
                sequence.current = state[0]
                sequence.is_called = state[1]
                sequence.start = state[2]
                sequence.increment = state[3]
        for key, state in snapshot.items():
            if key in {"__sequences__", "__procedures__", "__functions__"}:
                continue
            schema = self._schemas.get(key)
            if schema is not None and isinstance(state, Mapping):
                schema.restore(state)

    def reset_identity(self, table: str, *, schema: str | None = None, next_identity: int = 1) -> TableMock:
        """Set the next identity value of one table."""

        target = self.get_table(table, schema=schema)
        target.next_identity = next_identity
        return target


__all__ = [
    "CheckConstraint",
    "ColumnDef",
    "DatabaseMock",
    "ForeignKeyDef",
    "IndexDef",
    "PartitionDef",
    "SchemaMock",
    "SequenceDef",
    "TableMock",
    "TriggerDef",
    "UniqueConstraint",
    "ViewDef",
    "identifier_key",
    "normalize_identifier",
    "split_qualified_name",
]
