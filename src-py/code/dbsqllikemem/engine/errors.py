"""DB-API errors raised by the native SQL engine.

The classes mirror the exception hierarchy used by ``src`` while keeping the
DB-API 2.0 categories expected by Python callers. Every provider shares the
same numeric codes as the mock C# implementation.
"""

from __future__ import annotations

from typing import Final

from . import messages


class Warning(Exception):
    """Report a DB-API warning without aborting the operation."""


class Error(Exception):
    """Base class for every error raised by the native engine."""


class InterfaceError(Error):
    """Report a misuse of the DB-API surface."""

    def __init__(
        self,
        *args: object,
        provider: str | None = None,
        code: int | None = None,
        sql_state: str | None = None,
    ) -> None:
        super().__init__(*args)
        self.provider = provider or "generic"
        self.code = code
        self.sql_state = sql_state


class DatabaseError(Error):
    """Base class for errors produced by the database engine."""

    def __init__(
        self,
        *args,
        provider: str | None = None,
        code: int | None = None,
        sql_state: str | None = None,
    ) -> None:
        super().__init__(*args)
        self.provider = provider or "generic"
        self.code = code
        self.sql_state = sql_state


class DataError(DatabaseError):
    """Report a value that cannot be represented by the target column."""


class OperationalError(DatabaseError):
    """Report an error related to the database state or connection."""


class IntegrityError(DatabaseError):
    """Report a constraint violation."""


class InternalError(DatabaseError):
    """Report an inconsistent engine state."""


class ProgrammingError(DatabaseError):
    """Report invalid SQL or a misuse of the statement contract."""


class NotSupportedError(DatabaseError):
    """Report a feature that the selected provider or version does not support."""


class SqlMockError(DatabaseError):
    """Carry the provider name and numeric code of a mock error."""

    provider: str = "generic"

    def __init__(
        self,
        message: str,
        *,
        provider: str | None = None,
        code: int | None = None,
        sql_state: str | None = None,
    ) -> None:
        super().__init__(message)
        if provider is not None:
            self.provider = provider
        self.code = code
        self.sql_state = sql_state


class DuplicateKeyError(SqlMockError, IntegrityError):
    """Report a duplicate primary key or unique index value."""

    def __init__(self, message: str, *, value: object = None, key: str = "", **kwargs) -> None:
        super().__init__(message, **kwargs)
        self.value = value
        self.key = key


class UnknownColumnError(SqlMockError, ProgrammingError):
    """Report a column reference that cannot be resolved."""


class NullViolationError(SqlMockError, IntegrityError):
    """Report a NULL value for a column that does not accept it."""


class ForeignKeyViolationError(SqlMockError, IntegrityError):
    """Report a child row that does not satisfy a foreign key."""


class ReferencedRowError(SqlMockError, IntegrityError):
    """Report a parent row that is still referenced by a child row."""


class CheckConstraintError(SqlMockError, IntegrityError):
    """Report a check constraint violation."""


class DataTooLongError(SqlMockError, DataError):
    """Report text or binary data longer than the column size."""


class DataTruncatedError(SqlMockError, DataError):
    """Report a value with more precision than the column accepts."""


class TableNotFoundError(SqlMockError, OperationalError):
    """Report a missing table or schema."""


class ParameterError(SqlMockError, ProgrammingError):
    """Report a missing or invalid bound parameter."""


class UnsupportedFeatureError(SqlMockError, NotSupportedError):
    """Report syntax that the selected provider or version does not support."""


# Codes standardized by the mock C# implementation.
CODE_DUPLICATE_KEY: Final = 1062
CODE_UNKNOWN_COLUMN: Final = 1054
CODE_COLUMN_CANNOT_BE_NULL: Final = 1048
CODE_FOREIGN_KEY_FAILS: Final = 1452
CODE_REFERENCED_ROW: Final = 1451
CODE_DATA_TOO_LONG: Final = 1406
CODE_DATA_TRUNCATED: Final = 1265
CODE_INVALID_ENUM_OR_SET: Final = 1265
CODE_PROCEDURE_NOT_FOUND: Final = 1305
CODE_PROCEDURE_ARGUMENT_COUNT: Final = 1318
CODE_PROCEDURE_ARGUMENT_DIRECTION: Final = 1414


def duplicate_key(value: object, key: str) -> str:
    """Format the duplicate key message used by the C# mock."""

    return messages.message("duplicate_key", value=value, key=key)


def unknown_column(column: str) -> str:
    """Format the unknown column message used by the C# mock."""

    return messages.message("unknown_column", column=column)


def column_cannot_be_null(column: str) -> str:
    """Format the nullability message used by the C# mock."""

    return messages.message("column_cannot_be_null", column=column)


def foreign_key_fails(column: str, referenced_table: str) -> str:
    """Format the child-side foreign key message used by the C# mock."""

    return messages.message(
        "foreign_key_fails", column=column, table=referenced_table
    )


def referenced_row(table: str) -> str:
    """Format the parent-side foreign key message used by the C# mock."""

    return messages.message("referenced_row", table=table)


def data_too_long_for_column(column: str) -> str:
    """Format the oversized value message used by the C# mock."""

    return messages.message("data_too_long", column=column)


def data_truncated_for_column(column: str) -> str:
    """Format the precision loss message used by the C# mock."""

    return messages.message("data_truncated", column=column)


def table_already_exists(table: str) -> str:
    """Format the duplicate table message used by the C# mock."""

    return messages.message("table_already_exists", table=table)


def table_does_not_exist(table: str) -> str:
    """Format the missing table message used by the C# mock."""

    return messages.message("table_does_not_exist", table=table)


def column_already_exists(column: str, table: str) -> str:
    """Format the duplicate column message used by the C# mock."""

    return messages.message("column_already_exists", column=column, table=table)


def invalid_create_table() -> str:
    """Format the generic invalid CREATE TABLE message."""

    return messages.message("invalid_create_table")


def column_count_does_not_match_select_list() -> str:
    """Format the INSERT/SELECT column count message."""

    return messages.message("column_count_mismatch")


def string_column_size_required() -> str:
    """Format the required string size message."""

    return messages.message("string_size_required")


def decimal_places_required(db_type: object) -> str:
    """Format the required decimal places message."""

    return messages.message("decimal_places_required", db_type=db_type)


def duplicate_enum_items() -> str:
    """Format the duplicated enum item message."""

    return messages.message("duplicate_enum_items")


def parameter_not_found(name: str) -> str:
    """Format the missing parameter message."""

    return messages.message("parameter_not_found", name=name)
