"""Database types, SQL type parsing and value semantics.

The mapping follows ``System.Data.DbType`` and the parsing rules used by
``DbTypeParser`` and the column type helpers in the C# implementation.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import StrEnum
import base64
import re
from typing import Any
from uuid import UUID


class DbType(StrEnum):
    """Identify the declared type of a column or expression."""

    ANSI_STRING = "AnsiString"
    ANSI_STRING_FIXED_LENGTH = "AnsiStringFixedLength"
    BINARY = "Binary"
    BOOLEAN = "Boolean"
    BYTE = "Byte"
    CURRENCY = "Currency"
    DATE = "Date"
    DATETIME = "DateTime"
    DATETIME2 = "DateTime2"
    DATETIMEOFFSET = "DateTimeOffset"
    DECIMAL = "Decimal"
    DOUBLE = "Double"
    GUID = "Guid"
    INT16 = "Int16"
    INT32 = "Int32"
    INT64 = "Int64"
    OBJECT = "Object"
    SBYTE = "SByte"
    SINGLE = "Single"
    STRING = "String"
    STRING_FIXED_LENGTH = "StringFixedLength"
    TIME = "Time"
    UINT16 = "UInt16"
    UINT32 = "UInt32"
    UINT64 = "UInt64"
    VAR_NUMERIC = "VarNumeric"


TEXT_TYPES = frozenset({
    DbType.ANSI_STRING,
    DbType.ANSI_STRING_FIXED_LENGTH,
    DbType.STRING,
    DbType.STRING_FIXED_LENGTH,
})

INTEGER_TYPES = frozenset({
    DbType.BYTE,
    DbType.SBYTE,
    DbType.INT16,
    DbType.UINT16,
    DbType.INT32,
    DbType.UINT32,
    DbType.INT64,
    DbType.UINT64,
})

NUMERIC_TYPES = INTEGER_TYPES | frozenset({
    DbType.CURRENCY,
    DbType.DECIMAL,
    DbType.DOUBLE,
    DbType.SINGLE,
    DbType.VAR_NUMERIC,
})

DECIMAL_TYPES = frozenset({DbType.CURRENCY, DbType.DECIMAL, DbType.VAR_NUMERIC})

INTEGER_RANGES: dict[DbType, tuple[int, int]] = {
    DbType.BYTE: (0, 255),
    DbType.SBYTE: (-128, 127),
    DbType.INT16: (-32768, 32767),
    DbType.UINT16: (0, 65535),
    DbType.INT32: (-2147483648, 2147483647),
    DbType.UINT32: (0, 4294967295),
    DbType.INT64: (-9223372036854775808, 9223372036854775807),
    DbType.UINT64: (0, 18446744073709551615),
}


_SQL_TYPES: dict[str, DbType] = {
    "BIGINT": DbType.INT64,
    "BINARY": DbType.BINARY,
    "BINARY_DOUBLE": DbType.DOUBLE,
    "BINARY_FLOAT": DbType.SINGLE,
    "BIT": DbType.BOOLEAN,
    "BLOB": DbType.BINARY,
    "BOOL": DbType.BOOLEAN,
    "BOOLEAN": DbType.BOOLEAN,
    "BYTEA": DbType.BINARY,
    "CHAR": DbType.STRING,
    "CHARACTER": DbType.STRING,
    "CLOB": DbType.STRING,
    "DATE": DbType.DATE,
    "DATETIME": DbType.DATETIME,
    "DATETIME2": DbType.DATETIME2,
    "DATETIMEOFFSET": DbType.DATETIMEOFFSET,
    "DECIMAL": DbType.DECIMAL,
    "DOUBLE": DbType.DOUBLE,
    "DOUBLE PRECISION": DbType.DOUBLE,
    "FLOAT": DbType.DOUBLE,
    "FLOAT8": DbType.DOUBLE,
    "FLOAT4": DbType.SINGLE,
    "GUID": DbType.GUID,
    "IMAGE": DbType.BINARY,
    "INT": DbType.INT32,
    "INT2": DbType.INT16,
    "INT4": DbType.INT32,
    "INT8": DbType.INT64,
    "INTEGER": DbType.INT32,
    "LONG RAW": DbType.BINARY,
    "LONGTEXT": DbType.STRING,
    "MEDIUMINT": DbType.INT32,
    "MEDIUMTEXT": DbType.STRING,
    "MONEY": DbType.CURRENCY,
    "NCHAR": DbType.STRING,
    "NTEXT": DbType.STRING,
    "NUMBER": DbType.DECIMAL,
    "NUMERIC": DbType.DECIMAL,
    "NVARCHAR": DbType.STRING,
    "NVARCHAR2": DbType.STRING,
    "RAW": DbType.BINARY,
    "REAL": DbType.DOUBLE,
    "ROWID": DbType.INT64,
    "SERIAL": DbType.INT32,
    "BIGSERIAL": DbType.INT64,
    "SMALLINT": DbType.INT32,
    "SMALLSERIAL": DbType.INT32,
    "STRING": DbType.STRING,
    "TEXT": DbType.STRING,
    "TIME": DbType.TIME,
    "TIMESTAMP": DbType.DATETIME,
    "TIMESTAMP WITH TIME ZONE": DbType.DATETIMEOFFSET,
    "TIMESTAMPTZ": DbType.DATETIMEOFFSET,
    "TIMETZ": DbType.TIME,
    "TINYINT": DbType.BYTE,
    "UNIQUEIDENTIFIER": DbType.GUID,
    "UUID": DbType.GUID,
    "VARBINARY": DbType.BINARY,
    "VARCHAR": DbType.STRING,
    "VARCHAR2": DbType.STRING,
    "VARSTRING": DbType.STRING,
    "XML": DbType.STRING,
}

_DEFAULT_TEXT_SIZE = 255
_DEFAULT_SCALE = 2
_TRUE_VALUES = frozenset({"1", "true", "yes", "y", "on", "t"})
_FALSE_VALUES = frozenset({"0", "false", "no", "n", "off", "f"})
_HEX_BINARY = re.compile(r"^(?:0x|\\x)", re.IGNORECASE)
_QUOTED_HEX_BINARY = re.compile(r"^[xX]'([0-9a-fA-F]*)'$")


def normalize_sql_type(name: str) -> str:
    """Collapse whitespace and strip identifier wrappers from a type name."""

    return " ".join(name.strip().strip('"`[]').upper().split())


def parse_sql_type(name: str, raw_args: str | None = None) -> tuple[DbType, int | None, int | None]:
    """Return the database type, size and decimal places for a SQL type name.

    ``raw_args`` contains the text inside the parentheses, for example
    ``"10,2"``. The defaults mirror the C# column type helper: text becomes
    ``VARCHAR(255)`` and decimal types use scale 2 when no argument is given.
    """

    if name.strip().upper().endswith("[]"):
        return DbType.OBJECT, None, None
    normalized = normalize_sql_type(name)
    base_name = normalized.removesuffix(" UNSIGNED").removesuffix(" SIGNED").removesuffix(" ZEROFILL").strip()
    db_type = _SQL_TYPES.get(normalized) or _SQL_TYPES.get(base_name, DbType.STRING)
    if normalized.startswith("LONG RAW") or normalized.startswith("RAW"):
        db_type = DbType.BINARY

    if raw_args is None or not raw_args.strip():
        if db_type in TEXT_TYPES:
            return db_type, _DEFAULT_TEXT_SIZE, None
        if db_type in {DbType.DECIMAL, DbType.DOUBLE, DbType.CURRENCY}:
            return db_type, None, _DEFAULT_SCALE
        return db_type, None, None

    parts = [part.strip() for part in raw_args.split(",")]
    if not all(parts):
        raise ValueError("Invalid type arguments")

    if db_type in TEXT_TYPES or db_type == DbType.BINARY:
        if len(parts) == 1 and parts[0].upper() == "MAX":
            return db_type, None, None
        if len(parts) != 1 or not parts[0].isdigit() or int(parts[0]) <= 0:
            raise ValueError("Invalid type arguments")
        return db_type, int(parts[0]), None

    if db_type in {DbType.DECIMAL, DbType.DOUBLE, DbType.CURRENCY}:
        if len(parts) > 2 or not parts[0].isdigit() or int(parts[0]) <= 0:
            raise ValueError("Invalid type arguments")
        precision = int(parts[0])
        if len(parts) == 1:
            return db_type, precision, _DEFAULT_SCALE
        if not parts[1].isdigit() or int(parts[1]) > precision:
            raise ValueError("Invalid type arguments")
        return db_type, precision, int(parts[1])

    return db_type, None, None


def python_type(db_type: DbType) -> type:
    """Return the Python type used to represent a database type."""

    if db_type in TEXT_TYPES:
        return str
    if db_type == DbType.BINARY:
        return bytes
    if db_type == DbType.BOOLEAN:
        return bool
    if db_type in INTEGER_TYPES:
        return int
    if db_type in DECIMAL_TYPES:
        return Decimal
    if db_type in {DbType.DOUBLE, DbType.SINGLE}:
        return float
    if db_type == DbType.DATE:
        return date
    if db_type in {DbType.DATETIME, DbType.DATETIME2, DbType.DATETIMEOFFSET}:
        return datetime
    if db_type == DbType.TIME:
        return time
    if db_type == DbType.GUID:
        return UUID
    return object


def infer_db_type(value: object) -> DbType:
    """Infer a database type from a Python value."""

    if value is None:
        return DbType.OBJECT
    if isinstance(value, bool):
        return DbType.BOOLEAN
    if isinstance(value, int):
        return DbType.INT64
    if isinstance(value, float):
        return DbType.DOUBLE
    if isinstance(value, Decimal):
        return DbType.DECIMAL
    if isinstance(value, (bytes, bytearray, memoryview)):
        return DbType.BINARY
    if isinstance(value, datetime):
        return DbType.DATETIME
    if isinstance(value, date):
        return DbType.DATE
    if isinstance(value, time):
        return DbType.TIME
    if isinstance(value, timedelta):
        return DbType.TIME
    if isinstance(value, UUID):
        return DbType.GUID
    return DbType.STRING


def parse_boolean(value: object) -> bool:
    """Convert SQL boolean aliases to ``bool``."""

    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float, Decimal)):
        return bool(value)
    text = str(value).strip().casefold()
    if text in _TRUE_VALUES:
        return True
    if text in _FALSE_VALUES:
        return False
    raise ValueError(f"Invalid boolean value {value!r}")


def parse_binary(value: object) -> bytes:
    """Convert hex or base64 payloads to bytes."""

    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    text = str(value).strip()
    quoted = _QUOTED_HEX_BINARY.match(text)
    if quoted:
        return bytes.fromhex(quoted.group(1))
    if _HEX_BINARY.match(text):
        return bytes.fromhex(text[2:])
    return base64.b64decode(text)


def convert_value(value: object, db_type: DbType) -> Any:
    """Convert a value to the Python representation of ``db_type``.

    The function only performs type conversion. Size, precision and
    nullability are validated by ``ColumnDef`` and the executor.
    """

    if value is None:
        return None

    if db_type in TEXT_TYPES:
        if isinstance(value, bytes):
            return value.decode("utf-8")
        return value if isinstance(value, str) else str(value)

    if db_type == DbType.BINARY:
        return parse_binary(value)

    if db_type == DbType.BOOLEAN:
        return parse_boolean(value)

    if db_type in INTEGER_TYPES:
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, Decimal):
            return int(value)
        if isinstance(value, float):
            if not value.is_integer():
                raise ValueError(f"Invalid integer value {value!r}")
            return int(value)
        return int(str(value).strip())

    if db_type in DECIMAL_TYPES:
        if isinstance(value, Decimal):
            return value
        if isinstance(value, bool):
            return Decimal(int(value))
        return Decimal(str(value).strip())

    if db_type in {DbType.DOUBLE, DbType.SINGLE}:
        if isinstance(value, Decimal):
            return float(value)
        return float(value)

    if db_type == DbType.DATE:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        return _parse_datetime(str(value)).date()

    if db_type in {DbType.DATETIME, DbType.DATETIME2, DbType.DATETIMEOFFSET}:
        if isinstance(value, datetime):
            return value
        if isinstance(value, date):
            return datetime.combine(value, time())
        return _parse_datetime(str(value))

    if db_type == DbType.TIME:
        if isinstance(value, time):
            return value
        if isinstance(value, timedelta):
            return (datetime.min + value).time()
        text = str(value).strip()
        for pattern in ("%H:%M:%S.%f", "%H:%M:%S", "%H:%M"):
            try:
                return datetime.strptime(text, pattern).time()
            except ValueError:
                continue
        raise ValueError(f"Invalid time value {value!r}")

    if db_type == DbType.GUID:
        if isinstance(value, UUID):
            return value
        return UUID(str(value))

    return value


def decimal_scale(value: Decimal) -> int:
    """Return the number of decimal places stored in a decimal value."""

    exponent = value.as_tuple().exponent
    return max(0, -int(exponent))


def _parse_datetime(text: str) -> datetime:
    normalized = text.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(normalized)
    except ValueError:
        pass
    for pattern in (
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d",
        "%m/%d/%Y %H:%M:%S",
        "%m/%d/%Y",
    ):
        try:
            return datetime.strptime(normalized, pattern)
        except ValueError:
            continue
    raise ValueError(f"Invalid date value {text!r}")


def _as_decimal(value: object) -> Decimal | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return Decimal(text)
        except InvalidOperation:
            return None
    return None


def _as_text(value: object) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, (date, time)):
        return value.isoformat()
    return str(value)


def compare_values(
    left: object,
    right: object,
    *,
    case_insensitive: bool = True,
    implicit_numeric_string: bool = True,
) -> int | None:
    """Compare two SQL scalar values.

    Returns ``None`` when either operand is null. Numeric strings are compared
    numerically when ``implicit_numeric_string`` is enabled, matching the
    standardized mock collation rules.
    """

    if left is None or right is None:
        return None

    left_number = _as_decimal(left)
    right_number = _as_decimal(right)
    if left_number is not None and right_number is not None:
        if left_number < right_number:
            return -1
        if left_number > right_number:
            return 1
        return 0

    if isinstance(left, datetime) or isinstance(right, datetime) or isinstance(left, date) or isinstance(right, date):
        left_text = left.isoformat() if hasattr(left, "isoformat") else str(left)
        right_text = right.isoformat() if hasattr(right, "isoformat") else str(right)
        return _compare_text(left_text, right_text, case_insensitive)

    if isinstance(left, bytes) or isinstance(right, bytes):
        left_bytes = left if isinstance(left, bytes) else _as_text(left).encode()
        right_bytes = right if isinstance(right, bytes) else _as_text(right).encode()
        return (left_bytes > right_bytes) - (left_bytes < right_bytes)

    if implicit_numeric_string and (left_number is not None) != (right_number is not None):
        numeric, other = (left_number, right) if left_number is not None else (right_number, left)
        other_number = _as_decimal(other)
        if other_number is not None:
            numeric = numeric if numeric is not None else other_number
            if numeric < other_number:
                return -1
            if numeric > other_number:
                return 1
            return 0

    return _compare_text(_as_text(left), _as_text(right), case_insensitive)


def _compare_text(left: str, right: str, case_insensitive: bool) -> int:
    if case_insensitive:
        left = left.casefold()
        right = right.casefold()
    return (left > right) - (left < right)


def values_equal(
    left: object,
    right: object,
    *,
    case_insensitive: bool = True,
    implicit_numeric_string: bool = True,
) -> bool:
    """Return whether two SQL scalar values are equal, treating null as unknown."""

    comparison = compare_values(
        left,
        right,
        case_insensitive=case_insensitive,
        implicit_numeric_string=implicit_numeric_string,
    )
    return comparison == 0


def like(
    value: object,
    pattern: object,
    *,
    escape: str | None = None,
    case_insensitive: bool = True,
) -> bool:
    """Match a value against a SQL ``LIKE`` pattern."""

    if value is None or pattern is None:
        return False
    text = _as_text(value)
    raw_pattern = _as_text(pattern)
    regex = []
    index = 0
    while index < len(raw_pattern):
        char = raw_pattern[index]
        if escape and char == escape and index + 1 < len(raw_pattern):
            index += 1
            regex.append(re.escape(raw_pattern[index]))
        elif char == "%":
            regex.append(".*")
        elif char == "_":
            regex.append(".")
        else:
            regex.append(re.escape(char))
        index += 1
    flags = re.DOTALL | (re.IGNORECASE if case_insensitive else 0)
    return re.fullmatch("".join(regex), text, flags) is not None


def truthy(value: object) -> bool:
    """Interpret a SQL predicate result as true or false."""

    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().casefold() in _TRUE_VALUES
    if isinstance(value, (int, float, Decimal)):
        return value != 0
    return bool(value)


def sort_key(value: object) -> tuple[int, object]:
    """Build a deterministic ORDER BY key for mixed scalar values.

    Nulls sort before non-null values by default. Callers that need
    ``NULLS LAST`` reverse the null rank explicitly.
    """

    if value is None:
        return (0, 0)
    if isinstance(value, bool):
        return (1, int(value))
    number = _as_decimal(value)
    if number is not None:
        return (2, number)
    if isinstance(value, bytes):
        return (4, value)
    return (3, _as_text(value).casefold())


def utc_now() -> datetime:
    """Return the current UTC timestamp with timezone information."""

    return datetime.now(timezone.utc)


__all__ = [
    "DbType",
    "DECIMAL_TYPES",
    "INTEGER_RANGES",
    "INTEGER_TYPES",
    "NUMERIC_TYPES",
    "TEXT_TYPES",
    "compare_values",
    "convert_value",
    "decimal_scale",
    "infer_db_type",
    "like",
    "normalize_sql_type",
    "parse_binary",
    "parse_boolean",
    "parse_sql_type",
    "python_type",
    "sort_key",
    "truthy",
    "utc_now",
    "values_equal",
]
