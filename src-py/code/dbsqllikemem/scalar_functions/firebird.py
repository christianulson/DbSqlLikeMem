"""Binary, text and temporal scalar functions exposed by the Firebird mock."""

import base64
import binascii
from calendar import monthrange
from datetime import datetime, timedelta
from hashlib import md5, new as new_hash
from math import isfinite
import re

from .registry import ScalarFunctionRegistry


registration = ScalarFunctionRegistry()
_BASE64_WHITESPACE = re.compile(r"[ \t\r\n]")
_HEX_VALUE = re.compile(r"[0-9a-fA-F]+")
_HASH_NAMES = frozenset({"md5", "sha1", "sha256", "sha512"})
_CALENDAR_UNITS = {"YEAR": 12, "YEARS": 12, "YY": 12, "YYYY": 12, "MONTH": 1, "MONTHS": 1, "MM": 1}
_DURATION_UNITS = {
    "WEEK": "weeks",
    "DAY": "days", "DAYS": "days", "DD": "days", "D": "days",
    "HOUR": "hours", "HOURS": "hours", "HH": "hours",
    "MINUTE": "minutes", "MINUTES": "minutes", "MI": "minutes", "N": "minutes",
    "SECOND": "seconds", "SECONDS": "seconds", "SS": "seconds", "S": "seconds",
    "MILLISECOND": "milliseconds",
}


def _text(value) -> str:
    # Match the C# evaluator when it converts a byte array with ToString().
    return "System.Byte[]" if isinstance(value, bytes) else str(value)


@registration.function("MD5", "VARCHAR", deterministic=True)
def md5_hex(value) -> str | None:
    """Return lowercase hexadecimal MD5 in the mock's textual form."""
    return None if value is None else md5(_text(value).encode("utf-8"), usedforsecurity=False).hexdigest()


@registration.function("HEX", "VARCHAR", deterministic=True)
@registration.function("HEX_ENCODE", "VARCHAR", deterministic=True)
def encode_hex(value) -> str | None:
    """Encode text and binary values or format a signed 64-bit number as hex."""
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, str):
        return value.encode("utf-8").hex()
    if isinstance(value, float):
        if not -(1 << 63) <= value < (1 << 63):
            return None
        value = round(value)
    if isinstance(value, int):
        return f"{value & ((1 << 64) - 1):X}"
    return None


@registration.function("HEX_DECODE", "VARBINARY", deterministic=True)
def decode_hex(value) -> bytes | None:
    """Decode complete pairs of hex digits into binary data."""
    if value is None:
        return None
    text = _text(value)
    if len(text) % 2:
        return None
    result = bytearray()
    for offset in range(0, len(text), 2):
        pair = text[offset:offset + 2].strip(" \t\n\r\v\f")
        if _HEX_VALUE.fullmatch(pair) is None:
            return None
        result.append(int(pair, 16))
    return bytes(result)


@registration.function("UNHEX", "VARBINARY", deterministic=True)
def unhex(value) -> bytes | None:
    """Accept an odd number of hex digits by supplying the leading zero."""
    if value is None:
        return None
    text = _text(value)
    return decode_hex("0" + text if len(text) % 2 else text)


@registration.function("BASE64_ENCODE", "VARCHAR", deterministic=True)
def encode_base64(value) -> str | None:
    """Encode bytes or UTF-8 text using the base64 alphabet."""
    if value is None:
        return None
    payload = value if isinstance(value, bytes) else _text(value).encode("utf-8")
    return base64.b64encode(payload).decode("ascii")


@registration.function("BASE64_DECODE", "VARBINARY", deterministic=True)
def decode_base64(value) -> bytes | None:
    """Decode base64 input and return SQL NULL for invalid data."""
    if value is None:
        return None
    text = _BASE64_WHITESPACE.sub("", _text(value))
    try:
        return base64.b64decode(text, validate=True)
    except (ValueError, binascii.Error):
        return None


@registration.function("CRYPT_HASH", "VARBINARY", deterministic=True)
def crypt_hash(value, algorithm: str) -> bytes | None:
    """Hash text or binary data with a provider-supported algorithm."""
    name = algorithm.casefold()
    if value is None or name not in _HASH_NAMES:
        return None
    payload = value if isinstance(value, bytes) else _text(value).encode("utf-8")
    return new_hash(name, payload, usedforsecurity=False).digest()


@registration.function("DATEADD", "TIMESTAMP", deterministic=True)
def dateadd(unit: str, amount, value) -> str | None:
    """Add a Firebird calendar or duration unit to an ISO date or timestamp."""
    if not isinstance(value, str) or not isinstance(amount, (int, float, str)):
        return None
    key = unit.upper()
    calendar_units = _CALENDAR_UNITS.get(key)
    duration_units = _DURATION_UNITS.get(key)
    if calendar_units is None and duration_units is None:
        return None
    try:
        original = datetime.fromisoformat(value.strip())
        quantity = float(amount)
    except ValueError:
        return None
    if not isfinite(quantity):
        return None
    if original.tzinfo is not None:
        original = original.astimezone().replace(tzinfo=None)
    if calendar_units is not None:
        month_index = original.month - 1 + int(quantity) * calendar_units
        year_offset, month_offset = divmod(month_index, 12)
        year, month = original.year + year_offset, month_offset + 1
        shifted = original.replace(year=year, month=month, day=min(original.day, monthrange(year, month)[1]))
    else:
        shifted = original + timedelta(**{duration_units: quantity})
    return shifted.isoformat(sep=" ")
