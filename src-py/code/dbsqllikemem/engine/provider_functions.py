"""Provider-neutral and provider-specific temporal and text functions.

The native executor keeps its core expression evaluator small and delegates the
larger function catalog here. Functions are grouped by the providers that expose
them in ``src`` so a call unsupported by the selected provider still fails with
the same "unsupported function" error as the C# mock.
"""

from __future__ import annotations

from calendar import monthrange
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import base64
import hashlib
import hmac
import ipaddress
import json
import math
import os
import random
import re
import struct
import threading
import time as time_module
import unicodedata
import uuid
import zlib

from . import ast, errors
from . import _des


NOT_HANDLED = object()
_UUID_SHORT_COUNTER = 0
_UUID_SHORT_LOCK = threading.Lock()


@dataclass(frozen=True, slots=True)
class IntervalValue:
    """Hold the evaluated amount and unit of an ``INTERVAL`` expression."""

    amount: object
    unit: str = ""

ALL_PROVIDERS = frozenset(
    {
        "sqlite",
        "mysql",
        "mariadb",
        "postgresql",
        "sqlserver",
        "sqlazure",
        "oracle",
        "firebird",
        "db2",
        "auto",
    }
)
AUTO_PROVIDERS = frozenset({"auto"})
MYSQL_PROVIDERS = frozenset({"mysql", "mariadb"})
SQLITE_PROVIDERS = frozenset({"sqlite"})
SQLSERVER_PROVIDERS = frozenset({"sqlserver", "sqlazure"})
POSTGRES_PROVIDERS = frozenset({"postgresql"})
ORACLE_PROVIDERS = frozenset({"oracle"})
DB2_PROVIDERS = frozenset({"db2"})
FIREBIRD_PROVIDERS = frozenset({"firebird"})

_HANDLERS: dict[str, object] = {}
_SUPPORT: dict[str, frozenset[str]] = {}
_RAW_HANDLERS: dict[str, object] = {}


def _register(names: str, providers: frozenset[str], handler: object) -> None:
    for name in names.split():
        key = name.upper()
        _HANDLERS[key] = handler
        _SUPPORT[key] = _SUPPORT.get(key, frozenset()) | providers


def _register_raw(names: str, providers: frozenset[str], handler: object) -> None:
    for name in names.split():
        key = name.upper()
        _RAW_HANDLERS[key] = handler
        _SUPPORT[key] = _SUPPORT.get(key, frozenset()) | providers


def _text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value)


def _null_values(values: object, count: int) -> bool:
    items = tuple(values)  # type: ignore[arg-type]
    return len(items) < count or any(item is None for item in items[:count])


def _as_datetime(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime.combine(value, time())
    if isinstance(value, time):
        return datetime.combine(date(1900, 1, 1), value)
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(float(value), timezone.utc).replace(tzinfo=None)
        except (OverflowError, OSError, ValueError):
            return None
    text = _text(value).strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
        return parsed.replace(tzinfo=None) if parsed.tzinfo is not None else parsed
    except ValueError:
        pass
    for pattern in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d",
        "%d/%m/%Y",
        "%Y-%m-%d %H:%M:%S.%f",
    ):
        try:
            return datetime.strptime(text, pattern)
        except ValueError:
            continue
    return None


def _as_date(value: object) -> date | None:
    moment = _as_datetime(value)
    return moment.date() if moment is not None else None


def _as_time(value: object) -> time | None:
    if value is None:
        return None
    if isinstance(value, time):
        return value
    if isinstance(value, datetime):
        return value.time()
    if isinstance(value, date):
        return time()
    text = _text(value).strip()
    for pattern in ("%H:%M:%S", "%H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text, pattern).time()
        except ValueError:
            continue
    return None


def _number(value: object) -> float | int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return value
    text = _text(value).strip()
    if re.fullmatch(r"-?\d+", text):
        return int(text)
    return float(text)


class _DotNetRandom:
    """Reproduce the legacy .NET ``System.Random`` sequence used by the C# mock."""

    _MBIG = 2147483647
    _MSEED = 161803398

    def __init__(self, seed: int) -> None:
        subtraction = 2147483648 if seed == -2147483648 else abs(seed)
        seed_array = [0] * 56
        mj = self._MSEED - subtraction
        seed_array[55] = mj
        mk = 1
        for index in range(1, 55):
            position = (21 * index) % 55
            seed_array[position] = mk
            mk = mj - mk
            if mk < 0:
                mk += self._MBIG
            mj = seed_array[position]
        for _ in range(1, 5):
            for index in range(1, 56):
                seed_array[index] -= seed_array[1 + (index + 30) % 55]
                if seed_array[index] < 0:
                    seed_array[index] += self._MBIG
        self._seed_array = seed_array
        self._inext = 0
        self._inex = 21

    def _internal_sample(self) -> int:
        self._inext += 1
        if self._inext >= 56:
            self._inext = 1
        self._inex += 1
        if self._inex >= 56:
            self._inex = 1
        sample = self._seed_array[self._inext] - self._seed_array[self._inex]
        if sample == self._MBIG:
            sample -= 1
        if sample < 0:
            sample += self._MBIG
        self._seed_array[self._inext] = sample
        return sample

    def next_double(self) -> float:
        return self._internal_sample() * (1.0 / self._MBIG)


def _sqlserver_rand(seed: int) -> float:
    first_seed_value = 0.7135919932129235
    seed_step = 0.0000186329712582
    zero_seed_value = 0.9435973904241444
    normalized = 9223372036854775807 if seed == -9223372036854775808 else abs(seed)
    if normalized == 0:
        return zero_seed_value
    return first_seed_value + ((normalized - 1) * seed_step)


def _shift_months(moment: datetime, months: int) -> datetime:
    total = moment.year * 12 + moment.month - 1 + months
    year, month_index = divmod(total, 12)
    month = month_index + 1
    day = min(moment.day, monthrange(year, month)[1])
    return moment.replace(year=year, month=month, day=day)


def _apply_delta(moment: datetime, unit: str, amount: float) -> datetime:
    key = unit.upper().replace("SQL_TSI_", "")
    whole = int(amount)
    if key in {"YEAR", "YEARS", "YY", "YYYY"}:
        return _shift_months(moment, whole * 12)
    if key in {"QUARTER", "QUARTERS", "QQ", "Q"}:
        return _shift_months(moment, whole * 3)
    if key in {"MONTH", "MONTHS", "MM", "M"}:
        return _shift_months(moment, whole)
    if key in {"WEEK", "WEEKS", "WK", "WW"}:
        return moment + timedelta(weeks=whole)
    if key in {"ISO_WEEK", "ISOWK", "ISOWW"}:
        raise errors.UnsupportedFeatureError(
            "ISO_WEEK is not supported for DATEADD",
            provider="sqlserver",
            code=None,
        )
    if key in {"DAY", "DAYS", "DD", "D", "DAYOFYEAR", "DY", "Y", "WEEKDAY", "DW", "W"}:
        return moment + timedelta(days=whole)
    if key in {"HOUR", "HOURS", "HH"}:
        return moment + timedelta(hours=whole)
    if key in {"MINUTE", "MINUTES", "MI", "N"}:
        return moment + timedelta(minutes=whole)
    if key in {"SECOND", "SECONDS", "SS", "S"}:
        return moment + timedelta(seconds=whole)
    if key in {"MILLISECOND", "MILLISECONDS", "MS"}:
        return moment + timedelta(milliseconds=whole)
    if key in {"MICROSECOND", "MICROSECONDS", "MCS", "US"}:
        return moment + timedelta(microseconds=whole)
    raise errors.ProgrammingError(f"Unsupported temporal unit '{unit}'")


def _difference(start: datetime, end: datetime, unit: str) -> int:
    key = unit.upper().replace("SQL_TSI_", "")
    delta = end - start
    if key in {"YEAR", "YEARS", "YY", "YYYY"}:
        return end.year - start.year
    if key in {"QUARTER", "QUARTERS", "QQ", "Q"}:
        return (end.year - start.year) * 4 + (end.month - 1) // 3 - (start.month - 1) // 3
    if key in {"MONTH", "MONTHS", "MM", "M"}:
        return (end.year - start.year) * 12 + end.month - start.month
    if key in {"WEEK", "WEEKS", "WK", "WW"}:
        start_week = start.date() - timedelta(
            days=(start.weekday() + 1) % 7
        )
        end_week = end.date() - timedelta(days=(end.weekday() + 1) % 7)
        return (end_week - start_week).days // 7
    if key in {"ISO_WEEK", "ISOWK", "ISOWW"}:
        raise errors.UnsupportedFeatureError(
            "ISO_WEEK is not supported for DATEDIFF",
            provider="sqlserver",
            code=None,
        )
    if key in {"DAY", "DAYS", "DD", "D", "DAYOFYEAR", "DY", "Y", "WEEKDAY", "DW", "W"}:
        return delta.days
    if key in {"HOUR", "HOURS", "HH"}:
        return int(delta.total_seconds() // 3600)
    if key in {"MINUTE", "MINUTES", "MI", "N"}:
        return int(delta.total_seconds() // 60)
    if key in {"SECOND", "SECONDS", "SS", "S"}:
        return int(delta.total_seconds())
    if key in {"MILLISECOND", "MILLISECONDS", "MS"}:
        return int(delta.total_seconds() * 1000)
    if key in {"MICROSECOND", "MICROSECONDS", "MCS", "US"}:
        return int(delta.total_seconds() * 1_000_000)
    raise errors.ProgrammingError(f"Unsupported temporal unit '{unit}'")


def _mysql_to_python_format(pattern: str) -> str:
    tokens = {
        "a": "%a",
        "b": "%b",
        "c": "%m",
        "d": "%d",
        "e": "%d",
        "f": "%f",
        "H": "%H",
        "h": "%I",
        "I": "%I",
        "i": "%M",
        "j": "%j",
        "k": "%H",
        "l": "%I",
        "M": "%B",
        "m": "%m",
        "p": "%p",
        "r": "%I:%M:%S %p",
        "S": "%S",
        "s": "%S",
        "T": "%H:%M:%S",
        "U": "%U",
        "u": "%W",
        "V": "%V",
        "v": "%V",
        "W": "%A",
        "w": "%w",
        "X": "%G",
        "x": "%G",
        "Y": "%Y",
        "y": "%y",
        "%%": "%%",
    }
    output: list[str] = []
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if char != "%" or index + 1 >= len(pattern):
            output.append(char)
            index += 1
            continue
        token = pattern[index + 1]
        output.append(tokens.get(token, "%" + token))
        index += 2
    return "".join(output)


def _format_mysql_datetime(moment: datetime, pattern: str) -> str:
    """Render the MySQL DATE_FORMAT/TIME_FORMAT token catalog."""

    hour12 = moment.hour % 12 or 12
    iso = moment.isocalendar()
    output: list[str] = []
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if char != "%" or index + 1 >= len(pattern):
            output.append(char)
            index += 1
            continue
        token = pattern[index + 1]
        index += 2
        if token == "Y":
            output.append(f"{moment.year:04d}")
        elif token == "y":
            output.append(f"{moment.year % 100:02d}")
        elif token == "m":
            output.append(f"{moment.month:02d}")
        elif token == "c":
            output.append(str(moment.month))
        elif token == "d":
            output.append(f"{moment.day:02d}")
        elif token == "e":
            output.append(str(moment.day))
        elif token == "H":
            output.append(f"{moment.hour:02d}")
        elif token == "k":
            output.append(str(moment.hour))
        elif token in {"h", "I"}:
            output.append(f"{hour12:02d}")
        elif token == "l":
            output.append(str(hour12))
        elif token == "i":
            output.append(f"{moment.minute:02d}")
        elif token in {"s", "S"}:
            output.append(f"{moment.second:02d}")
        elif token == "f":
            output.append(f"{moment.microsecond:06d}")
        elif token == "p":
            output.append("AM" if moment.hour < 12 else "PM")
        elif token == "T":
            output.append(moment.strftime("%H:%M:%S"))
        elif token == "r":
            output.append(moment.strftime("%I:%M:%S %p"))
        elif token == "b":
            output.append(moment.strftime("%b"))
        elif token == "M":
            output.append(moment.strftime("%B"))
        elif token == "a":
            output.append(moment.strftime("%a"))
        elif token == "W":
            output.append(moment.strftime("%A"))
        elif token == "j":
            output.append(f"{moment.timetuple().tm_yday:03d}")
        elif token == "w":
            output.append(str((moment.weekday() + 1) % 7))
        elif token == "U":
            output.append(moment.strftime("%U"))
        elif token == "u":
            output.append(moment.strftime("%W"))
        elif token == "V":
            output.append(f"{iso.week:02d}")
        elif token == "v":
            output.append(str(iso.week))
        elif token == "X":
            output.append(str(iso.year))
        elif token == "x":
            output.append(str(iso.year))
        elif token == "%":
            output.append("%")
        else:
            output.append(token)
    return "".join(output)


def _oracle_to_python_format(pattern: str) -> str:
    replacements = (
        ("TZH:TZM", "%z"),
        ("TZH", "%z"),
        ("TZM", ""),
        ("HH24", "%H"),
        ("HH12", "%I"),
        ("YYYY", "%Y"),
        ("YY", "%y"),
        ("MONTH", "%B"),
        ("MON", "%b"),
        ("DAY", "%A"),
        ("DD", "%d"),
        ("MI", "%M"),
        ("SS", "%S"),
        ("AM", "%p"),
        ("PM", "%p"),
        ("MM", "%m"),
    )
    output = pattern
    for source, target in replacements:
        output = output.replace(source, target)
    return output


def _datetime_offset(value: object) -> tuple[datetime, timedelta]:
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str):
        text = value.strip()
        try:
            moment = datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
        except ValueError:
            moment = _as_datetime(value)
            if moment is None:
                return datetime.min, timedelta(0)
    else:
        moment = _as_datetime(value)
        if moment is None:
            return datetime.min, timedelta(0)
    offset = moment.utcoffset() or timedelta(0)
    if moment.tzinfo is not None:
        moment = moment.replace(tzinfo=None)
    return moment, offset


def _format_oracle_datetime(
    moment: datetime, pattern: str, offset: timedelta = timedelta(0)
) -> str:
    """Render the Oracle/PostgreSQL TO_CHAR date mask catalog."""

    masks = (
        "TZH:TZM",
        "HH24",
        "HH12",
        "A.M.",
        "P.M.",
        "YYYY",
        "RRRR",
        "MONTH",
        "MON",
        "DAY",
        "DY",
        "DDD",
        "DD",
        "HH",
        "MI",
        "SS",
        "FF9",
        "FF6",
        "FF3",
        "FF",
        "AM",
        "PM",
        "YYY",
        "YY",
        "Y",
        "MM",
        "D",
        "Q",
        "WW",
        "IW",
        "J",
        "TZH",
        "TZM",
        "TZR",
        "TZD",
    )
    output: list[str] = []
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if char in {"'", '"'}:
            end = pattern.find(char, index + 1)
            if end < 0:
                output.append(pattern[index + 1 :])
                break
            output.append(pattern[index + 1 : end])
            index = end + 1
            continue
        if char.upper() == "F" and pattern[index : index + 2].upper() == "FM":
            index += 2
            continue
        matched = False
        for mask in masks:
            if pattern[index : index + len(mask)].upper() == mask:
                output.append(_oracle_date_mask(moment, mask, offset))
                index += len(mask)
                matched = True
                break
        if not matched:
            output.append(char)
            index += 1
    return "".join(output)


def _oracle_date_mask(
    moment: datetime, mask: str, offset: timedelta = timedelta(0)
) -> str:
    key = mask.upper()
    if key in {"YYYY", "RRRR"}:
        return f"{moment.year:04d}"
    if key == "YYY":
        return f"{moment.year % 1000:03d}"
    if key == "YY":
        return f"{moment.year % 100:02d}"
    if key == "Y":
        return str(moment.year % 10)
    if key == "MONTH":
        return moment.strftime("%B")
    if key == "MON":
        return moment.strftime("%b")
    if key == "MM":
        return f"{moment.month:02d}"
    if key == "DD":
        return f"{moment.day:02d}"
    if key == "DDD":
        return f"{moment.timetuple().tm_yday:03d}"
    if key == "DAY":
        return moment.strftime("%A")
    if key == "DY":
        return moment.strftime("%a")
    if key in {"HH", "HH12"}:
        return f"{moment.hour % 12 or 12:02d}"
    if key == "HH24":
        return f"{moment.hour:02d}"
    if key == "MI":
        return f"{moment.minute:02d}"
    if key == "SS":
        return f"{moment.second:02d}"
    if key in {"FF", "FF9"}:
        return f"{moment.microsecond:06d}000"
    if key == "FF6":
        return f"{moment.microsecond:06d}"
    if key == "FF3":
        return f"{moment.microsecond // 1000:03d}"
    if key in {"AM", "PM"}:
        return "AM" if moment.hour < 12 else "PM"
    if key == "A.M.":
        return "A.M." if moment.hour < 12 else "P.M."
    if key == "P.M.":
        return "A.M." if moment.hour < 12 else "P.M."
    if key == "D":
        return str((moment.weekday() + 1) % 7 + 1)
    if key == "Q":
        return str((moment.month - 1) // 3 + 1)
    if key == "WW":
        return f"{(moment.timetuple().tm_yday + 6) // 7:02d}"
    if key == "IW":
        return f"{moment.isocalendar().week:02d}"
    if key == "J":
        return str(moment.timetuple().tm_yday + 1721425)
    if key in {"TZH", "TZM", "TZR", "TZD", "TZH:TZM"}:
        total_minutes = int(offset.total_seconds() // 60)
        sign = "+" if total_minutes >= 0 else "-"
        total_minutes = abs(total_minutes)
        hours, minutes = divmod(total_minutes, 60)
        if key == "TZH:TZM" or key == "TZR":
            return f"{sign}{hours:02d}:{minutes:02d}"
        if key == "TZH":
            return f"{sign}{hours:02d}"
        if key == "TZM":
            return f"{minutes:02d}"
        return "UTC" if total_minutes == 0 else f"{sign}{hours:02d}"
    return mask


def _format_number(value: object, mask: str, leading_space: bool = False) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return _text(value)
    normalized = mask.upper().replace("FM", "")
    decimal_index = normalized.find("D")
    if decimal_index < 0:
        decimal_index = normalized.find(".")
    integer_mask = normalized[:decimal_index] if decimal_index >= 0 else normalized
    fractional_mask = normalized[decimal_index + 1 :] if decimal_index >= 0 else ""
    precision = sum(1 for char in fractional_mask if char in {"9", "0"})
    use_group = "G" in integer_mask or "," in integer_mask
    rounded = round(abs(number), precision)
    formatted = f"{rounded:,.{precision}f}" if use_group else f"{rounded:.{precision}f}"
    integer_digits = formatted.split(".")[0].replace(",", "")
    placeholders = sum(1 for char in integer_mask if char in {"9", "0"})
    if len(integer_digits) < placeholders:
        formatted = formatted.rjust(len(formatted) + placeholders - len(integer_digits), " ")
    if leading_space:
        return ("-" if number < 0 else " ") + formatted
    return ("-" if number < 0 else "") + formatted


def _checksum_component(value: object, binary: bool) -> int:
    if value is None:
        return 0
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, int):
        return value & 0xFFFFFFFF
    if isinstance(value, float):
        bits = struct.unpack("<q", struct.pack("<d", float(value)))[0]
        return bits & 0xFFFFFFFF
    if isinstance(value, Decimal):
        sign, digits, exponent = value.as_tuple()
        magnitude = 0
        for digit in digits:
            magnitude = magnitude * 10 + digit
        scale = -exponent if isinstance(exponent, int) and exponent < 0 else 0
        flags = ((scale & 0xFF) << 16) | (0x80000000 if sign else 0)
        result = 17
        for part in (
            magnitude & 0xFFFFFFFF,
            (magnitude >> 32) & 0xFFFFFFFF,
            (magnitude >> 64) & 0xFFFFFFFF,
            flags,
        ):
            result = (result * 31 + part) & 0xFFFFFFFF
        return result
    if isinstance(value, (datetime, date)):
        moment = (
            value
            if isinstance(value, datetime)
            else datetime.combine(value, time())
        )
        if moment.tzinfo is not None:
            moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
        ticks = (
            ((moment.toordinal() - 1) * 86400
             + moment.hour * 3600
             + moment.minute * 60
             + moment.second)
            * 10_000_000
            + moment.microsecond * 10
        )
        return ticks & 0xFFFFFFFF
    if isinstance(value, timedelta):
        ticks = (
            value.days * 86400 * 10_000_000
            + value.seconds * 10_000_000
            + value.microseconds * 10
        )
        return ticks & 0xFFFFFFFF
    text = _text(value)
    if not binary:
        text = text.upper()
    result = 17
    for char in text:
        result = (result * 31 + ord(char)) & 0xFFFFFFFF
    return result


def _parse_inet_value(
    value: object,
) -> tuple[ipaddress.IPv4Address | ipaddress.IPv6Address, int] | None:
    text = _text(value).strip()
    if not text:
        return None
    address_text, separator, prefix_text = text.partition("/")
    try:
        address = ipaddress.ip_address(address_text)
    except ValueError:
        if not address_text.isdigit():
            return None
        try:
            address = ipaddress.ip_address(int(address_text))
        except ValueError:
            return None
    maximum = 32 if address.version == 4 else 128
    if not separator:
        return address, maximum
    if not prefix_text.isdigit():
        return None
    prefix = int(prefix_text)
    if prefix < 0 or prefix > maximum:
        return None
    return address, prefix


def _inet_network(value: object) -> ipaddress.IPv4Network | ipaddress.IPv6Network | None:
    parsed = _parse_inet_value(value)
    if parsed is None:
        return None
    address, prefix = parsed
    return ipaddress.ip_network(f"{address}/{prefix}", strict=False)


def _parse_offset(text: str) -> timedelta | None:
    value = text.strip()
    if not value:
        return None
    if value.upper() == "UTC":
        return timedelta(0)
    match = re.fullmatch(r"([+-])?(\d{1,2}):(\d{2})(?::(\d{2}))?", value)
    if match is not None:
        sign, hours, minutes, seconds = match.groups()
        offset = timedelta(
            hours=int(hours), minutes=int(minutes), seconds=int(seconds or 0)
        )
        return -offset if sign == "-" else offset
    match = re.fullmatch(
        r"([+-])?(\d+)\s*\.\s*(\d{1,2}):(\d{2})(?::(\d{2}))?", value
    )
    if match is not None:
        sign, days, hours, minutes, seconds = match.groups()
        offset = timedelta(
            days=int(days),
            hours=int(hours),
            minutes=int(minutes),
            seconds=int(seconds or 0),
        )
        return -offset if sign == "-" else offset
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return timedelta(
        hours=parsed.hour,
        minutes=parsed.minute,
        seconds=parsed.second,
        microseconds=parsed.microsecond,
    )


def _format_offset(offset: timedelta) -> str:
    total = int(offset.total_seconds())
    sign = "-" if total < 0 else "+"
    total = abs(total)
    return f"{sign}{total // 3600:02d}:{(total % 3600) // 60:02d}"


def _as_timedelta(value: object) -> timedelta | None:
    if value is None:
        return None
    if isinstance(value, timedelta):
        return value
    if isinstance(value, datetime):
        return timedelta(
            hours=value.hour,
            minutes=value.minute,
            seconds=value.second,
            microseconds=value.microsecond,
        )
    if isinstance(value, time):
        return timedelta(
            hours=value.hour,
            minutes=value.minute,
            seconds=value.second,
            microseconds=value.microsecond,
        )
    text = _text(value).strip()
    if not text:
        return None
    match = re.fullmatch(
        r"(-)?(?:(\d+)\.)?(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d{1,7}))?)?", text
    )
    if match is None:
        match = re.fullmatch(
            r"(-)?(\d+)\s+(\d{1,2}):(\d{2}):(\d{2}(?:\.\d{1,7})?)", text
        )
        if match is None:
            return None
        sign, days, hours, minutes, seconds = match.groups()
        fraction = 0
        if "." in seconds:
            seconds, _, digits = seconds.partition(".")
            fraction = int(digits.ljust(6, "0")[:6])
        delta = timedelta(
            days=int(days),
            hours=int(hours),
            minutes=int(minutes),
            seconds=int(seconds),
            microseconds=fraction,
        )
        return -delta if sign else delta
    sign, days, hours, minutes, seconds, fraction = match.groups()
    delta = timedelta(
        days=int(days or 0),
        hours=int(hours),
        minutes=int(minutes),
        seconds=int(seconds or 0),
        microseconds=int((fraction or "").ljust(6, "0")[:6]) if fraction else 0,
    )
    return -delta if sign else delta


def _is_numeric_text(value: object) -> bool:
    text = _text(value).strip()
    if not text:
        return False
    text = text.replace(",", "").strip("$€£¥")
    try:
        float(text)
    except ValueError:
        return False
    return True


def _as_datetime_offset(value: object) -> datetime | None:
    if value is None:
        return None
    local = datetime.now().astimezone().tzinfo
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=local)
    if isinstance(value, date):
        return datetime.combine(value, time()).replace(tzinfo=local)
    text = _text(value).strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(
            text[:-1] + "+00:00" if text.endswith("Z") else text
        )
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=local)


def _timezone_offset_minutes(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        offset = value.utcoffset()
        return 0 if offset is None else int(offset.total_seconds() // 60)
    if isinstance(value, date):
        return 0
    text = _text(value).strip()
    if not text:
        return None
    if text.upper().endswith("Z"):
        return 0
    separator = max(text.rfind("T"), text.rfind(" "))
    if separator >= 0 and separator + 1 < len(text):
        trailing = text[separator + 1:].strip()
        if trailing and trailing[0] in "+-":
            match = re.fullmatch(r"([+-])(\d{1,2})(?::?(\d{2}))?", trailing)
            if match is not None:
                sign = -1 if match.group(1) == "-" else 1
                return sign * (int(match.group(2)) * 60 + int(match.group(3) or 0))
    return 0 if _as_datetime(value) is not None else None


def _parse_ident_parts(text: str) -> list[str] | None:
    if not text.strip():
        return None
    parts: list[str] = []
    current: list[str] = []
    inside_quotes = False
    index = 0
    while index < len(text):
        char = text[index]
        if inside_quotes:
            if char == '"':
                if index + 1 < len(text) and text[index + 1] == '"':
                    current.append('"')
                    index += 2
                    continue
                inside_quotes = False
                index += 1
                continue
            current.append(char)
            index += 1
            continue
        if char == '"':
            inside_quotes = True
            index += 1
            continue
        if char == ".":
            parts.append("".join(current).strip())
            current = []
            index += 1
            continue
        current.append(char)
        index += 1
    if inside_quotes:
        return None
    parts.append("".join(current).strip())
    if not parts or any(not part for part in parts):
        return None
    return parts


def _format_sqlite_strftime(format_text: str, moment: datetime) -> str:
    builder: list[str] = []
    index = 0
    while index < len(format_text):
        char = format_text[index]
        if char != "%" or index + 1 >= len(format_text):
            builder.append(char)
            index += 1
            continue
        token = format_text[index + 1]
        index += 2
        if token == "Y":
            builder.append(f"{moment.year:04d}")
        elif token == "m":
            builder.append(f"{moment.month:02d}")
        elif token == "d":
            builder.append(f"{moment.day:02d}")
        elif token == "H":
            builder.append(f"{moment.hour:02d}")
        elif token == "M":
            builder.append(f"{moment.minute:02d}")
        elif token == "S":
            builder.append(f"{moment.second:02d}")
        elif token == "f":
            builder.append(f"{moment.second:02d}.{moment.microsecond // 1000:03d}")
        elif token == "s":
            builder.append(str(int(moment.replace(tzinfo=timezone.utc).timestamp())))
        elif token == "J":
            oa = (moment - datetime(1899, 12, 30)).total_seconds() / 86400.0
            builder.append(f"{oa + 2415018.5:.6f}")
        elif token == "%":
            builder.append("%")
        else:
            builder.append("%" + token)
    return "".join(builder)


def _apply_sqlite_modifiers(
    moment: datetime, modifiers: tuple[object, ...]
) -> datetime:
    for modifier in modifiers:
        if modifier is None:
            continue
        text = _text(modifier).strip()
        if not text:
            continue
        lowered = text.lower()
        if lowered == "utc":
            moment = moment.astimezone(timezone.utc).replace(tzinfo=None)
            continue
        if lowered == "localtime":
            moment = moment.astimezone().replace(tzinfo=None)
            continue
        match = re.fullmatch(r"([+-])?\s*(\d+)\s+([A-Za-z_]+)", text)
        if match is not None:
            sign = -1 if match.group(1) == "-" else 1
            moment = _apply_delta(
                moment, match.group(3), sign * int(match.group(2))
            )
    return moment


def _oracle_db2_core_function(name: str, values: tuple[object, ...]) -> object:
    if name == "ASCIISTR":
        if _null_values(values, 1):
            return None
        text = _text(values[0])
        encoded = text.encode("utf-16-be")
        builder: list[str] = []
        for index in range(0, len(encoded), 2):
            code = int.from_bytes(encoded[index : index + 2], "big")
            if code <= 0x7F:
                builder.append(chr(code))
            else:
                builder.append(f"\\{code:04X}")
        return "".join(builder)
    if name == "BIN_TO_NUM":
        if not values:
            return None
        accumulator = 0
        for value in values:
            if value is None:
                return None
            accumulator = (accumulator << 1) | (1 if int(_number(value)) != 0 else 0)
        return accumulator
    if name in {"BITAND", "BITOR", "BITXOR", "BITANDNOT"}:
        if len(values) < 2:
            raise errors.ProgrammingError(f"{name}() espera 2 argumentos.")
        if values[0] is None or values[1] is None:
            return None
        try:
            left = int(_number(values[0]))
            right = int(_number(values[1]))
        except (ArithmeticError, TypeError, ValueError):
            return None
        if name == "BITAND":
            return left & right
        if name == "BITOR":
            return left | right
        if name == "BITXOR":
            return left ^ right
        return left & ~right
    if name == "BITNOT":
        if not values:
            raise errors.ProgrammingError("BITNOT() espera 1 argumento.")
        if values[0] is None:
            return None
        try:
            return ~int(_number(values[0]))
        except (ArithmeticError, TypeError, ValueError):
            return None
    if name == "CHARTOROWID":
        return None if _null_values(values, 1) else _text(values[0])
    if name == "COMPOSE":
        return None if _null_values(values, 1) else unicodedata.normalize("NFC", _text(values[0]))
    if name == "DECOMPOSE":
        return None if _null_values(values, 1) else unicodedata.normalize("NFD", _text(values[0]))
    if name == "DBTIMEZONE":
        return "+00:00"
    if name == "EMPTY_BLOB":
        return b""
    if name in {"EMPTY_CLOB", "EMPTY_DBCLOB", "EMPTY_NCLOB"}:
        return ""
    return NOT_HANDLED


_ORACLE_STUB_FUNCTIONS = frozenset(
    {
        "CLUSTER_DETAILS",
        "CLUSTER_DISTANCE",
        "CLUSTER_ID",
        "CLUSTER_PROBABILITY",
        "CLUSTER_SET",
        "CUBE_TABLE",
        "DATAOBJ_TO_MAT_PARTITION",
        "DATAOBJ_TO_PARTITION",
        "FEATURE_COMPARE",
        "FEATURE_DETAILS",
        "FEATURE_ID",
        "FEATURE_SET",
        "FEATURE_VALUE",
        "MAKE_REF",
        "NCGR",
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
        "RATIO_TO_REPORT",
        "SCN_TO_TIMESTAMP",
        "SYS_CONNECT_BY_PATH",
        "SYS_DBURIGEN",
        "SYS_OP_ZONE_ID",
        "SYS_TYPEID",
        "SYS_XMLAGG",
        "SYS_XMLGEN",
        "TIMESTAMP_TO_SCN",
    }
)

_ORACLE_STATS_FUNCTIONS = frozenset(
    {
        "STATS_BINOMIAL_TEST",
        "STATS_CROSSTAB",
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
    }
)


_SQLSERVER_STUB_FUNCTIONS = frozenset(
    {
        "APPLOCK_MODE",
        "APPLOCK_TEST",
        "ASSEMBLYPROPERTY",
        "CERTENCODED",
        "CERTPRIVATEKEY",
        "CURSOR_STATUS",
        "FILE_ID",
        "FILE_IDEX",
        "FILE_NAME",
        "FILEGROUP_ID",
        "FILEGROUP_NAME",
        "FILEGROUPPROPERTY",
        "FILEPROPERTY",
        "FULLTEXTCATALOGPROPERTY",
        "FULLTEXTSERVICEPROPERTY",
        "GET_FILESTREAM_TRANSACTION_CONTEXT",
        "HAS_PERMS_BY_NAME",
        "INDEX_COL",
        "INDEXKEY_PROPERTY",
        "INDEXPROPERTY",
        "MIN_ACTIVE_ROWVERSION",
        "OBJECT_DEFINITION",
        "PWDCOMPARE",
        "PWDENCRYPT",
        "STATS_DATE",
    }
)


def _oracle_stub_function(name: str, values: tuple[object, ...]) -> object:
    return None if name in _ORACLE_STUB_FUNCTIONS | _ORACLE_STATS_FUNCTIONS else NOT_HANDLED


def _sqlserver_stub_function(name: str, values: tuple[object, ...]) -> object:
    return None if name in _SQLSERVER_STUB_FUNCTIONS else NOT_HANDLED


def _uuid_bytes(value: object) -> bytes | None:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value) if len(value) == 16 else None
    text = _text(value).strip().strip("{}").replace("-", "")
    if len(text) != 32:
        return None
    try:
        return bytes.fromhex(text)
    except ValueError:
        return None


def _mysql_extra_function(name: str, values: tuple[object, ...]) -> object:
    if name == "BENCHMARK":
        if len(values) < 2:
            raise errors.ProgrammingError("BENCHMARK() espera contagem e expressao.")
        if values[0] is None:
            return None
        try:
            int(_number(values[0]))
        except (ArithmeticError, TypeError, ValueError):
            return 0
        return 0
    if name == "FIELD":
        if len(values) < 2:
            raise errors.ProgrammingError("FIELD() espera ao menos dois argumentos.")
        if values[0] is None:
            return 0
        candidate = _text(values[0])
        for index, value in enumerate(values[1:], start=1):
            if value is not None and _text(value).casefold() == candidate.casefold():
                return index
        return 0
    if name == "FIND_IN_SET":
        if len(values) < 2:
            return None
        needle = "" if values[0] is None else _text(values[0])
        haystack = "" if values[1] is None else _text(values[1])
        for index, part in enumerate(haystack.split(","), start=1):
            if part.strip() and part.strip().casefold() == needle.casefold():
                return index
        return 0
    if name == "FROM_BASE64":
        if _null_values(values, 1):
            return None
        text = _text(values[0])
        if not text.strip():
            return None
        try:
            return base64.b64decode("".join(text.split()), validate=True)
        except (ValueError, TypeError):
            return None
    if name == "TO_BASE64":
        if _null_values(values, 1):
            return None
        payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode("utf-8")
        return base64.b64encode(payload).decode("ascii")
    if name == "STRCMP":
        if len(values) < 2:
            raise errors.ProgrammingError("STRCMP() espera dois argumentos.")
        if values[0] is None or values[1] is None:
            return None
        left = _text(values[0])
        right = _text(values[1])
        return -1 if left < right else 1 if left > right else 0
    if name in {"UUID_TO_BIN", "BIN_TO_UUID"}:
        if not values:
            raise errors.ProgrammingError(f"{name}() espera ao menos um argumento.")
        if values[0] is None:
            return None
        swap = False
        if len(values) > 1 and values[1] is not None:
            try:
                swap = int(_number(values[1])) != 0
            except (ArithmeticError, TypeError, ValueError):
                swap = False
        payload = _uuid_bytes(values[0])
        if payload is None:
            return None
        swap_map = [6, 7, 4, 5, 0, 1, 2, 3, 8, 9, 10, 11, 12, 13, 14, 15]
        unswap_map = [4, 5, 6, 7, 2, 3, 0, 1, 8, 9, 10, 11, 12, 13, 14, 15]
        if name == "UUID_TO_BIN":
            return bytes(payload[index] for index in (swap_map if swap else range(16)))
        normalized = bytes(payload[index] for index in (unswap_map if swap else range(16)))
        text = normalized.hex()
        return (
            f"{text[0:8]}-{text[8:12]}-{text[12:16]}-"
            f"{text[16:20]}-{text[20:32]}"
        )
    if name == "WEIGHT_STRING":
        if _null_values(values, 1):
            return None
        if isinstance(values[0], bytes):
            return bytes(values[0])
        return _text(values[0]).upper().encode("utf-8")
    return NOT_HANDLED


def _platform_function(name: str, values: tuple[object, ...]) -> object:
    if name in {"CONTAINS", "FREETEXT", "MATCH_AGAINST"}:
        if len(values) < 2 or values[0] is None or values[1] is None:
            return 0
        haystack = _text(values[0])
        query = _text(values[1]).upper()
        terms = re.findall(r"[A-Za-z0-9_]+", query)
        if not terms:
            return 0
        matched = [term for term in terms if term.casefold() in haystack.casefold()]
        if name == "MATCH_AGAINST":
            return len(matched)
        if name == "FREETEXT":
            return 1 if matched else 0
        return 1 if len(matched) == len(terms) else 0
    if name in {"FOUND_ROWS", "ROW_COUNT"}:
        return 0
    if name == "REF":
        return values[0] if values else None
    if name in {"LIKELY", "UNLIKELY", "LIKELIHOOD"}:
        return None if _null_values(values, 1) else values[0]
    if name == "DEPTH":
        return None if _null_values(values, 1) else 1
    if name == "DEREF":
        return values[0] if values else None
    if name == "DUMP":
        if _null_values(values, 1):
            return None
        text = _text(values[0])
        return f"Typ=1 Len={len(text)}"
    if name == "EXISTSNODE":
        return None if _null_values(values, 1) else 1
    if name == "BFILENAME":
        return None if _null_values(values, 2) else f"{_text(values[0])}/{_text(values[1])}"
    if name == "DAYS":
        if _null_values(values, 1):
            return None
        if isinstance(values[0], timedelta):
            return values[0].days
        moment = _as_datetime(values[0])
        return None if moment is None else moment.toordinal()
    if name == "COMPRESS":
        if _null_values(values, 1):
            return None
        payload = (
            values[0]
            if isinstance(values[0], bytes)
            else _text(values[0]).encode("utf-8")
        )
        import gzip
        compressed = bytearray(gzip.compress(payload, compresslevel=9, mtime=0))
        if len(compressed) >= 10:
            compressed[8] = 0x04
            compressed[9] = 0x00
        return bytes(compressed)
    if name == "DECOMPRESS":
        if _null_values(values, 1) or not isinstance(values[0], bytes):
            return None
        import gzip
        try:
            return gzip.decompress(values[0])
        except OSError:
            return None
    if name == "LNNVL":
        if _null_values(values, 1):
            return 1
        return 0 if bool(values[0]) else 1
    if name == "MAKE_INTERVAL":
        numbers = [int(_number(value)) if value is not None else 0 for value in values]
        while len(numbers) < 7:
            numbers.append(0)
        return timedelta(
            days=numbers[0] * 365 + numbers[1] * 30 + numbers[2] * 7 + numbers[3],
            hours=numbers[4],
            minutes=numbers[5],
            seconds=numbers[6],
        )
    if name == "NEW_TIME":
        if len(values) < 3 or values[0] is None:
            return None
        moment = _as_datetime(values[0])
        from_offset = _parse_offset(_text(values[1]))
        to_offset = _parse_offset(_text(values[2]))
        if moment is None or from_offset is None or to_offset is None:
            return None
        return moment + (to_offset - from_offset)
    if name == "ORA_INVOKING_USER":
        return "SYS"
    if name == "ORA_INVOKING_USERID":
        return 1
    if name == "ATN2":
        if _null_values(values, 2):
            return None
        return math.atan2(float(_number(values[0])), float(_number(values[1])))
    if name == "CHARSET":
        return None if _null_values(values, 1) else "utf8mb4"
    if name == "COERCIBILITY":
        return None if _null_values(values, 1) else 0
    if name == "COLLATION":
        return None if _null_values(values, 1) else "BINARY"
    if name.startswith("CON_") and name in {"CON_DBID_TO_ID", "CON_GUID_TO_ID", "CON_NAME_TO_ID", "CON_UID_TO_ID"}:
        if _null_values(values, 1):
            return None
        try:
            return int(_number(values[0]))
        except (TypeError, ValueError):
            return None
    if name.startswith("ERROR_"):
        return "" if name in {"ERROR_MESSAGE", "ERROR_PROCEDURE"} else 0
    if name == "GLOB":
        if _null_values(values, 2):
            return None
        import fnmatch
        return 1 if fnmatch.fnmatchcase(_text(values[0]), _text(values[1])) else 0
    if name == "HOST":
        if not values or values[0] is None:
            return None
        parsed = _parse_inet_value(values[0])
        return None if parsed is None else str(parsed[0])
    if name in {"HOSTMASK", "NETMASK"}:
        network = _inet_network(values[0]) if values else None
        if network is None:
            return None
        return str(network.hostmask if name == "HOSTMASK" else network.netmask)
    if name == "NETWORK":
        network = _inet_network(values[0]) if values else None
        if network is None:
            return None
        return f"{network.network_address}/{network.prefixlen}"
    if name == "INET_SAME_FAMILY":
        if _null_values(values, 2):
            return None
        first = _parse_inet_value(values[0])
        second = _parse_inet_value(values[1])
        if first is None or second is None:
            return None
        return 1 if first[0].version == second[0].version else 0
    if name == "ITERATION_NUMBER":
        return 1
    if name == "MIN_SCALE":
        if _null_values(values, 1):
            return None
        value = values[0]
        if isinstance(value, Decimal):
            text = format(value, "f")
        elif isinstance(value, float):
            text = format(value, ".17g")
        else:
            text = _text(value)
        exponent = max(text.find("e"), text.find("E"))
        if exponent >= 0:
            try:
                text = format(Decimal(text), "f")
            except Exception:
                text = text[:exponent]
        if "." not in text:
            return 0
        return len(text.split(".", 1)[1].rstrip("0"))
    if name == "OCT":
        return None if _null_values(values, 1) else oct(int(_number(values[0])))[2:]
    if name == "ORD":
        if _null_values(values, 1):
            return None
        encoded = _text(values[0]).encode("utf-8")
        return encoded[0] if encoded else 0
    if name == "MASKLEN":
        if _null_values(values, 1):
            return None
        parsed = _parse_inet_value(values[0])
        return None if parsed is None else parsed[1]
    if name == "MEMBER_OF":
        if _null_values(values, 2):
            return None
        candidate = values[0]
        if not isinstance(candidate, (dict, list, bool, int, float)) and candidate is not None:
            text = _text(candidate)
            trimmed = text.lstrip()
            if trimmed[:1] in "{[\"-" or trimmed[:4].lower() in {"true", "fals", "null"} or (
                trimmed[:1].isdigit()
            ):
                try:
                    candidate = json.loads(text)
                except ValueError:
                    candidate = text
        try:
            document = json.loads(_text(values[1]))
        except ValueError:
            return None
        if not isinstance(document, list):
            return None
        for item in document:
            if isinstance(item, bool) != isinstance(candidate, bool):
                continue
            if item == candidate:
                return 1
        return 0
    if name == "NORMALIZE":
        if _null_values(values, 1):
            return None
        import unicodedata
        form = _text(values[1]).strip().upper() if len(values) > 1 and values[1] is not None else "NFC"
        chosen = "NFKD" if form == "NFKD" else "NFKC" if form == "NFKC" else "NFD" if form == "NFD" else "NFC"
        return unicodedata.normalize(chosen, _text(values[0]))
    if name in {"NUM_NONNULLS", "NUM_NULLS"}:
        count = sum(1 for value in values if value is not None)
        return count if name == "NUM_NONNULLS" else len(values) - count
    if name in {"NUMTODSINTERVAL", "NUMTOYMINTERVAL"}:
        if _null_values(values, 2):
            return None
        number = float(_number(values[0]))
        unit = _text(values[1]).strip().upper()
        if name == "NUMTOYMINTERVAL":
            if unit in {"YEAR", "YEARS"}:
                return timedelta(days=365.0 * number)
            if unit in {"MONTH", "MONTHS"}:
                return timedelta(days=30.0 * number)
            return None
        if unit in {"DAY", "DAYS"}:
            return timedelta(days=number)
        if unit in {"HOUR", "HOURS"}:
            return timedelta(hours=number)
        if unit in {"MINUTE", "MINUTES"}:
            return timedelta(minutes=number)
        if unit in {"SECOND", "SECONDS"}:
            return timedelta(seconds=number)
        return None
    if name in {"ORA_HASH", "STANDARD_HASH"}:
        if _null_values(values, 1):
            return None
        payload = _text(values[0]).encode("utf-8")
        if name == "ORA_HASH":
            digest = hashlib.md5(payload).digest()
            hash_value = 0
            for byte in digest:
                hash_value = (hash_value * 31 + byte) & 0xFFFFFFFF
                if hash_value >= 0x80000000:
                    hash_value -= 0x100000000
            return abs(hash_value)
        algorithm = _text(values[1]).upper() if len(values) > 1 and values[1] is not None else "SHA1"
        digest = {
            "MD5": hashlib.md5,
            "SHA256": hashlib.sha256,
            "SHA384": hashlib.sha384,
            "SHA512": hashlib.sha512,
        }.get(algorithm, hashlib.sha1)
        return digest(payload).hexdigest().upper()
    if name in {"RAWTONHEX", "REFTOHEX"}:
        if _null_values(values, 1):
            return None
        payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode("utf-8")
        return payload.hex().upper()
    if name in {"ROWIDTOCHAR", "ROWTONCHAR"}:
        return None if _null_values(values, 1) else _text(values[0])
    if name == "STRFTIME":
        if not values or values[0] is None:
            return None
        format_text = _text(values[0])
        if len(values) <= 1 or values[1] is None:
            moment = datetime.now()
        else:
            moment = _as_datetime(values[1])
            if moment is None:
                try:
                    moment = datetime.fromtimestamp(
                        float(_number(values[1])), timezone.utc
                    ).replace(tzinfo=None)
                except (TypeError, ValueError, OSError, OverflowError):
                    return None
        moment = _apply_sqlite_modifiers(moment, values[2:])
        return _format_sqlite_strftime(format_text, moment)
    if name == "STRING_ESCAPE":
        if _null_values(values, 2):
            return None
        mode = _text(values[1])
        if mode.lower() != "json":
            raise errors.NotSupportedError(
                "STRING_ESCAPE() currently supports only 'json' in the mock."
            )
        builder: list[str] = []
        for char in _text(values[0]):
            code = ord(char)
            if char == '"':
                builder.append('\\"')
            elif char == "\\":
                builder.append("\\\\")
            elif char == "\b":
                builder.append("\\b")
            elif char == "\f":
                builder.append("\\f")
            elif char == "\n":
                builder.append("\\n")
            elif char == "\r":
                builder.append("\\r")
            elif char == "\t":
                builder.append("\\t")
            elif code < 0x20:
                builder.append(f"\\u{code:04x}")
            else:
                builder.append(char)
        return "".join(builder)
    if name in {"SWITCHOFFSET", "TODATETIMEOFFSET"}:
        if _null_values(values, 2):
            return None
        offset = _parse_offset(_text(values[1]))
        if offset is None:
            return None
        if name == "TODATETIMEOFFSET":
            moment = _as_datetime(values[0])
            if moment is None:
                return None
            return moment.replace(tzinfo=timezone(offset))
        moment = _as_datetime_offset(values[0])
        if moment is None:
            return None
        return moment.astimezone(timezone(offset))
    if name == "SYS_EXTRACT_UTC":
        if _null_values(values, 1):
            return None
        moment = _as_datetime_offset(values[0])
        if moment is None:
            return None
        return moment.astimezone(timezone.utc).replace(tzinfo=None)
    if name in {"TIMESTAMP_TO_SCN", "SCN_TO_TIMESTAMP"}:
        return None
    if name == "VSIZE":
        if _null_values(values, 1):
            return None
        value = values[0]
        return len(value) if isinstance(value, bytes) else len(_text(value).encode("utf-8"))
    if name == "AGE":
        if not values or values[0] is None:
            return None
        left = _as_datetime(values[0])
        if left is None:
            return None
        if len(values) == 1:
            return datetime.now() - left
        if values[1] is None:
            return None
        right = _as_datetime(values[1])
        return None if right is None else left - right
    if name in {"NLS_CHARSET_DECL_LEN", "NLS_CHARSET_ID"}:
        return 0
    if name == "NLS_CHARSET_NAME":
        return "AL32UTF8"
    if name == "NLS_COLLATION_ID":
        return 0
    if name == "NLS_COLLATION_NAME":
        return "BINARY"
    if name in {"NLS_INITCAP"}:
        return None if _null_values(values, 1) else _init_cap(_text(values[0]))
    if name == "NLS_LOWER":
        return None if _null_values(values, 1) else _text(values[0]).lower()
    if name == "NLS_UPPER":
        return None if _null_values(values, 1) else _text(values[0]).upper()
    if name == "NLSSORT":
        return None if _null_values(values, 1) else _text(values[0])
    if name in {"CHECKSUM", "BINARY_CHECKSUM"}:
        hash_value = 17
        for value in values:
            hash_value = (hash_value * 31 + _checksum_component(value, name == "BINARY_CHECKSUM")) & 0xFFFFFFFF
        if not values:
            return 0
        return hash_value - 0x100000000 if hash_value >= 0x80000000 else hash_value
    if name == "NEWSEQUENTIALID":
        return str(uuid.uuid1())
    if name in {"NEWID", "SYS_GUID"}:
        return str(uuid.uuid4())
    if name in {"SQLITE3_RESULT_ZEROBLOB", "ZEROBLOB"}:
        if not values or values[0] is None:
            return None
        try:
            count = int(_number(values[0]))
        except (TypeError, ValueError):
            return None
        return bytes(max(0, count))
    if name == "SQUARE":
        if _null_values(values, 1):
            return None
        try:
            return float(_number(values[0])) ** 2
        except (TypeError, ValueError):
            return None
    if name == "REMAINDER":
        if _null_values(values, 2):
            return None
        try:
            divisor = float(_number(values[1]))
            if divisor == 0:
                return float("nan")
            return math.remainder(float(_number(values[0])), divisor)
        except (TypeError, ValueError):
            return None
    if name == "NANVL":
        if not values:
            return None
        if values[0] is None:
            return values[1] if len(values) > 1 else None
        try:
            number = float(_number(values[0]))
        except (TypeError, ValueError):
            return None
        if math.isnan(number):
            return values[1] if len(values) > 1 else None
        return values[0]
    if name == "WIDTH_BUCKET":
        if len(values) < 4 or any(value is None for value in values[:4]):
            return None
        value, low, high = (float(_number(item)) for item in values[:3])
        count = int(_number(values[3]))
        if high <= low or count <= 0:
            return None
        if value < low:
            return 0
        if value >= high:
            return count + 1
        return int((value - low) / (high - low) * count) + 1
    if name == "STR":
        if _null_values(values, 1):
            return None
        try:
            number = Decimal(_text(values[0]).strip())
        except (ArithmeticError, ValueError):
            return None
        length = int(_number(values[1])) if len(values) > 1 and values[1] is not None else 10
        decimals = int(_number(values[2])) if len(values) > 2 and values[2] is not None else 0
        decimals = min(16, max(0, decimals))
        if length <= 0:
            return ""
        rounded = number.quantize(
            Decimal(1).scaleb(-decimals), rounding=ROUND_HALF_UP
        )
        text = f"{rounded:.{decimals}f}"
        if len(text) > length:
            return "*" * length
        return text.rjust(length)
    if name in {"TO_BINARY_DOUBLE", "TO_BINARY_FLOAT"}:
        value = values[0] if values else None
        if value is None:
            return 0.0
        return float(_number(value))
    if name == "TO_ASCII":
        if _null_values(values, 1):
            return None
        import unicodedata
        decomposed = unicodedata.normalize("NFD", _text(values[0]))
        return "".join(ch for ch in decomposed if ord(ch) <= 0x7F)
    if name == "UNISTR":
        if _null_values(values, 1):
            return None
        text = _text(values[0])
        builder: list[str] = []
        index = 0
        while index < len(text):
            char = text[index]
            if char == "\\" and index + 1 < len(text):
                if text[index + 1] == "+" and index + 9 < len(text):
                    try:
                        builder.append(chr(int(text[index + 2:index + 8], 16)))
                        index += 8
                        continue
                    except ValueError:
                        pass
                if index + 5 <= len(text):
                    try:
                        builder.append(chr(int(text[index + 1:index + 5], 16)))
                        index += 5
                        continue
                    except ValueError:
                        pass
            builder.append(char)
            index += 1
        return "".join(builder)
    if name == "UNISTR_QUOTE":
        if _null_values(values, 1):
            return None
        return "'" + _text(values[0]).replace("'", "''") + "'"
    if name in {"TO_BLOB", "TO_CLOB", "TO_LOB", "TO_MULTI_BYTE", "TO_NCHAR", "TO_NCLOB", "TO_SINGLE_BYTE"}:
        return None if _null_values(values, 1) else _text(values[0])
    if name == "TYPEOF":
        value = values[0] if values else None
        if value is None:
            return "null"
        if isinstance(value, bool) or isinstance(value, int):
            return "integer"
        if isinstance(value, (float, Decimal)):
            return "real"
        if isinstance(value, bytes):
            return "blob"
        return "text"
    if name == "UNIXEPOCH":
        if not values or values[0] is None:
            return int(datetime.now(timezone.utc).timestamp())
        moment = _as_datetime(values[0])
        return None if moment is None else int(moment.replace(tzinfo=timezone.utc).timestamp())
    if name in {"UTC_DATE", "CURRENT_DATE"}:
        return datetime.now(timezone.utc).date()
    if name in {"UTC_TIME", "CURRENT_TIME"}:
        return datetime.now(timezone.utc).time().replace(microsecond=0)
    if name in {"UTC_TIMESTAMP", "CURRENT_TIMESTAMP"}:
        return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
    if name == "TIMEDIFF":
        if _null_values(values, 2):
            return None
        left_date, right_date = _as_datetime(values[0]), _as_datetime(values[1])
        if left_date is not None and right_date is not None:
            return left_date - right_date
        left, right = _as_time(values[0]), _as_time(values[1])
        if left is None or right is None:
            return None
        return (
            timedelta(
                hours=left.hour,
                minutes=left.minute,
                seconds=left.second,
                microseconds=left.microsecond,
            )
            - timedelta(
                hours=right.hour,
                minutes=right.minute,
                seconds=right.second,
                microseconds=right.microsecond,
            )
        )
    if name == "TZ_OFFSET":
        if not values:
            local = datetime.now().astimezone().utcoffset() or timedelta(0)
            return _format_offset(local)
        if values[0] is None:
            return None
        offset = _parse_offset(_text(values[0]))
        return None if offset is None else _format_offset(offset)
    if name == "SESSIONTIMEZONE":
        local = datetime.now().astimezone().utcoffset() or timedelta(0)
        return _format_offset(local)
    if name in {"SYSDATE", "SYSTEMDATE", "SYSTIMESTAMP", "SYSDATETIMEOFFSET", "SYSUTCDATETIME", "STATEMENT_TIMESTAMP", "TRANSACTION_TIMESTAMP", "CLOCK_TIMESTAMP"}:
        return datetime.now().replace(microsecond=0)
    if name == "DATETIMEOFFSETFROMPARTS":
        if len(values) < 10 or any(value is None for value in values[:10]):
            return None
        try:
            parts = [int(_number(value)) for value in values[:10]]
            base = datetime(
                parts[0], parts[1], parts[2], parts[3], parts[4], parts[5]
            ) + timedelta(
                microseconds=_fraction_microseconds(parts[6], parts[9])
            )
            offset = timedelta(minutes=parts[7] * 60 + parts[8])
            return base.replace(tzinfo=timezone(offset))
        except (TypeError, ValueError, OverflowError):
            return None
    if name == "MAKE_TIMESTAMPTZ":
        if len(values) < 6 or any(value is None for value in values[:6]):
            return None
        try:
            parts = [int(_number(value)) for value in values[:6]]
            return datetime(*parts).replace(
                tzinfo=datetime.now().astimezone().tzinfo
            )
        except (TypeError, ValueError, OverflowError):
            return None
    if name == "FROM_TZ":
        if _null_values(values, 2):
            return None
        moment = _as_datetime(values[0])
        offset = _parse_offset(_text(values[1]))
        if moment is None or offset is None:
            return None
        return moment.replace(tzinfo=timezone(offset))
    if name == "VALIDATE_CONVERSION":
        if len(values) < 2 or values[0] is None:
            return 0
        normalized = _text(values[1]).strip().upper()
        if not normalized:
            return 0
        if normalized == "NUMBER":
            try:
                float(_number(values[0]))
                return 1
            except (TypeError, ValueError):
                return 0
        if normalized in {"DATE", "TIMESTAMP"}:
            return 1 if _as_datetime(values[0]) is not None else 0
        return 1
    if name in {"QUOTE_IDENT", "QUOTE_LITERAL"}:
        if _null_values(values, 1):
            return None
        if name == "QUOTE_IDENT":
            return '"' + _text(values[0]).replace('"', '""') + '"'
        return "'" + _text(values[0]).replace("'", "''") + "'"
    if name == "PARSENAME":
        if _null_values(values, 2):
            return None
        parts = _text(values[0]).split(".")
        index = int(_number(values[1]))
        return parts[-index] if 1 <= index <= 4 and index <= len(parts) else None
    if name == "PARSE_IDENT":
        if _null_values(values, 1):
            return None
        return _parse_ident_parts(_text(values[0]))
    if name in {"TO_DSINTERVAL", "TO_YMINTERVAL"}:
        return None if _null_values(values, 1) else _as_timedelta(values[0])
    return NOT_HANDLED


def _utility_function(name: str, values: tuple[object, ...]) -> object:
    if name in {"CHR"}:
        if _null_values(values, 1):
            return None
        try:
            code = int(_number(values[0]))
            if code < 0 or code > 0x10FFFF or 0xD800 <= code <= 0xDFFF:
                return None
            return chr(code)
        except (TypeError, ValueError, OverflowError):
            return None
    if name == "DATALENGTH":
        if _null_values(values, 1):
            return None
        value = values[0]
        return len(value) if isinstance(value, bytes) else len(_text(value).encode("ascii", "replace"))
    if name in {"ISNUMERIC", "ISDATE"}:
        if _null_values(values, 1):
            return 0
        if name == "ISNUMERIC":
            return 1 if _is_numeric_text(values[0]) else 0
        return 1 if _as_datetime(values[0]) is not None else 0
    if name == "LCM":
        if _null_values(values, 2):
            return None
        return math.lcm(int(_number(values[0])), int(_number(values[1])))
    if name == "DIV":
        if _null_values(values, 2):
            return None
        try:
            left = int(_number(values[0]))
            right = int(_number(values[1]))
        except (TypeError, ValueError):
            return None
        if right == 0:
            return None
        quotient = abs(left) // abs(right)
        return quotient if (left >= 0) == (right >= 0) else -quotient
    if name == "ELT":
        if not values or values[0] is None:
            return None
        index = int(_number(values[0]))
        return values[index] if 1 <= index < len(values) else None
    if name == "MAKE_SET":
        if _null_values(values, 1):
            return None
        bits = int(_number(values[0]))
        selected = [
            _text(value)
            for position, value in enumerate(values[1:], start=1)
            if bits & (1 << (position - 1))
        ]
        return ",".join(selected) if selected else None
    if name == "EXPORT_SET":
        if _null_values(values, 3):
            return None
        bits = int(_number(values[0]))
        on, off = _text(values[1]), _text(values[2])
        separator = _text(values[3]) if len(values) > 3 and values[3] is not None else ","
        count = 64
        if len(values) > 4 and values[4] is not None:
            parsed = int(_number(values[4]))
            if parsed > 0:
                count = parsed
        return separator.join(on if bits & (1 << index) else off for index in range(count))
    if name in {"HEXTORAW", "RAWTOHEX"}:
        if _null_values(values, 1):
            return None
        if name == "HEXTORAW":
            payload = _text(values[0]).strip()
            if payload.lower().startswith("0x"):
                payload = payload[2:]
            elif len(payload) >= 3 and payload[0] in "xX" and payload[1] == "'" and payload[-1] == "'":
                payload = payload[2:-1]
            try:
                return bytes.fromhex(payload)
            except ValueError:
                return None
        payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode()
        return payload.hex().upper()
    if name == "FORMATMESSAGE":
        return _printf(values)
    if name == "CONV":
        if _null_values(values, 3):
            return None
        try:
            source_base = abs(int(_number(values[1])))
            target_base = abs(int(_number(values[2])))
        except (TypeError, ValueError):
            return None
        source_base = min(36, max(2, source_base))
        target_base = min(36, max(2, target_base))
        text = _text(values[0]).strip()
        if not text:
            return None
        try:
            number = int(text, source_base)
        except ValueError:
            return None
        digits = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        sign = "-" if number < 0 else ""
        number = abs(number)
        if number == 0:
            return "0"
        result = ""
        while number:
            number, remainder = divmod(number, target_base)
            result = digits[remainder] + result
        return sign + result
    if name in {"MAKE_DATE", "MAKE_TIME", "MAKE_TIMESTAMP", "EOMONTH"}:
        if not values or values[0] is None:
            return None
        if name == "EOMONTH":
            moment = _as_datetime(values[0])
            if moment is None:
                return None
            months = int(_number(values[1])) if len(values) > 1 and values[1] is not None else 0
            moment = _shift_months(moment, months)
            return moment.replace(day=monthrange(moment.year, moment.month)[1])
        numbers = [int(_number(value)) for value in values]
        if name == "MAKE_DATE" and len(numbers) >= 3:
            return date(numbers[0], numbers[1], numbers[2])
        if name == "MAKE_TIME" and len(numbers) >= 3:
            return time(numbers[0], numbers[1], numbers[2])
        if name == "MAKE_TIMESTAMP" and len(numbers) >= 3:
            return datetime(
                numbers[0], numbers[1], numbers[2],
                numbers[3] if len(numbers) > 3 else 0,
                numbers[4] if len(numbers) > 4 else 0,
                numbers[5] if len(numbers) > 5 else 0,
            )
    if name == "JULIANDAY":
        if _null_values(values, 1):
            return None
        moment = _as_datetime(values[0])
        if moment is None:
            return None
        return moment.toordinal() + 1721424.5 + (
            moment.hour * 3600 + moment.minute * 60 + moment.second
        ) / 86400
    return NOT_HANDLED


_REGEX_FUNCTIONS = frozenset(
    {
        "REGEXP_LIKE",
        "REGEXP_MATCH",
        "REGEXP_REPLACE",
        "REGEXP_SUBSTR",
        "REGEXP_INSTR",
        "REGEXP_COUNT",
    }
)


def _evaluate_regex(
    name: str, values: tuple[object, ...], provider: str
) -> object:
    if len(values) < 2 or values[0] is None or values[1] is None:
        return None
    source = _text(values[0])
    pattern = _text(values[1])
    if not pattern:
        return None
    is_mysql = provider in MYSQL_PROVIDERS
    is_oracle = provider in ORACLE_PROVIDERS or provider in DB2_PROVIDERS
    position = 1
    occurrence = 1
    return_option = 0
    match_type = ""
    flags = 0
    if is_mysql:
        if len(values) >= 3 and values[2] is not None:
            try:
                position = max(1, int(_number(values[2])))
            except (TypeError, ValueError):
                position = 1
        if len(values) >= 4 and values[3] is not None:
            try:
                occurrence = max(1, int(_number(values[3])))
            except (TypeError, ValueError):
                occurrence = 1
        if len(values) >= 5 and values[4] is not None:
            try:
                return_option = int(_number(values[4]))
            except (TypeError, ValueError):
                return_option = 0
        if len(values) >= 6 and values[5] is not None:
            match_type = _text(values[5]).lower()
        flags = re.IGNORECASE
        if "c" in match_type:
            flags &= ~re.IGNORECASE
        if "i" in match_type:
            flags |= re.IGNORECASE
        if "m" in match_type:
            flags |= re.MULTILINE
        if "n" in match_type:
            flags |= re.DOTALL
    elif is_oracle:
        if len(values) >= 3 and values[2] is not None:
            try:
                position = max(1, int(_number(values[2])))
            except (TypeError, ValueError):
                position = 1
        if len(values) >= 4 and values[3] is not None:
            try:
                occurrence = max(1, int(_number(values[3])))
            except (TypeError, ValueError):
                occurrence = 1
    elif len(values) >= 4 and values[3] is not None:
        modifier = _text(values[3])
        if "i" in modifier:
            flags |= re.IGNORECASE
        if "m" in modifier:
            flags |= re.MULTILINE
        if "s" in modifier:
            flags |= re.DOTALL
    start_index = min(len(source), max(0, position - 1))
    scoped = source[start_index:]
    try:
        compiled = re.compile(pattern, flags)
        if name == "REGEXP_MATCH" and provider in POSTGRES_PROVIDERS:
            match = compiled.search(source)
            if match is None:
                return None
            if match.re.groups:
                return [match.group(index) for index in range(1, match.re.groups + 1)]
            return [match.group(0)]
        if name in {"REGEXP_LIKE", "REGEXP_MATCH"}:
            return 1 if compiled.search(scoped) else 0
        if name == "REGEXP_COUNT":
            return len(compiled.findall(scoped))
        if name == "REGEXP_REPLACE":
            replacement = (
                _text(values[2]) if len(values) >= 3 and values[2] is not None else ""
            )
            replacement = re.sub(r"\$(\d+)", r"\\\1", replacement)
            if is_oracle:
                return compiled.sub(replacement, source)
            if is_mysql and len(values) >= 4 and values[3] is not None:
                matches = list(compiled.finditer(scoped))
                if not matches:
                    return scoped
                target = matches[min(occurrence, len(matches)) - 1]
                return (
                    scoped[: target.start()]
                    + replacement
                    + scoped[target.end():]
                )
            return compiled.sub(replacement, scoped)
        matches = list(compiled.finditer(scoped))
        if not matches:
            return None if name == "REGEXP_SUBSTR" else 0
        target = matches[min(occurrence, len(matches)) - 1]
        if name == "REGEXP_INSTR":
            if is_mysql and return_option == 1:
                return start_index + target.start() + len(target.group(0))
            return start_index + target.start() + 1
        return target.group(0)
    except re.error:
        return None


def _conditional_decode(values: tuple[object, ...]) -> object:
    """Evaluate Oracle/DB2 conditional DECODE semantics."""

    if len(values) < 3:
        return None
    candidate = values[0]
    pairs = (len(values) - 1) // 2
    for index in range(pairs):
        if candidate == values[1 + index * 2]:
            return values[2 + index * 2]
    return values[-1] if (len(values) - 1) % 2 == 1 else None


def _db2_conversion_function(name: str, values: tuple[object, ...]) -> object:
    """Convert values through DB2's type-named scalar functions."""

    if not values or values[0] is None:
        return None
    value = values[0]
    try:
        if name in {"BIGINT", "INT", "INTEGER", "SMALLINT"}:
            return int(_number(value))
        if name == "DECIMAL":
            return Decimal(_text(value).strip())
        if name in {
            "DOUBLE",
            "FLOAT",
            "REAL",
            "DOUBLE_PRECISION",
            "FLOAT4",
            "FLOAT8",
        }:
            return float(_number(value))
        return _text(value)
    except (TypeError, ValueError, ArithmeticError):
        return None


def _regex_and_misc_function(name: str, values: tuple[object, ...]) -> object:
    if name in {"RANDOM_BYTES", "RANDOMBLOB"}:
        if _null_values(values, 1):
            return None
        return os.urandom(max(0, int(_number(values[0]))))
    if name in {"SLEEP"}:
        if any(value is None for value in values):
            return None
        return 0
    if name == "QUOTE":
        if not values or values[0] is None:
            return "NULL"
        escaped = _text(values[0]).replace("\\", "\\\\").replace("'", "\\'")
        return "'" + escaped + "'"
    if name == "NAME_CONST":
        return values[1] if len(values) > 1 else None
    if name == "REGEXP_SPLIT_TO_ARRAY":
        if _null_values(values, 2):
            return None
        try:
            return re.split(_text(values[1]), _text(values[0]))
        except re.error:
            return None
    if name == "STRING_TO_ARRAY":
        if _null_values(values, 2):
            return None
        return _text(values[0]).split(_text(values[1]))
    return NOT_HANDLED


def _numeric_function(name: str, values: tuple[object, ...]) -> object:
    if name == "PI":
        return math.pi
    if name == "RAND":
        if values and values[0] is not None:
            return random.Random(int(_number(values[0]))).random()
        return random.random()
    if name == "BIN":
        if _null_values(values, 1):
            return None
        try:
            number = int(_number(values[0]))
        except (TypeError, ValueError):
            return None
        if number < 0:
            number &= 0xFFFFFFFFFFFFFFFF
        return bin(number)[2:]
    if _null_values(values, 1):
        return None
    try:
        number = float(_number(values[0]))
        if name in {"ABS", "ABSVAL"}:
            return abs(_number(values[0]))
        if name == "ACOS":
            return math.acos(number) if -1 <= number <= 1 else float("nan")
        if name == "ASIN":
            return math.asin(number) if -1 <= number <= 1 else float("nan")
        if name == "ATAN":
            return math.atan(number)
        if name == "ATAN2":
            if len(values) < 2 or values[1] is None:
                return None
            return math.atan2(number, float(_number(values[1])))
        if name == "COS":
            return math.cos(number)
        if name == "COSH":
            return math.cosh(number)
        if name == "COT":
            return None if math.tan(number) == 0 else 1 / math.tan(number)
        if name == "DEGREES":
            return math.degrees(number)
        if name == "RADIANS":
            return math.radians(number)
        if name == "EXP":
            return math.exp(number)
        if name == "LN":
            return math.log(number) if number > 0 else None
        if name == "LOG10":
            return math.log10(number) if number > 0 else None
        if name == "LOG2":
            return math.log2(number) if number > 0 else None
        if name == "LOG":
            if len(values) < 2:
                return math.log(number) if number > 0 else None
            if values[1] is None:
                return None
            base = float(_number(values[0]))
            value = float(_number(values[1]))
            return math.log(value, base) if value > 0 and base > 0 and base != 1 else None
        if name == "SIN":
            return math.sin(number)
        if name == "SINH":
            return math.sinh(number)
        if name == "TAN":
            return math.tan(number)
        if name == "TANH":
            return math.tanh(number)
        if name == "ACOSH":
            return math.acosh(number)
        if name == "ASINH":
            return math.asinh(number)
        if name == "ATANH":
            return math.atanh(number)
    except (ValueError, OverflowError, ZeroDivisionError):
        return None
    return NOT_HANDLED


_CULTURE_MONTHS = {
    "en": ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"),
    "pt": ("janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"),
    "de": ("Januar", "Februar", "März", "April", "Mai", "Juni", "Juli", "August", "September", "Oktober", "November", "Dezember"),
    "fr": ("janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre", "novembre", "décembre"),
    "es": ("enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"),
    "it": ("gennaio", "febbraio", "marzo", "aprile", "maggio", "giugno", "luglio", "agosto", "settembre", "ottobre", "novembre", "dicembre"),
    "he": ("ינואר", "פברואר", "מרץ", "אפריל", "מאי", "יוני", "יולי", "אוגוסט", "ספטמבר", "אוקטובר", "נובמבר", "דצמבר"),
    "ja": ("1月", "2月", "3月", "4月", "5月", "6月", "7月", "8月", "9月", "10月", "11月", "12月"),
    "ko": ("1월", "2월", "3월", "4월", "5월", "6월", "7월", "8월", "9월", "10월", "11월", "12월"),
    "zh": ("一月", "二月", "三月", "四月", "五月", "六月", "七月", "八月", "九月", "十月", "十一月", "十二月"),
    "ar": ("يناير", "فبراير", "مارس", "أبريل", "مايو", "يونيو", "يوليو", "أغسطس", "سبتمبر", "أكتوبر", "نوفمبر", "ديسمبر"),
}
_CULTURE_MONTHS_ABBR = {
    "he": ("ינו׳", "פבר׳", "מרץ", "אפר׳", "מאי", "יוני", "יולי", "אוג׳", "ספט׳", "אוק׳", "נוב׳", "דצמ׳"),
}
_CULTURE_ERAS = {
    "en": "AD",
    "pt": "d.C.",
    "de": "n. Chr.",
    "fr": "ap. J.-C.",
    "es": "d. C.",
    "it": "d.C.",
    "ru": "н. э.",
    "nl": "n.Chr.",
    "sv": "e.Kr.",
    "pl": "n.e.",
    "tr": "MS",
    "ko": "AD",
    "zh-tw": "西元",
    "zh": "公元",
    "ja": "西暦",
    "he": "לספירה",
    "ar-sa": "بعد الهجرة",
    "fa": "ه‍.ش.",
    "th": "พ.ศ.",
    "hi": "ईस्वी",
    "cs": "n. l.",
    "da": "e.Kr.",
    "fi": "jKr.",
    "nb": "e.Kr.",
    "hu": "i. sz.",
    "el": "μ.Χ.",
    "uk": "н. е.",
    "ro": "d.Hr.",
    "sk": "po Kr.",
    "bg": "сл.Хр.",
    "hr": "po. Kr.",
    "ca": "dC",
}
_CULTURE_SHORT_PATTERNS = {
    "en-us": "M/d/yyyy",
    "en-gb": "dd/MM/yyyy",
    "pt": "dd/MM/yyyy",
    "it": "dd/MM/yyyy",
    "fr": "dd/MM/yyyy",
    "es": "d/M/yyyy",
    "de": "dd.MM.yyyy",
    "ru": "dd.MM.yyyy",
    "nl": "dd-MM-yyyy",
    "sv": "yyyy-MM-dd",
    "pl": "d.MM.yyyy",
    "tr": "d.MM.yyyy",
    "ko": "yyyy. M. d.",
    "zh": "yyyy/M/d",
    "ja": "yyyy/MM/dd",
    "he": "d.M.yyyy",
    "fa": "yyyy/M/d",
    "th": "d/M/yyyy",
    "ar": "d/M/yyyy",
    "hi": "d/M/yyyy",
    "cs": "dd.MM.yyyy",
    "da": "dd.MM.yyyy",
    "fi": "d.M.yyyy",
    "nb": "dd.MM.yyyy",
    "hu": "yyyy. MM. dd.",
    "el": "d/M/yyyy",
    "uk": "dd.MM.yyyy",
    "ro": "dd.MM.yyyy",
    "sk": "d. M. yyyy",
    "bg": "d.MM.yyyy",
    "hr": "dd. MM. yyyy.",
    "ca": "d/M/yyyy",
}
_CULTURE_LONG_PATTERNS = {
    "en-us": "dddd, MMMM d, yyyy",
    "en-gb": "dddd, d MMMM yyyy",
    "pt": "dddd, d 'de' MMMM 'de' yyyy",
    "it": "dddd d MMMM yyyy",
    "fr": "dddd d MMMM yyyy",
    "es": "dddd, d 'de' MMMM 'de' yyyy",
    "de": "dddd, d. MMMM yyyy",
    "ru": "dddd, d MMMM yyyy' г.'",
    "nl": "dddd d MMMM yyyy",
    "sv": "dddd d MMMM yyyy",
    "pl": "dddd, d MMMM yyyy",
    "tr": "d MMMM yyyy dddd",
    "ko": "yyyy'년' M'월' d'일' dddd",
    "zh": "yyyy'年'M'月'd'日' dddd",
    "ja": "yyyy'年'M'月'd'日'dddd",
    "he": "dddd, d 'ב'MMMM yyyy",
    "ar": "dddd، d MMMM yyyy",
    "ar-sa": "dddd، d MMMM yyyy 'بعد الهجرة'",
    "fa": "yyyy MMMM d, dddd",
    "th": "ddddที่ d MMMM 'พ.ศ.' yyyy",
    "hi": "dddd, d MMMM yyyy",
    "cs": "dddd d. MMMM yyyy",
    "da": "dddd 'den' d. MMMM yyyy",
    "fi": "dddd d. MMMM yyyy",
    "nb": "dddd d. MMMM yyyy",
    "hu": "yyyy. MMMM d., dddd",
    "el": "dddd d MMMM yyyy",
    "uk": "dddd, d MMMM yyyy' р.'",
    "ro": "dddd, d MMMM yyyy",
    "sk": "dddd d. MMMM yyyy",
    "bg": "dddd, d MMMM yyyy' г.'",
    "hr": "dddd, d. MMMM yyyy.",
    "ca": "dddd, d MMMM 'de' yyyy",
}
_CULTURE_WEEKDAYS = {
    "en": ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"),
    "pt": ("segunda-feira", "terça-feira", "quarta-feira", "quinta-feira", "sexta-feira", "sábado", "domingo"),
    "de": ("Montag", "Dienstag", "Mittwoch", "Donnerstag", "Freitag", "Samstag", "Sonntag"),
    "fr": ("lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"),
    "es": ("lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"),
    "it": ("lunedì", "martedì", "mercoledì", "giovedì", "venerdì", "sabato", "domenica"),
    "th": ("วันจันทร์", "วันอังคาร", "วันพุธ", "วันพฤหัสบดี", "วันศุกร์", "วันเสาร์", "วันอาทิตย์"),
    "ar": ("الاثنين", "الثلاثاء", "الأربعاء", "الخميس", "الجمعة", "السبت", "الأحد"),
    "fa": ("دوشنبه", "سه‌شنبه", "چهارشنبه", "پنجشنبه", "جمعه", "شنبه", "یکشنبه"),
    "ja": ("月曜日", "火曜日", "水曜日", "木曜日", "金曜日", "土曜日", "日曜日"),
}
_ISLAMIC_MONTHS = (
    "محرم", "صفر", "ربيع الأول", "ربيع الآخر", "جمادى الأولى", "جمادى الآخرة",
    "رجب", "شعبان", "رمضان", "شوال", "ذو القعدة", "ذو الحجة",
)
_PERSIAN_MONTHS = (
    "فروردین", "اردیبهشت", "خرداد", "تیر", "مرداد", "شهریور",
    "مهر", "آبان", "آذر", "دی", "بهمن", "اسفند",
)
_THAI_MONTHS = (
    "มกราคม", "กุมภาพันธ์", "มีนาคม", "เมษายน", "พฤษภาคม", "มิถุนายน",
    "กรกฎาคม", "สิงหาคม", "กันยายน", "ตุลาคม", "พฤศจิกายน", "ธันวาคม",
)


def _islamic_from_jd(jd: float) -> tuple[int, int, int]:
    jd = math.floor(jd) + 0.5
    year = int(math.floor((30 * (jd - 1948439.5) + 10646) / 10631))
    month = min(
        12,
        int(math.ceil((jd - (29 + _islamic_to_jd(year, 1, 1))) / 29.5)) + 1,
    )
    day = int(jd - _islamic_to_jd(year, month, 1) + 1)
    return year, month, max(1, day)


def _islamic_to_jd(year: int, month: int, day: int) -> float:
    return (
        day
        + math.ceil(29.5 * (month - 1))
        + (year - 1) * 354
        + math.floor((3 + 11 * year) / 30)
        + 1948439.5
        - 1
    )


_HEBREW_WEEKDAYS = (
    "יום שני", "יום שלישי", "יום רביעי", "יום חמישי",
    "יום שישי", "שבת", "יום ראשון",
)


def _persian_from_gregorian(gy: int, gm: int, gd: int) -> tuple[int, int, int]:
    g_days = (0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334)
    gy2 = gy + 1 if gm > 2 else gy
    days = (
        355666
        + 365 * gy
        + (gy2 + 3) // 4
        - (gy2 + 99) // 100
        + (gy2 + 399) // 400
        + gd
        + g_days[gm - 1]
    )
    jy = -1595 + 33 * (days // 12053)
    days %= 12053
    jy += 4 * (days // 1461)
    days %= 1461
    if days > 365:
        jy += (days - 1) // 365
        days = (days - 1) % 365
    if days < 186:
        jm = 1 + days // 31
        jd = 1 + days % 31
    else:
        jm = 7 + (days - 186) // 30
        jd = 1 + (days - 186) % 30
    return jy, jm, jd


def _calendar_parts(moment: datetime, culture: object = None) -> tuple[int, int, int, str]:
    text = "" if culture is None else _text(culture).lower().replace("_", "-")
    if text.startswith("th"):
        return moment.year + 543, moment.month, moment.day, "th"
    if text.startswith("ar-sa"):
        year, month, day = _islamic_from_jd(moment.toordinal() + 1721424.5)
        return year, month, day, "ar"
    if text.startswith("fa"):
        year, month, day = _persian_from_gregorian(moment.year, moment.month, moment.day)
        return year, month, day, "fa"
    return moment.year, moment.month, moment.day, ""


def _calendar_month_name(month: int, calendar: str, abbreviated: bool = False) -> str:
    names = {
        "ar": _ISLAMIC_MONTHS,
        "fa": _PERSIAN_MONTHS,
        "th": _THAI_MONTHS,
    }.get(calendar)
    if names is None or not 1 <= month <= 12:
        return ""
    text = names[month - 1]
    return text if not abbreviated else text


def _culture_era(culture: object = None) -> str:
    text = "" if culture is None else _text(culture).lower().replace("_", "-")
    key = _culture_key(culture)
    return _CULTURE_ERAS.get(text, _CULTURE_ERAS.get(key, "AD"))


def _culture_key(culture: object = None) -> str:
    text = "" if culture is None else _text(culture).lower().replace("_", "-")
    return text.split("-", 1)[0] if text else "en"


def _localized_month(moment: datetime, culture: object = None, abbreviated: bool = False) -> str:
    key = _culture_key(culture)
    _, month, _, calendar = _calendar_parts(moment, culture)
    if calendar:
        return _calendar_month_name(month, calendar, abbreviated)
    if key in _CULTURE_MONTHS:
        if abbreviated and key in _CULTURE_MONTHS_ABBR:
            return _CULTURE_MONTHS_ABBR[key][month - 1]
        full = _CULTURE_MONTHS[key][month - 1]
        return full[:3] if abbreviated and key != "pt" else full
    return moment.strftime("%b" if abbreviated else "%B")


def _localized_weekday(moment: datetime, culture: object = None, abbreviated: bool = False) -> str:
    key = _culture_key(culture)
    if key == "he":
        return _HEBREW_WEEKDAYS[moment.weekday()]
    if key in _CULTURE_WEEKDAYS:
        full = _CULTURE_WEEKDAYS[key][moment.weekday()]
        return full[:3] if abbreviated else full
    return moment.strftime("%a" if abbreviated else "%A")


def _dotnet_date_mask(moment: datetime, token: str, culture: object = None) -> str:
    offset = moment.strftime("%z") or "+0000"
    year, month, day, _calendar = _calendar_parts(moment, culture)
    names = {
        "yyyy": f"{year:04d}",
        "yyy": f"{year % 1000:03d}",
        "yy": f"{year % 100:02d}",
        "y": str(year),
        "MMMM": _localized_month(moment, culture),
        "MMM": _localized_month(moment, culture, abbreviated=True),
        "MM": f"{month:02d}",
        "M": str(month),
        "dddd": _localized_weekday(moment, culture),
        "ddd": _localized_weekday(moment, culture, abbreviated=True),
        "dd": f"{day:02d}",
        "d": str(day),
        "HH": f"{moment.hour:02d}",
        "H": str(moment.hour),
        "hh": f"{moment.hour % 12 or 12:02d}",
        "h": str(moment.hour % 12 or 12),
        "mm": f"{moment.minute:02d}",
        "m": str(moment.minute),
        "ss": f"{moment.second:02d}",
        "s": str(moment.second),
        "fff": f"{moment.microsecond // 1000:03d}",
        "ff": f"{moment.microsecond // 10000:02d}",
        "f": f"{moment.microsecond // 100000:01d}",
        "tt": "AM" if moment.hour < 12 else "PM",
        "t": "A" if moment.hour < 12 else "P",
        "zzz": offset[:3] + ":" + offset[3:],
        "zz": offset[:3],
        "z": offset[:2],
        "K": offset if moment.tzinfo is not None else "",
        "gg": _culture_era(culture),
        "GG": _culture_era(culture),
        "GGG": _culture_era(culture),
        "g": _culture_era(culture)[:1],
    }
    return names.get(token, token)


def _dotnet_date_format(moment: datetime, mask: str, culture: object = None) -> str:
    tokens = (
        "yyyy",
        "yyy",
        "yy",
        "y",
        "MMMM",
        "MMM",
        "MM",
        "M",
        "dddd",
        "ddd",
        "dd",
        "d",
        "HH",
        "H",
        "hh",
        "h",
        "mm",
        "m",
        "ss",
        "s",
        "fff",
        "ff",
        "f",
        "tt",
        "t",
        "zzz",
        "zz",
        "z",
        "K",
        "gg",
        "GGG",
        "GG",
        "g",
    )
    output: list[str] = []
    index = 0
    while index < len(mask):
        if mask[index] in {"'", '"'}:
            end = mask.find(mask[index], index + 1)
            if end < 0:
                output.append(mask[index + 1 :])
                break
            output.append(mask[index + 1 : end])
            index = end + 1
            continue
        matched = False
        for token in tokens:
            if mask.startswith(token, index):
                output.append(_dotnet_date_mask(moment, token, culture))
                index += len(token)
                matched = True
                break
        if not matched:
            output.append(mask[index])
            index += 1
    return "".join(output)


def _format_number_pattern(number: float, mask: str) -> str:
    decimal_index = mask.find(".")
    integer_mask = mask[:decimal_index] if decimal_index >= 0 else mask
    fractional_mask = mask[decimal_index + 1 :] if decimal_index >= 0 else ""
    precision = sum(1 for char in fractional_mask if char in {"0", "#"})
    minimum_fraction = sum(1 for char in fractional_mask if char == "0")
    use_group = "," in integer_mask
    formatted = f"{abs(number):,.{precision}f}" if use_group else f"{abs(number):.{precision}f}"
    integer, _, fraction = formatted.partition(".")
    integer_places = sum(1 for char in integer_mask if char in {"0", "#"})
    zeros = sum(1 for char in integer_mask if char == "0")
    integer = integer.rjust(integer_places, " ") if integer_places > len(integer) else integer
    integer = integer.replace(" ", "0") if zeros else integer
    if precision:
        while len(fraction) > minimum_fraction and fraction.endswith("0"):
            fraction = fraction[:-1]
        formatted = f"{integer}.{fraction}" if fraction else integer
    else:
        formatted = integer
    return ("-" if number < 0 else "") + formatted


def _culture_separators(culture: object = None) -> tuple[str, str]:
    text = "" if culture is None else _text(culture).lower().replace("_", "-")
    if not text:
        return ",", "."
    if text.startswith(("de-ch", "it-ch")):
        return "'", "."
    if text.startswith("fr-ch"):
        return "\u202f", "."
    if text.startswith(("de", "es", "it", "pt", "nl", "tr", "ro", "el", "hu")):
        return ".", ","
    if text.startswith(
        (
            "fr",
            "sv",
            "fi",
            "nb",
            "nn",
            "da",
            "ru",
            "pl",
            "cs",
            "sk",
            "uk",
            "bg",
            "hr",
            "sl",
            "et",
            "lv",
            "lt",
        )
    ):
        return "\u202f", ","
    return ",", "."


def _apply_number_separators(value: str, group: str, decimal: str) -> str:
    marker = "\x00"
    return value.replace(",", marker).replace(".", decimal).replace(marker, group)


def _dotnet_standard_date(moment: datetime, mask: str, culture: object = None) -> str:
    key = _culture_key(culture)
    full = "" if culture is None else _text(culture).lower().replace("_", "-")
    year, month, day, _calendar = _calendar_parts(moment, culture)
    if mask == "d":
        if full.startswith("ar-sa"):
            return f"{day}\u200f\u200f/{month}\u200f\u200f/{year} بعد الهجرة"
        pattern = _CULTURE_SHORT_PATTERNS.get(full, _CULTURE_SHORT_PATTERNS.get(key))
        if pattern is not None:
            return _dotnet_date_format(moment, pattern, culture)
        return f"{month}/{day}/{year}"
    if mask == "D":
        pattern = _CULTURE_LONG_PATTERNS.get(full, _CULTURE_LONG_PATTERNS.get(key))
        if pattern is not None:
            return _dotnet_date_format(moment, pattern, culture)
        weekday = _localized_weekday(moment, culture)
        month_name = _localized_month(moment, culture)
        return f"{weekday}, {month_name} {day}, {year}"
    if mask == "t":
        return moment.strftime("%H:%M")
    if mask == "T":
        return moment.strftime("%H:%M:%S")
    if mask == "s":
        return moment.strftime("%Y-%m-%dT%H:%M:%S")
    if mask == "u":
        return moment.strftime("%Y-%m-%d %H:%M:%SZ")
    if mask == "o":
        return moment.strftime("%Y-%m-%dT%H:%M:%S.0000000")
    if mask == "R":
        return moment.strftime("%a, %d %b %Y %H:%M:%S GMT")
    if mask in {"f", "F"}:
        date = _dotnet_standard_date(moment, "D", culture)
        time_text = moment.strftime("%H:%M:%S")
        return f"{date} {time_text}"
    if mask in {"g", "G"}:
        date = _dotnet_standard_date(moment, "d", culture)
        time_text = moment.strftime("%H:%M")
        return f"{date} {time_text}"
    return _dotnet_date_format(moment, mask, culture)


def _sqlserver_format(values: tuple[object, ...]) -> str | None:
    if len(values) < 2 or values[0] is None or values[1] is None:
        return None
    value = values[0]
    mask = _text(values[1])
    culture = values[2] if len(values) > 2 else None
    standard_date = mask in {"d", "D", "t", "T", "f", "F", "g", "G", "s", "u", "o", "R"}
    if isinstance(value, (datetime, date, time)):
        moment = _as_datetime(value)
        if moment is None:
            return _text(value)
        return (
            _dotnet_standard_date(moment, mask, culture)
            if standard_date
            else _dotnet_date_format(moment, mask, culture)
        )
    if isinstance(value, str) and (standard_date or any(char in mask for char in "yMdHhms")):
        moment = _as_datetime(value)
        if moment is not None:
            return (
                _dotnet_standard_date(moment, mask, culture)
                if standard_date
                else _dotnet_date_format(moment, mask, culture)
            )
    try:
        number = float(_number(value))
    except (TypeError, ValueError):
        return _text(value)
    standard = re.fullmatch(r"([NnFfCcPpDdXxEeGgRr])(\d*)", mask)
    if standard is not None:
        code = standard.group(1).upper()
        digits = int(standard.group(2)) if standard.group(2) else 2
        group, decimal = _culture_separators(values[2] if len(values) > 2 else None)
        if code == "N":
            return _apply_number_separators(f"{number:,.{digits}f}", group, decimal)
        if code == "F":
            return f"{number:.{digits}f}".replace(".", decimal)
        if code == "C":
            return "¤" + _apply_number_separators(f"{number:,.{digits}f}", group, decimal)
        if code == "P":
            return _apply_number_separators(
                f"{number * 100:,.{digits}f}", group, decimal
            ) + " %"
        if code == "D":
            return str(int(number)).zfill(digits)
        if code == "X":
            text = format(int(number), "X" if standard.group(1) == "X" else "x")
            return text.zfill(digits)
        if code == "E":
            return f"{number:.{digits}E}"
        return _text(value)
    if any(char in mask for char in "0#"):
        return _format_number_pattern(number, mask)
    return _text(value)


def _format_numeric(values: tuple[object, ...]) -> str | None:
    if _null_values(values, 2):
        return None
    decimals = max(0, int(_number(values[1])))
    group, decimal = _culture_separators(values[2] if len(values) > 2 else None)
    try:
        formatted = f"{float(_number(values[0])):,.{decimals}f}"
    except (TypeError, ValueError):
        return None
    return _apply_number_separators(formatted, group, decimal)


def _format_bytes(values: tuple[object, ...]) -> str | None:
    if _null_values(values, 1):
        return None
    try:
        size = float(_number(values[0]))
    except (TypeError, ValueError):
        return None
    if size < 0:
        return None
    if size < 1024:
        return f"{int(size)} bytes"
    units = ("KiB", "MiB", "GiB", "TiB", "PiB", "EiB")
    index = 0
    scaled = size / 1024
    while scaled >= 1024 and index < len(units) - 1:
        scaled /= 1024
        index += 1
    return f"{scaled:.2f} {units[index]}"


def _format_pico_time(values: tuple[object, ...]) -> str | None:
    if _null_values(values, 1):
        return None
    try:
        pico = float(_number(values[0]))
    except (TypeError, ValueError):
        return None
    if pico < 0:
        return None
    units = (("ps", 1000.0), ("ns", 1000.0), ("us", 1000.0), ("ms", 1000.0), ("s", 60.0), ("min", 60.0), ("h", 24.0), ("d", math.inf))
    scaled = pico
    unit = "ps"
    for candidate, factor in units:
        unit = candidate
        if scaled < factor or math.isinf(factor):
            break
        scaled /= factor
    return f"{scaled:.2f} {unit}"


def _printf(values: tuple[object, ...]) -> str | None:
    if not values or values[0] is None:
        return None
    pattern = _text(values[0])
    arguments = list(values[1:])
    output: list[str] = []
    index = 0
    argument_index = 0
    while index < len(pattern):
        char = pattern[index]
        if char != "%" or index + 1 >= len(pattern):
            output.append(char)
            index += 1
            continue
        spec = pattern[index + 1]
        index += 2
        if spec == "%":
            output.append("%")
            continue
        value = arguments[argument_index] if argument_index < len(arguments) else None
        argument_index += 1
        if spec == "s":
            output.append("" if value is None else _text(value))
        elif spec == "d":
            output.append("0" if value is None else str(int(_number(value))))
        elif spec in {"f", "F"}:
            output.append("0.000000" if value is None else f"{float(_number(value)):f}")
        elif spec == "I":
            output.append('"' + _text(value).replace('"', '""') + '"')
        elif spec == "L":
            output.append("'" + _text(value).replace("'", "''") + "'")
        else:
            output.append("%" + spec)
    return "".join(output)


def _json_load(value: object) -> object:
    if isinstance(value, (dict, list, int, float, bool)) or value is None:
        return value
    try:
        return json.loads(_text(value))
    except (TypeError, ValueError):
        return NOT_HANDLED


def _json_path_tokens(path: object) -> list[tuple[str, object]] | None:
    text = _text(path).strip()
    if text in {"", "$"}:
        return []
    if not text.startswith("$"):
        return None
    tokens: list[tuple[str, object]] = []
    index = 1
    while index < len(text):
        if text[index] == ".":
            end = index + 1
            while end < len(text) and (text[end].isalnum() or text[end] in {"_", "$"}):
                end += 1
            if end == index + 1:
                return None
            tokens.append(("key", text[index + 1 : end]))
            index = end
            continue
        if text[index] == "[":
            end = text.find("]", index + 1)
            if end < 0:
                return None
            raw = text[index + 1 : end].strip()
            if len(raw) >= 2 and raw[0] in {"'", '"'} and raw[-1] == raw[0]:
                tokens.append(("key", raw[1:-1]))
            else:
                try:
                    tokens.append(("index", int(raw)))
                except ValueError:
                    return None
            index = end + 1
            continue
        return None
    return tokens


def _json_path(document: object, path: object) -> object:
    tokens = _json_path_tokens(path)
    if tokens is None:
        return NOT_HANDLED
    current = document
    for kind, value in tokens:
        if kind == "key":
            if not isinstance(current, dict) or value not in current:
                return NOT_HANDLED
            current = current[value]
        else:
            if not isinstance(current, list) or int(value) >= len(current):
                return NOT_HANDLED
            current = current[int(value)]
    return current


def _json_set_path(value: object, tokens: list[tuple[str, object]], position: int, new_value: object) -> object:
    if position >= len(tokens):
        return new_value
    kind, key = tokens[position]
    if kind == "key":
        container = dict(value) if isinstance(value, dict) else {}
        container[str(key)] = _json_set_path(
            container.get(key), tokens, position + 1, new_value
        )
        return container
    container = list(value) if isinstance(value, list) else []
    index = int(key)
    while len(container) <= index:
        container.append(None)
    container[index] = _json_set_path(
        container[index], tokens, position + 1, new_value
    )
    return container


def _json_remove_path(value: object, tokens: list[tuple[str, object]], position: int) -> object:
    if position >= len(tokens):
        return value
    kind, key = tokens[position]
    if kind == "key":
        if not isinstance(value, dict) or key not in value:
            return value
        container = dict(value)
        if position == len(tokens) - 1:
            container.pop(key, None)
        else:
            container[key] = _json_remove_path(container[key], tokens, position + 1)
        return container
    if not isinstance(value, list):
        return value
    container = list(value)
    index = int(key)
    if position == len(tokens) - 1:
        if 0 <= index < len(container):
            container.pop(index)
    elif 0 <= index < len(container):
        container[index] = _json_remove_path(container[index], tokens, position + 1)
    return container


def _json_append_path(value: object, tokens: list[tuple[str, object]], new_value: object) -> object:
    if not tokens:
        if isinstance(value, list):
            return [*value, new_value]
        return [value, new_value]
    existing = value
    for kind, key in tokens:
        if kind == "key" and isinstance(existing, dict) and key in existing:
            existing = existing[key]
        elif kind == "index" and isinstance(existing, list) and int(key) < len(existing):
            existing = existing[int(key)]
        else:
            return NOT_HANDLED
    appended = [*existing, new_value] if isinstance(existing, list) else [existing, new_value]
    return _json_set_path(value, tokens, 0, appended)


def _json_array_insert_path(value: object, tokens: list[tuple[str, object]], new_value: object) -> object:
    if not tokens:
        return NOT_HANDLED
    kind, key = tokens[-1]
    if kind == "index":
        if len(tokens) == 1:
            if not isinstance(value, list):
                return NOT_HANDLED
            index = max(0, min(int(key), len(value)))
            return [*value[:index], new_value, *value[index:]]
        parent = _json_path(value, "$" + _json_tokens_text(tokens[:-1]))
        if not isinstance(parent, list):
            return NOT_HANDLED
        index = max(0, min(int(key), len(parent)))
        updated = [*parent[:index], new_value, *parent[index:]]
        return _json_set_path(value, tokens[:-1], 0, updated)
    target = _json_path(value, "$" + _json_tokens_text(tokens))
    if not isinstance(target, list):
        return NOT_HANDLED
    return _json_set_path(value, tokens, 0, [*target, new_value])


def _json_tokens_text(tokens: list[tuple[str, object]]) -> str:
    builder: list[str] = []
    for kind, key in tokens:
        if kind == "key":
            builder.append(f".{key}")
        else:
            builder.append(f"[{int(key)}]")
    return "".join(builder)


def _json_merge_preserve(left: object, right: object) -> object:
    if isinstance(left, dict) and isinstance(right, dict):
        merged = dict(left)
        for key, value in right.items():
            merged[key] = (
                _json_merge_preserve(merged[key], value)
                if key in merged
                else value
            )
        return merged
    if isinstance(left, list) and isinstance(right, list):
        return [*left, *right]
    if isinstance(left, list):
        return [*left, right]
    if isinstance(right, list):
        return [left, *right]
    return [left, right]


def _json_merge_patch(left: object, right: object) -> object:
    if not isinstance(right, dict):
        return right
    merged = dict(left) if isinstance(left, dict) else {}
    for key, value in right.items():
        if value is None:
            merged.pop(key, None)
        else:
            merged[key] = _json_merge_patch(merged.get(key), value)
    return merged


def _json_depth(value: object) -> int:
    if isinstance(value, dict):
        return 1 + max((_json_depth(item) for item in value.values()), default=0)
    if isinstance(value, list):
        return 1 + max((_json_depth(item) for item in value), default=0)
    return 1


def _json_overlaps(left: object, right: object) -> bool:
    if isinstance(left, list):
        return any(_json_overlaps(item, right) for item in left)
    if isinstance(right, list):
        return any(_json_overlaps(left, item) for item in right)
    if isinstance(left, dict) and isinstance(right, dict):
        return any(
            key in right and _json_overlaps(value, right[key])
            for key, value in left.items()
        )
    if isinstance(left, dict) or isinstance(right, dict):
        return False
    return _json_equal(left, right)


def _json_equal(left: object, right: object) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left == right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return left == right
    return type(left) is type(right) and left == right


def _json_contains_value(target: object, candidate: object) -> bool:
    if isinstance(candidate, dict):
        if not isinstance(target, dict):
            return False
        for key, value in candidate.items():
            if key not in target or not _json_contains_value(target[key], value):
                return False
        return True
    if isinstance(candidate, list):
        if not isinstance(target, list):
            return False
        return all(
            any(_json_contains_value(item, expected) for item in target)
            for expected in candidate
        )
    return _json_equal(target, candidate)


def _dotnet_json_escape(text: str) -> str:
    builder = ['"']
    for char in text:
        code = ord(char)
        if char == "\\":
            builder.append("\\\\")
        elif char == "\b":
            builder.append("\\b")
        elif char == "\f":
            builder.append("\\f")
        elif char == "\n":
            builder.append("\\n")
        elif char == "\r":
            builder.append("\\r")
        elif char == "\t":
            builder.append("\\t")
        elif code < 0x20 or code > 0x7E or char in '<>&"\'':
            if code <= 0xFFFF:
                builder.append(f"\\u{code:04X}")
            else:
                code -= 0x10000
                builder.append(
                    f"\\u{0xD800 + (code >> 10):04X}"
                    f"\\u{0xDC00 + (code & 0x3FF):04X}"
                )
        else:
            builder.append(char)
    builder.append('"')
    return "".join(builder)


def _json_search_matches(value: object, path: str, term: str, results: list[str]) -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            _json_search_matches(child, f"{path}.{key}", term, results)
        return
    if isinstance(value, list):
        for index, child in enumerate(value):
            _json_search_matches(child, f"{path}[{index}]", term, results)
        return
    if value is None:
        text = "null"
    elif isinstance(value, bool):
        text = "true" if value else "false"
    elif isinstance(value, str):
        text = value
    else:
        text = str(value)
    if term.casefold() in text.casefold():
        results.append(path)


def _json_default(value: object) -> object:
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, (date, time)):
        return value.isoformat()
    return str(value)


def _json_compact(value: object) -> str:
    return json.dumps(
        value, ensure_ascii=False, separators=(",", ":"), default=_json_default
    )


def _json_function(name: str, values: tuple[object, ...]) -> object:
    if name == "ISJSON":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        return 0 if document is NOT_HANDLED else 1
    if name == "JSON_PRETTY":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        return None if document is NOT_HANDLED else json.dumps(document, indent=2, ensure_ascii=False)
    if name == "JSON_DATAGUIDE":
        return None if _null_values(values, 1) else "{}"
    if name == "JSON_TRANSFORM":
        return None if _null_values(values, 1) else _text(values[0])
    if name == "JSONB_EXTRACT":
        if _null_values(values, 2):
            return None
        document = _json_load(values[0])
        value = _json_path(document, values[1])
        return None if value is NOT_HANDLED else json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if name == "JSON_QUOTE":
        return None if _null_values(values, 1) else _dotnet_json_escape(_text(values[0]))
    if name == "JSON_UNQUOTE":
        if _null_values(values, 1):
            return None
        text = _text(values[0])
        try:
            parsed = json.loads(text)
            return parsed if isinstance(parsed, str) else text
        except (TypeError, ValueError):
            return text
    if name == "JSON_KEYS":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        if len(values) > 1 and values[1] is not None:
            document = _json_path(document, values[1])
        if not isinstance(document, dict):
            return None
        keys = list(document.keys())
        return json.dumps(keys, ensure_ascii=False, separators=(",", ":"))
    if name == "JSON_SET":
        if len(values) < 3 or len(values) % 2 == 0:
            raise errors.ProgrammingError(
                "JSON_SET requires a document followed by path/value pairs"
            )
        if values[0] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        for index in range(1, len(values), 2):
            tokens = _json_path_tokens(values[index])
            if tokens is None:
                return None
            document = _json_set_path(document, tokens, 0, values[index + 1])
        return _json_compact(document)
    if name in {"JSON_INSERT", "JSON_REPLACE"}:
        if len(values) < 3 or len(values) % 2 == 0:
            raise errors.ProgrammingError(
                f"{name} requires a document followed by path/value pairs"
            )
        if values[0] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        insert_only = name == "JSON_INSERT"
        for index in range(1, len(values), 2):
            tokens = _json_path_tokens(values[index])
            if tokens is None:
                return None
            exists = _json_path(document, "$" + _json_tokens_text(tokens)) is not NOT_HANDLED
            if insert_only == exists:
                continue
            document = _json_set_path(document, tokens, 0, values[index + 1])
        return _json_compact(document)
    if name in {"JSON_APPEND", "JSON_ARRAY_APPEND"}:
        if len(values) < 3 or len(values) % 2 == 0:
            raise errors.ProgrammingError(
                f"{name} requires a document followed by path/value pairs"
            )
        if values[0] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        for index in range(1, len(values), 2):
            tokens = _json_path_tokens(values[index])
            if tokens is None:
                return None
            document = _json_append_path(document, tokens, values[index + 1])
            if document is NOT_HANDLED:
                return None
        return _json_compact(document)
    if name == "JSON_ARRAY_INSERT":
        if len(values) < 3 or len(values) % 2 == 0:
            raise errors.ProgrammingError(
                "JSON_ARRAY_INSERT requires a document followed by path/value pairs"
            )
        if values[0] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        for index in range(1, len(values), 2):
            tokens = _json_path_tokens(values[index])
            if tokens is None:
                return None
            document = _json_array_insert_path(document, tokens, values[index + 1])
            if document is NOT_HANDLED:
                return None
        return _json_compact(document)
    if name in {"JSON_MERGE", "JSON_MERGE_PRESERVE", "JSON_MERGE_PATCH"}:
        if len(values) < 2:
            raise errors.ProgrammingError(f"{name} requires at least two documents")
        merged: object = _json_load(values[0])
        if merged is NOT_HANDLED:
            return None
        for value in values[1:]:
            next_value = _json_load(value)
            if next_value is NOT_HANDLED:
                return None
            merged = (
                _json_merge_patch(merged, next_value)
                if name == "JSON_MERGE_PATCH"
                else _json_merge_preserve(merged, next_value)
            )
        return _json_compact(merged)
    if name == "JSON_DEPTH":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        return None if document is NOT_HANDLED else _json_depth(document)
    if name == "JSON_STORAGE_SIZE":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        return len(_json_compact(document).encode("utf-8"))
    if name == "JSON_OVERLAPS":
        if _null_values(values, 2):
            return None
        left = _json_load(values[0])
        right = _json_load(values[1])
        if left is NOT_HANDLED or right is NOT_HANDLED:
            return None
        return 1 if _json_overlaps(left, right) else 0
    if name == "JSON_REMOVE":
        if len(values) < 2:
            raise errors.ProgrammingError("JSON_REMOVE requires paths")
        if values[0] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        for path in values[1:]:
            tokens = _json_path_tokens(path)
            if tokens is None:
                return None
            document = _json_remove_path(document, tokens, 0)
        return _json_compact(document)
    if name == "JSON_SEARCH":
        if len(values) < 3:
            raise errors.ProgrammingError(
                "JSON_SEARCH requires document, mode and search term"
            )
        if values[0] is None or values[2] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        mode = _text(values[1]).casefold()
        if mode not in {"one", "all"}:
            return None
        term = _text(values[2])
        path_start = 3
        if len(values) > 4 and values[3] is not None and len(_text(values[3])) == 1:
            path_start = 4
        results: list[str] = []
        if len(values) > path_start:
            for path in values[path_start:]:
                tokens = _json_path_tokens(path)
                if tokens is None:
                    continue
                scoped = document
                for kind, key in tokens:
                    if kind == "key" and isinstance(scoped, dict):
                        scoped = scoped.get(key, NOT_HANDLED)
                    elif kind == "index" and isinstance(scoped, list) and int(key) < len(scoped):
                        scoped = scoped[int(key)]
                    else:
                        scoped = NOT_HANDLED
                    if scoped is NOT_HANDLED:
                        break
                if scoped is not NOT_HANDLED:
                    _json_search_matches(scoped, _text(path), term, results)
        else:
            _json_search_matches(document, "$", term, results)
        if not results:
            return None
        return results[0] if mode == "one" else _json_compact(results)
    if name == "JSON_CONTAINS":
        if _null_values(values, 2):
            return None
        document = _json_load(values[0])
        candidate = _json_load(values[1])
        if document is NOT_HANDLED or candidate is NOT_HANDLED:
            return None
        if len(values) > 2:
            document = _json_path(document, values[2])
            if document is NOT_HANDLED:
                return 0
        return 1 if _json_contains_value(document, candidate) else 0
    if name == "JSON_CONTAINS_PATH":
        if len(values) < 3 or values[1] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        mode = _text(values[1]).upper()
        if mode not in {"ALL", "ONE"}:
            return None
        results = [_json_path(document, path) is not NOT_HANDLED for path in values[2:]]
        return 1 if (all(results) if mode == "ALL" else any(results)) else 0
    return NOT_HANDLED


def _pg_path_segments(value: object) -> list[str]:
    if isinstance(value, (list, tuple)):
        return [_text(item) for item in value]
    text = _text(value).strip()
    if text.startswith("{") and text.endswith("}"):
        inner = text[1:-1]
        if not inner:
            return []
        return [part.strip().strip('"') for part in inner.split(",")]
    return [text] if text else []


def _json_read_segments(document: object, segments: list[str]) -> object:
    current = document
    for segment in segments:
        if isinstance(current, dict):
            if segment not in current:
                return NOT_HANDLED
            current = current[segment]
        elif isinstance(current, list):
            try:
                index = int(segment)
            except ValueError:
                return NOT_HANDLED
            if index < 0 or index >= len(current):
                return NOT_HANDLED
            current = current[index]
        else:
            return NOT_HANDLED
    return current


def _json_delete_segments(document: object, segments: list[str]) -> object:
    if not segments:
        return NOT_HANDLED
    segment, rest = segments[0], segments[1:]
    if isinstance(document, dict):
        if segment not in document:
            return NOT_HANDLED
        container = dict(document)
        if not rest:
            container.pop(segment, None)
            return container
        child = _json_delete_segments(container[segment], rest)
        if child is NOT_HANDLED:
            return NOT_HANDLED
        container[segment] = child
        return container
    if isinstance(document, list):
        try:
            index = int(segment)
        except ValueError:
            return NOT_HANDLED
        if not 0 <= index < len(document):
            return NOT_HANDLED
        container = list(document)
        if not rest:
            container.pop(index)
            return container
        child = _json_delete_segments(container[index], rest)
        if child is NOT_HANDLED:
            return NOT_HANDLED
        container[index] = child
        return container
    return NOT_HANDLED


def _json_write_segments(
    document: object, segments: list[str], position: int, new_value: object
) -> object:
    if position >= len(segments):
        return new_value
    segment = segments[position]
    if isinstance(document, list):
        try:
            index = int(segment)
        except ValueError:
            return NOT_HANDLED
        container = list(document)
        while len(container) <= index:
            container.append(None)
        container[index] = _json_write_segments(
            container[index], segments, position + 1, new_value
        )
        return container
    container = dict(document) if isinstance(document, dict) else {}
    container[segment] = _json_write_segments(
        container.get(segment), segments, position + 1, new_value
    )
    return container


def _json_strip_nulls(value: object) -> object:
    if isinstance(value, dict):
        return {
            key: _json_strip_nulls(child)
            for key, child in value.items()
            if child is not None
        }
    if isinstance(value, list):
        return [_json_strip_nulls(child) for child in value]
    return value


def _postgres_json_function(name: str, values: tuple[object, ...]) -> object:
    if name in {"TO_JSON", "TO_JSONB", "ROW_TO_JSON"}:
        if _null_values(values, 1):
            return None
        return json.dumps(values[0], ensure_ascii=False, default=_json_default)
    if name in {"JSON_SCALAR", "JSON_SERIALIZE"}:
        if not values or values[0] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return json.dumps(_text(values[0]), ensure_ascii=False)
        return _json_compact(document)
    if name in {"JSON_TYPEOF", "JSONB_TYPEOF"}:
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        if document is None:
            return "null"
        if isinstance(document, bool):
            return "boolean"
        if isinstance(document, dict):
            return "object"
        if isinstance(document, list):
            return "array"
        if isinstance(document, str):
            return "string"
        if isinstance(document, (int, float, Decimal)):
            return "number"
        return None
    if name in {"JSON_ARRAY_LENGTH", "JSONB_ARRAY_LENGTH"}:
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        return len(document) if isinstance(document, list) else None
    if name in {"JSON_BUILD_ARRAY", "JSONB_BUILD_ARRAY"}:
        return "[" + ",".join(
            "null" if value is None else json.dumps(value, ensure_ascii=False, default=_json_default)
            for value in values
        ) + "]"
    if name in {"JSON_BUILD_OBJECT", "JSONB_BUILD_OBJECT"}:
        if len(values) % 2 != 0:
            raise errors.ProgrammingError(f"{name}() espera um numero par de argumentos.")
        pairs = []
        for index in range(0, len(values), 2):
            key = "" if values[index] is None else _text(values[index])
            value = values[index + 1]
            pairs.append(
                json.dumps(key, ensure_ascii=False)
                + ":"
                + ("null" if value is None else json.dumps(value, ensure_ascii=False, default=_json_default))
            )
        return "{" + ",".join(pairs) + "}"
    if name in {
        "JSON_EXTRACT_PATH",
        "JSONB_EXTRACT_PATH",
        "JSON_EXTRACT_PATH_TEXT",
        "JSONB_EXTRACT_PATH_TEXT",
    }:
        if not values or values[0] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        target = _json_read_segments(document, [_text(item) for item in values[1:]])
        if target is NOT_HANDLED:
            return None
        if name.endswith("_TEXT"):
            if isinstance(target, str):
                return target
            if target is None:
                return None
            return _json_compact(target)
        return _json_compact(target)
    if name in {"JSON_STRIP_NULLS", "JSONB_STRIP_NULLS"}:
        if not values or values[0] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        return _json_compact(_json_strip_nulls(document))
    if name == "JSONB_OBJECT":
        if len(values) == 1:
            items = _pg_path_segments(values[0])
            if len(items) % 2 != 0:
                return None
            pairs = [(items[index], items[index + 1]) for index in range(0, len(items), 2)]
        elif len(values) == 2:
            keys = _pg_path_segments(values[0])
            items = _pg_path_segments(values[1])
            if len(keys) != len(items):
                return None
            pairs = list(zip(keys, items))
        else:
            return None
        return "{" + ",".join(
            json.dumps(key, ensure_ascii=False)
            + ":"
            + json.dumps(value, ensure_ascii=False, default=_json_default)
            for key, value in pairs
        ) + "}"
    if name in {"JSONB_SET", "JSONB_SET_LAX"}:
        if len(values) < 3:
            raise errors.ProgrammingError(f"{name}() espera JSON, caminho e novo valor.")
        if values[0] is None or values[1] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        segments = _pg_path_segments(values[1])
        if not segments:
            return None
        create_if_missing = len(values) < 4 or bool(values[3])
        if not create_if_missing and _json_read_segments(document, segments) is NOT_HANDLED:
            return _json_compact(document)
        delete_key = (
            len(values) >= 5
            and values[4] is not None
            and _text(values[4]).casefold() == "delete_key"
        )
        if name == "JSONB_SET_LAX" and delete_key and values[2] is None:
            removed = _json_delete_segments(document, segments)
            return _json_compact(document if removed is NOT_HANDLED else removed)
        updated = _json_write_segments(document, segments, 0, values[2])
        return None if updated is NOT_HANDLED else _json_compact(updated)
    if name == "JSONB_INSERT":
        if len(values) < 3:
            raise errors.ProgrammingError("JSONB_INSERT() espera JSON, caminho e novo valor.")
        if values[0] is None or values[1] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        segments = _pg_path_segments(values[1])
        if not segments:
            return None
        insert_after = len(values) > 3 and bool(values[3])
        parent = _json_read_segments(document, segments[:-1])
        last = segments[-1]
        if isinstance(parent, list):
            try:
                index = int(last)
            except ValueError:
                return None
            index = index + (1 if insert_after else 0)
            index = max(0, min(index, len(parent)))
            updated = list(parent)
            updated.insert(index, values[2])
            return _json_compact(_json_write_segments(document, segments[:-1], 0, updated))
        if isinstance(parent, dict):
            container = dict(parent)
            container[last] = values[2]
            return _json_compact(_json_write_segments(document, segments[:-1], 0, container))
        return None
    if name == "JSONB_PRETTY":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        return None if document is NOT_HANDLED else json.dumps(document, indent=2, ensure_ascii=False)
    if name in {"JSONB_PATH_EXISTS", "JSONB_PATH_QUERY_ARRAY"}:
        if len(values) < 2:
            raise errors.ProgrammingError(f"{name}() espera JSONB e jsonpath.")
        if values[0] is None or values[1] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        target = _json_path(document, values[1])
        if name == "JSONB_PATH_EXISTS":
            return target is not NOT_HANDLED
        return "[]" if target is NOT_HANDLED else _json_compact([target])
    if name == "JSON_MODIFY":
        if len(values) < 3:
            raise errors.ProgrammingError("JSON_MODIFY() espera JSON, caminho e valor.")
        if values[0] is None or values[1] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return None
        path = _text(values[1]).strip()
        append = False
        strict = False
        if path.casefold().startswith("append "):
            append = True
            path = path[7:].lstrip()
        if path.casefold().startswith("strict "):
            strict = True
            path = path[7:].lstrip()
        tokens = _json_path_tokens(path)
        if tokens is None:
            return None
        exists = True
        existing: object = document
        for kind, key in tokens:
            if kind == "key":
                if not isinstance(existing, dict) or key not in existing:
                    exists = False
                    break
                existing = existing[key]
            else:
                if not isinstance(existing, list) or int(key) >= len(existing):
                    exists = False
                    break
                existing = existing[int(key)]
        if append:
            if not exists or not isinstance(existing, list):
                if strict:
                    raise errors.ProgrammingError(
                        f"JSON_MODIFY strict path '{_text(values[1])}' "
                        "was not found in the JSON payload."
                    )
                return _json_compact(document)
            return _json_compact(
                _json_set_path(document, tokens, 0, [*existing, values[2]])
            )
        if values[2] is None:
            if strict:
                if not exists:
                    raise errors.ProgrammingError(
                        f"JSON_MODIFY strict path '{_text(values[1])}' "
                        "was not found in the JSON payload."
                    )
                if not tokens:
                    return None
                return _json_compact(_json_set_path(document, tokens, 0, None))
            if exists and tokens:
                return _json_compact(_json_remove_path(document, tokens, 0))
            return _json_compact(document)
        if strict and not exists:
            raise errors.ProgrammingError(
                f"JSON_MODIFY strict path '{_text(values[1])}' "
                "was not found in the JSON payload."
            )
        if not tokens:
            if strict:
                raise errors.ProgrammingError(
                    f"JSON_MODIFY strict path '{_text(values[1])}' "
                    "was not found in the JSON payload."
                )
            return _json_compact(document)
        return _json_compact(_json_set_path(document, tokens, 0, values[2]))
    return NOT_HANDLED


def _crc32c(payload: bytes, seed: int = 0xFFFFFFFF) -> int:
    crc = seed
    for byte in payload:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ 0x82F63B78 if crc & 1 else crc >> 1
    return crc ^ 0xFFFFFFFF


def _hkdf_sha256(key: bytes, salt: bytes, info: bytes, length: int) -> bytes:
    prk = hmac.new(salt, key, hashlib.sha256).digest()
    output = bytearray()
    previous = b""
    counter = 1
    while len(output) < length:
        previous = hmac.new(
            prk, previous + info + bytes([counter]), hashlib.sha256
        ).digest()
        output.extend(previous)
        counter = (counter + 1) & 0xFF
    return bytes(output[:length])


def _mariadb_kdf(values: tuple[object, ...]) -> bytes | None:
    if len(values) < 2:
        raise errors.ProgrammingError("KDF() espera pelo menos key_str e salt.")
    key = _text(values[0]) if values[0] is not None else ""
    salt = _text(values[1]) if values[1] is not None else ""
    if not key.strip() or not salt.strip():
        return None
    algorithm = _text(values[3]) if len(values) > 3 and values[3] is not None else "pbkdf2_hmac"
    width = int(_number(values[4])) if len(values) > 4 and values[4] is not None else 128
    if width <= 0 or width % 8 != 0:
        raise errors.ProgrammingError("KDF() espera largura em bits divisivel por 8.")
    length = width // 8
    if algorithm.casefold() == "hkdf":
        info = _text(values[2]) if len(values) > 2 and values[2] is not None else ""
        return _hkdf_sha256(key.encode(), salt.encode(), info.encode(), length)
    if algorithm.casefold() != "pbkdf2_hmac":
        raise errors.ProgrammingError("Funcao nao suportada pelo motor nativo: KDF")
    iterations = int(_number(values[2])) if len(values) > 2 and values[2] is not None else 1000
    if iterations <= 0:
        raise errors.ProgrammingError("KDF() espera iterations positivas.")
    return hashlib.pbkdf2_hmac("sha256", key.encode(), salt.encode(), iterations, length)


def _mariadb_natural_sort_key(text: str) -> str:
    builder: list[str] = []
    index = 0
    while index < len(text):
        if text[index].isdigit():
            start = index
            while index < len(text) and text[index].isdigit():
                index += 1
            digits = text[start:index].lstrip("0") or "0"
            builder.append(f"#{len(digits):05d}:{digits}")
            continue
        start = index
        while index < len(text) and not text[index].isdigit():
            index += 1
        builder.append(text[start:index].upper())
        builder.append("|")
    return "".join(builder)


def _mariadb_sformat(values: tuple[object, ...]) -> str:
    if not values:
        return ""
    fmt = _text(values[0])
    args = values[1:]
    def replace(match: re.Match[str]) -> str:
        index = int(match.group(1))
        return _text(args[index]) if index < len(args) else match.group(0)
    return re.sub(r"\{(\d+)\}", replace, fmt)


def _mariadb_json_function(name: str, values: tuple[object, ...]) -> object:
    if name == "JSON_COMPACT":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        return None if document is NOT_HANDLED else _json_compact(document)
    if name in {"JSON_PRETTY", "JSON_DETAILED", "JSON_LOOSE"}:
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        return None if document is NOT_HANDLED else json.dumps(document, indent=2, ensure_ascii=False)
    if name == "JSON_NORMALIZE":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        return None if document is NOT_HANDLED else _json_compact(_json_sort_keys(document))
    if name == "JSON_EQUALS":
        if _null_values(values, 2):
            return None
        left = _json_load(values[0])
        right = _json_load(values[1])
        if left is NOT_HANDLED or right is NOT_HANDLED:
            return None
        return 1 if _json_equal(left, right) else 0
    if name == "JSON_EXISTS":
        if len(values) < 2:
            raise errors.ProgrammingError("JSON_EXISTS() espera um JSON e um path.")
        if values[0] is None or values[1] is None:
            return None
        document = _json_load(values[0])
        if document is NOT_HANDLED:
            return 0
        tokens = _json_path_tokens(values[1])
        if tokens is None:
            return 0
        return 1 if _json_path(document, values[1]) is not NOT_HANDLED else 0
    if name == "JSON_SCHEMA_VALID":
        if len(values) < 2:
            raise errors.ProgrammingError("JSON_SCHEMA_VALID() espera documento e schema.")
        if values[0] is None or values[1] is None:
            return None
        return 1 if _json_load(values[0]) is not NOT_HANDLED and _json_load(values[1]) is not NOT_HANDLED else 0
    if name == "JSON_ARRAY_INTERSECT":
        if _null_values(values, 2):
            return None
        left = _json_load(values[0])
        right = _json_load(values[1])
        if not isinstance(left, list) or not isinstance(right, list):
            return None
        result = []
        seen = set()
        for item in left:
            key = _json_compact(item)
            if key in seen:
                continue
            if any(_json_equal(item, candidate) for candidate in right):
                result.append(item)
                seen.add(key)
        return _json_compact(result)
    if name == "JSON_OBJECT_FILTER_KEYS":
        if _null_values(values, 2):
            return None
        document = _json_load(values[0])
        if not isinstance(document, dict):
            return None
        keys = _pg_path_segments(values[1])
        return _json_compact({key: value for key, value in document.items() if key in keys})
    if name == "JSON_OBJECT_TO_ARRAY":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        if not isinstance(document, dict):
            return None
        return _json_compact([[key, value] for key, value in document.items()])
    if name == "JSON_KEY_VALUE":
        if _null_values(values, 1):
            return None
        document = _json_load(values[0])
        if len(values) > 1 and values[1] is not None:
            document = _json_path(document, values[1])
        if not isinstance(document, dict):
            return None
        return _json_compact([{"key": key, "value": value} for key, value in document.items()])
    return NOT_HANDLED


def _json_sort_keys(value: object) -> object:
    if isinstance(value, dict):
        return {key: _json_sort_keys(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [_json_sort_keys(item) for item in value]
    return value


def _mariadb_column_document(value: object) -> dict[str, object] | None:
    if value is None:
        return None
    document = _json_load(value)
    return document if isinstance(document, dict) else None


def _mariadb_column_function(name: str, values: tuple[object, ...]) -> object:
    if name == "COLUMN_CREATE":
        if not values or len(values) % 2 != 0:
            raise errors.ProgrammingError("COLUMN_CREATE() espera pares nome/valor.")
        document: dict[str, object] = {}
        for index in range(0, len(values), 2):
            document[_text(values[index])] = values[index + 1]
        return _json_compact(document).encode("utf-8")
    if name == "COLUMN_ADD":
        if len(values) < 3 or len(values) % 2 == 0:
            raise errors.ProgrammingError("COLUMN_ADD() espera blob seguido de pares nome/valor.")
        document = _mariadb_column_document(values[0]) or {}
        for index in range(1, len(values), 2):
            document[_text(values[index])] = values[index + 1]
        return _json_compact(document).encode("utf-8")
    if name == "COLUMN_DELETE":
        if len(values) < 2:
            raise errors.ProgrammingError("COLUMN_DELETE() espera blob e ao menos um nome.")
        document = _mariadb_column_document(values[0])
        if document is None:
            return None
        for index in range(1, len(values)):
            document.pop(_text(values[index]), None)
        return _json_compact(document).encode("utf-8")
    if name == "COLUMN_EXISTS":
        if len(values) < 2:
            raise errors.ProgrammingError("COLUMN_EXISTS() espera blob e nome de coluna.")
        document = _mariadb_column_document(values[0])
        return 1 if document is not None and _text(values[1]) in document else 0
    if name == "COLUMN_CHECK":
        return 1 if _mariadb_column_document(values[0]) is not None else 0
    document = _mariadb_column_document(values[0])
    if document is None:
        return None
    if name == "COLUMN_JSON":
        return _json_compact(document)
    if name == "COLUMN_LIST":
        return ",".join(document.keys())
    if name == "COLUMN_GET":
        if len(values) < 2:
            raise errors.ProgrammingError("COLUMN_GET() espera blob e nome.")
        key = _text(values[1])
        if key not in document:
            return None
        value = document[key]
        return _json_compact(value) if isinstance(value, (dict, list)) else value
    return NOT_HANDLED


def _mariadb_vector(value: object) -> list[float] | None:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        if len(value) % 4 != 0:
            return None
        return list(struct.unpack(f"<{len(value) // 4}f", value))
    document = _json_load(value)
    if not isinstance(document, list):
        return None
    try:
        return [float(item) for item in document]
    except (TypeError, ValueError):
        return None


def _mariadb_vector_function(name: str, values: tuple[object, ...]) -> object:
    if not values:
        return None
    vector = _mariadb_vector(values[0])
    if name in {"VECTOR", "VEC_FROMTEXT"}:
        return None if vector is None else struct.pack(f"<{len(vector)}f", *vector)
    if name == "VEC_TOTEXT":
        return None if vector is None else "[" + ",".join(str(item) for item in vector) + "]"
    if len(values) < 2:
        raise errors.ProgrammingError(f"{name}() espera dois vetores.")
    right = _mariadb_vector(values[1])
    if vector is None or right is None or len(vector) != len(right):
        return None
    if name == "VEC_DISTANCE_COSINE":
        dot = sum(left * other for left, other in zip(vector, right))
        left_norm = sum(item * item for item in vector)
        right_norm = sum(item * item for item in right)
        if left_norm == 0 or right_norm == 0:
            return 0
        return 1 - dot / (math.sqrt(left_norm) * math.sqrt(right_norm))
    return math.sqrt(sum((left - other) ** 2 for left, other in zip(vector, right)))


def _mariadb_special_function(name: str, values: tuple[object, ...]) -> object:
    if name == "LENGTHB":
        if _null_values(values, 1):
            return None
        if isinstance(values[0], bytes):
            return len(values[0])
        return len(_text(values[0]).encode("utf-8"))
    if name == "DECODE_ORACLE":
        if len(values) < 3:
            raise errors.ProgrammingError("DECODE_ORACLE() espera ao menos 3 argumentos.")
        candidate = values[0]
        pairs = (len(values) - 1) // 2
        for index in range(pairs):
            if candidate == values[1 + index * 2]:
                return values[2 + index * 2]
        return values[-1] if (len(values) - 1) % 2 == 1 else None
    if name == "NATURAL_SORT_KEY":
        return None if _null_values(values, 1) else _mariadb_natural_sort_key(_text(values[0]))
    if name == "SFORMAT":
        return _mariadb_sformat(values)
    if name == "KDF":
        return _mariadb_kdf(values)
    if name == "TRIM_ORACLE":
        if _null_values(values, 1):
            return None
        text = _text(values[0])
        chars = _text(values[1]) if len(values) > 1 and values[1] is not None else None
        return text.strip(chars) if chars else text.strip()
    if name == "CRC32C":
        if not values or values[0] is None:
            return None
        seed = 0xFFFFFFFF
        if len(values) > 1 and values[1] is not None:
            seed = int(_number(values[1])) ^ 0xFFFFFFFF
        payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode("utf-8")
        return _crc32c(payload, seed)
    if name in {"COLUMN_CREATE", "COLUMN_ADD", "COLUMN_DELETE", "COLUMN_EXISTS", "COLUMN_CHECK", "COLUMN_JSON", "COLUMN_LIST", "COLUMN_GET"}:
        return _mariadb_column_function(name, values)
    if name in {"VECTOR", "VEC_FROMTEXT", "VEC_TOTEXT", "VEC_DISTANCE", "VEC_DISTANCE_EUCLIDEAN", "VEC_DISTANCE_COSINE"}:
        return _mariadb_vector_function(name, values)
    if name in {"WSREP_LAST_SEEN_GTID", "WSREP_LAST_WRITTEN_GTID"}:
        return "0-0-0"
    if name == "WSREP_SYNC_WAIT_UPTO_GTID":
        if not values:
            raise errors.ProgrammingError("WSREP_SYNC_WAIT_UPTO_GTID() espera um GTID.")
        return 1 if re.fullmatch(r"\d+-\d+-\d+", _text(values[0]).strip()) else 0
    return NOT_HANDLED


def _postgres_extra_function(name: str, values: tuple[object, ...]) -> object:
    if name == "CBRT":
        if _null_values(values, 1):
            return None
        number = float(_number(values[0]))
        return math.copysign(abs(number) ** (1.0 / 3.0), number)
    if name == "RANDOM":
        return random.random()
    if name == "GEN_RANDOM_UUID":
        return str(uuid.uuid4())
    return NOT_HANDLED


def _binary_function(name: str, values: tuple[object, ...]) -> object:
    if name == "COMPRESS":
        if _null_values(values, 1):
            return None
        payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode("utf-8")
        compressor = zlib.compressobj(level=9, wbits=-15)
        return compressor.compress(payload) + compressor.flush()
    if name in {"UNCOMPRESS", "UNCOMPRESSED_LENGTH"}:
        if _null_values(values, 1) or not isinstance(values[0], bytes):
            return None
        try:
            data = zlib.decompress(values[0], wbits=-15)
        except zlib.error:
            return None
        return len(data) if name == "UNCOMPRESSED_LENGTH" else data
    if name == "TO_HEX":
        if _null_values(values, 1):
            return None
        try:
            number = int(_number(values[0]))
        except (TypeError, ValueError):
            return _text(values[0]).encode("utf-8").hex().lower()
        if number < 0:
            number &= 0xFFFFFFFFFFFFFFFF
        return format(number, "x")
    if name == "HEX":
        if _null_values(values, 1):
            return None
        if isinstance(values[0], bytes):
            return values[0].hex().upper()
        return _text(values[0]).encode("utf-8").hex().upper()
    if name == "UNHEX":
        if _null_values(values, 1):
            return None
        try:
            return bytes.fromhex(_text(values[0]))
        except ValueError:
            return None
    if name == "BIT_COUNT":
        return None if _null_values(values, 1) else int(_number(values[0])).bit_count()
    if name == "CRC32":
        if _null_values(values, 1):
            return None
        payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode("utf-8")
        return zlib.crc32(payload) & 0xFFFFFFFF
    return NOT_HANDLED


def _xor_bytes(payload: bytes, key: bytes) -> bytes:
    return bytes(value ^ key[index % len(key)] for index, value in enumerate(payload)) if key else payload


def _xor_key_bytes(key: bytes, length: int) -> bytes:
    output = bytearray(length)
    if not key:
        return bytes(output)
    for index, value in enumerate(key):
        output[index % length] ^= value
    return bytes(output)


def _crypto_function(name: str, values: tuple[object, ...]) -> object:
    if name == "DECODE" and len(values) == 2:
        format_name = _text(values[1]).casefold()
        if format_name in {"hex", "base64"}:
            try:
                text = _text(values[0])
                if format_name == "hex":
                    return bytes.fromhex(text)
                return base64.b64decode(text)
            except (TypeError, ValueError):
                return None
    if name == "DECODE" and len(values) >= 3:
        candidate = values[0]
        pairs = (len(values) - 1) // 2
        for index in range(pairs):
            if candidate == values[1 + index * 2]:
                return values[2 + index * 2]
        return values[-1] if (len(values) - 1) % 2 == 1 else None
    if name == "ENCRYPT":
        if _null_values(values, 1):
            return None
        salt = _text(values[1]) if len(values) > 1 and values[1] is not None else ""
        return hashlib.sha256((salt + _text(values[0])).encode("utf-8")).hexdigest()
    if _null_values(values, 2):
        return None
    payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode("utf-8")
    key_text = _text(values[1])
    if name in {"AES_ENCRYPT", "AES_DECRYPT"}:
        key = _xor_key_bytes(key_text.encode("utf-8"), 16)
        result = _xor_bytes(payload, key)
        return result if name == "AES_ENCRYPT" else result.decode("utf-8", "replace")
    if name in {"DES_ENCRYPT", "DES_DECRYPT"}:
        key = _xor_key_bytes(key_text.encode("utf-8"), 8)
        try:
            result = (
                _des.encrypt_ecb(payload, key)
                if name == "DES_ENCRYPT"
                else _des.decrypt_ecb(payload, key)
            )
        except (ValueError, IndexError):
            return None
        return result if name == "DES_ENCRYPT" else result.decode("utf-8", "replace")
    if name in {"ENCODE", "DECODE"}:
        key = key_text.encode("utf-8")
        if not key:
            return None
        result = _xor_bytes(payload, key)
        return result if name == "ENCODE" else result.decode("utf-8", "replace")
    return NOT_HANDLED


def parse_text_array(value: object) -> list[object] | None:
    """Parse a PostgreSQL text array literal such as ``{1,2,NULL}``."""

    text = _text(value).strip()
    if len(text) < 2 or text[0] != "{" or text[-1] != "}":
        return None
    inner = text[1:-1]
    if not inner:
        return []
    items: list[str] = []
    current: list[str] = []
    quoted = False
    escaped = False
    for char in inner:
        if escaped:
            current.append(char)
            escaped = False
            continue
        if char == "\\":
            escaped = True
            continue
        if char == '"':
            quoted = not quoted
            continue
        if char == "," and not quoted:
            items.append("".join(current).strip())
            current = []
            continue
        current.append(char)
    items.append("".join(current).strip())
    parsed: list[object] = []
    for item in items:
        if item.upper() == "NULL":
            parsed.append(None)
        elif re.fullmatch(r"-?\d+", item):
            parsed.append(int(item))
        elif re.fullmatch(r"-?\d+\.\d+", item):
            parsed.append(float(item))
        else:
            parsed.append(item)
    return parsed


def _as_array(value: object) -> list[object] | None:
    if isinstance(value, list):
        return list(value)
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, str):
        text = value.strip()
        try:
            parsed = json.loads(text)
        except ValueError:
            parsed = NOT_HANDLED
        if isinstance(parsed, list):
            return list(parsed)
        if text.startswith("{") and text.endswith("}"):
            return parse_text_array(text)
    return None


def _array_shape(value: list[object]) -> list[int]:
    shape = [len(value)]
    if value and isinstance(value[0], list):
        shape.extend(_array_shape(value[0]))
    return shape


def _array_cardinality(value: list[object]) -> int:
    total = 0
    for item in value:
        total += _array_cardinality(item) if isinstance(item, list) else 1
    return total


def _array_function(name: str, values: tuple[object, ...]) -> object:
    if name == "ARRAY":
        return [value for value in values]
    if name == "CARDINALITY":
        if _null_values(values, 1):
            return None
        array = _as_array(values[0])
        return _array_cardinality(array) if array is not None else None
    if name in {"ARRAY_LENGTH", "ARRAY_UPPER", "ARRAY_LOWER", "ARRAY_DIMS", "ARRAY_NDIMS"}:
        if _null_values(values, 1):
            return None
        array = _as_array(values[0])
        if not array:
            return None
        shape = _array_shape(array)
        dimension = 1
        if len(values) > 1 and values[1] is not None:
            try:
                dimension = int(_number(values[1]))
            except (TypeError, ValueError):
                return None
        if name == "ARRAY_DIMS":
            return "".join(f"[1:{size}]" for size in shape)
        if name == "ARRAY_NDIMS":
            return len(shape)
        if name == "ARRAY_LOWER":
            return 1 if 1 <= dimension <= len(shape) else None
        if not 1 <= dimension <= len(shape):
            return None
        return shape[dimension - 1]
    if name in {"ARRAY_POSITION", "ARRAY_POSITIONS"}:
        if len(values) < 2 or values[0] is None:
            return None
        array = _as_array(values[0])
        if array is None:
            return None
        positions = [index + 1 for index, item in enumerate(array) if item == values[1]]
        if name == "ARRAY_POSITION":
            return positions[0] if positions else None
        return positions
    if name == "ARRAY_TO_STRING":
        if _null_values(values, 2):
            return None
        array = _as_array(values[0])
        if array is None:
            return _text(values[0])
        separator = _text(values[1])
        null_text = _text(values[2]) if len(values) > 2 and values[2] is not None else ""
        return separator.join(null_text if item is None else _text(item) for item in array)
    if name == "ARRAY_TO_JSON":
        if _null_values(values, 1):
            return None
        array = _as_array(values[0])
        if array is None:
            return None
        pretty = len(values) > 1 and bool(values[1])
        return json.dumps(array, ensure_ascii=False, indent=4 if pretty else None, separators=None if pretty else (",", ":"))
    if name in {"ARRAY_APPEND", "ARRAY_PREPEND", "ARRAY_CAT", "ARRAY_REMOVE", "ARRAY_REPLACE"}:
        if len(values) < 2:
            return None
        if name == "ARRAY_PREPEND":
            array = _as_array(values[1])
            if array is None:
                return None
            return [values[0]] + array
        array = _as_array(values[0])
        if array is None:
            if values[0] is None:
                return None
            array = []
        if name == "ARRAY_APPEND":
            return array + [values[1]]
        if name == "ARRAY_CAT":
            if values[1] is None:
                return None
            right = _as_array(values[1])
            return array + (right or [])
        if name == "ARRAY_REMOVE":
            return [item for item in array if item != values[1]]
        if len(values) < 3:
            return None
        return [values[2] if item == values[1] else item for item in array]
    return NOT_HANDLED


_XML_FUNCTIONS = frozenset(
    {
        "EXTRACTVALUE",
        "UPDATEXML",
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
)


def _xml_function(name: str, values: tuple[object, ...]) -> object:
    return None if name in _XML_FUNCTIONS else NOT_HANDLED


def _mysql_xml_function(name: str, values: tuple[object, ...]) -> object:
    if name == "EXTRACTVALUE":
        if len(values) < 2:
            raise errors.ProgrammingError("EXTRACTVALUE() espera xml e xpath.")
        return None
    if name == "UPDATEXML":
        if len(values) < 3:
            raise errors.ProgrammingError("UPDATEXML() espera xml, xpath e novo xml.")
        return None
    return NOT_HANDLED


def _firebird_hash64(payload: bytes) -> int:
    """Compute the 64-bit hash used by Firebird ``HASH``."""

    high_bits_mask = 0xF000000000000000
    value = 0
    for byte in payload:
        value = ((value << 4) + byte) & 0xFFFFFFFFFFFFFFFF
        high = value & high_bits_mask
        if high:
            value ^= high >> 56
            value &= ~high
    return value - (1 << 64) if value >= (1 << 63) else value


def _firebird_scalar_function(name: str, values: tuple[object, ...]) -> object:
    """Evaluate Firebird-only scalar helpers with C#-compatible semantics."""

    if name in {"MAXVALUE", "MINVALUE"}:
        candidates = [value for value in values if value is not None]
        if not candidates:
            return None
        try:
            return max(candidates) if name == "MAXVALUE" else min(candidates)
        except TypeError:
            return None
    if name in {"ASCII_CHAR", "UNICODE_CHAR"}:
        if _null_values(values, 1):
            return None
        try:
            return chr(int(_number(values[0])))
        except (TypeError, ValueError, OverflowError):
            return None
    if name in {"ASCII_VAL", "UNICODE_VAL"}:
        if _null_values(values, 1):
            return None
        text = _text(values[0])
        return ord(text[0]) if text else None
    if name in {"BIN_AND", "BIN_OR", "BIN_XOR"}:
        if _null_values(values, 2):
            return None
        left = int(_number(values[0]))
        right = int(_number(values[1]))
        if name == "BIN_AND":
            return left & right
        if name == "BIN_OR":
            return left | right
        return left ^ right
    if name == "BIN_NOT":
        return None if _null_values(values, 1) else ~int(_number(values[0]))
    if name in {"BIN_SHL", "BIN_SHR"}:
        if _null_values(values, 2):
            return None
        value = int(_number(values[0]))
        shift = int(_number(values[1]))
        return value << shift if name == "BIN_SHL" else value >> shift
    if name in {"HEX_ENCODE", "HEX_DECODE"}:
        if _null_values(values, 1):
            return None
        if name == "HEX_ENCODE":
            payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode("utf-8")
            return payload.hex().upper()
        try:
            return bytes.fromhex(_text(values[0]))
        except ValueError:
            return None
    if name in {"BASE64_ENCODE", "BASE64_DECODE"}:
        if _null_values(values, 1):
            return None
        if name == "BASE64_ENCODE":
            payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode("utf-8")
            return base64.b64encode(payload).decode("ascii")
        try:
            return base64.b64decode(_text(values[0]), validate=False)
        except (ValueError, TypeError):
            return None
    if name in {"HASH", "CRYPT_HASH"}:
        if _null_values(values, 1):
            return None
        payload = values[0] if isinstance(values[0], bytes) else _text(values[0]).encode("utf-8")
        algorithm = _text(values[1]).upper() if len(values) > 1 and values[1] is not None else ""
        if name == "CRYPT_HASH":
            digest = hashlib.new(algorithm.lower(), payload) if algorithm else None
            return digest.digest() if digest is not None else None
        if algorithm and algorithm != "CRC32":
            return None
        if algorithm == "CRC32":
            crc = zlib.crc32(payload) & 0xFFFFFFFF
            return crc - (1 << 32) if crc >= (1 << 31) else crc
        return _firebird_hash64(payload)
    return NOT_HANDLED


def _next_uuid_short() -> int:
    """Return a monotonic UUID_SHORT value compatible with Int64."""

    global _UUID_SHORT_COUNTER
    base = int(time_module.time() * 1000) * 1000
    with _UUID_SHORT_LOCK:
        if _UUID_SHORT_COUNTER < base:
            _UUID_SHORT_COUNTER = base
        _UUID_SHORT_COUNTER += 1
        return _UUID_SHORT_COUNTER


def _uuid_network_function(name: str, values: tuple[object, ...]) -> object:
    if name == "UUID":
        return str(uuid.uuid4())
    if name == "UUID_SHORT":
        if values:
            raise errors.ProgrammingError("UUID_SHORT() nao aceita argumentos.")
        return _next_uuid_short()
    if name == "IS_UUID":
        if _null_values(values, 1):
            return None
        try:
            uuid.UUID(_text(values[0]))
            return 1
        except (ValueError, AttributeError):
            return 0
    if name == "CHAR_TO_UUID":
        if _null_values(values, 1):
            return None
        try:
            return uuid.UUID(_text(values[0])).bytes
        except (ValueError, AttributeError):
            return None
    if name == "UUID_TO_CHAR":
        if _null_values(values, 1):
            return None
        try:
            if isinstance(values[0], bytes) and len(values[0]) == 16:
                return str(uuid.UUID(bytes=values[0])).upper()
            return str(uuid.UUID(_text(values[0]))).upper()
        except (ValueError, AttributeError):
            return None
    if name == "GEN_UUID":
        return uuid.uuid4().bytes
    if name == "INET_ATON":
        if _null_values(values, 1):
            return None
        try:
            return int(ipaddress.IPv4Address(_text(values[0])))
        except ipaddress.AddressValueError:
            return None
    if name == "INET_NTOA":
        if _null_values(values, 1):
            return None
        try:
            return str(ipaddress.IPv4Address(int(_number(values[0]))))
        except (ipaddress.AddressValueError, ValueError):
            return None
    if name in {"IS_IPV4", "IS_IPV6", "IS_IPV4_COMPAT", "IS_IPV4_MAPPED"}:
        if _null_values(values, 1):
            return None
        try:
            address = ipaddress.ip_address(_text(values[0]).strip())
        except ValueError:
            return 0
        if name == "IS_IPV4":
            return 1 if isinstance(address, ipaddress.IPv4Address) else 0
        if name == "IS_IPV6":
            return 1 if isinstance(address, ipaddress.IPv6Address) else 0
        if not isinstance(address, ipaddress.IPv6Address):
            return 0
        if name == "IS_IPV4_MAPPED":
            return 1 if address.ipv4_mapped is not None else 0
        return 1 if address.packed[:12] == b"\x00" * 12 else 0
    if name in {"INET6_ATON", "INET6_NTOA"}:
        if _null_values(values, 1):
            return None
        try:
            if name == "INET6_ATON":
                address = ipaddress.ip_address(_text(values[0]).strip())
                return address.packed
            if isinstance(values[0], bytes):
                if len(values[0]) == 4:
                    return str(ipaddress.IPv4Address(values[0]))
                if len(values[0]) == 16:
                    return str(ipaddress.IPv6Address(values[0]))
            return None
        except (ValueError, ipaddress.AddressValueError):
            return None
    return NOT_HANDLED


def _date_part(value: object, unit: object) -> object:
    moment = _as_datetime(value)
    if moment is None:
        return None
    key = _text(unit).upper()
    if key in {"TZ", "TZOFFSET"}:
        return _timezone_offset_minutes(value)
    if key in {"YEAR", "YY", "YYYY"}:
        return moment.year
    if key in {"QUARTER", "QQ", "Q"}:
        return (moment.month - 1) // 3 + 1
    if key in {"MONTH", "MM", "M"}:
        return moment.month
    if key in {"DAY", "DD", "D"}:
        return moment.day
    if key in {"HOUR", "HH"}:
        return moment.hour
    if key in {"MINUTE", "MI", "N"}:
        return moment.minute
    if key in {"SECOND", "SS", "S"}:
        return moment.second
    if key in {"MILLISECOND", "MS"}:
        return moment.microsecond // 1000
    if key in {"MICROSECOND", "MCS", "US"}:
        return moment.microsecond
    if key in {"DAYOFWEEK", "DW"}:
        return (moment.weekday() + 1) % 7 + 1
    if key in {"DAYOFYEAR", "DY", "Y"}:
        return moment.timetuple().tm_yday
    if key in {"WEEK", "WK", "WW"}:
        return moment.isocalendar().week
    if key in {"ISO_WEEK", "ISOWK", "ISOWW"}:
        return moment.isocalendar().week
    if key in {"WEEKDAY", "W"}:
        return (moment.weekday() + 1) % 7 + 1
    raise errors.ProgrammingError(f"Unsupported temporal unit '{unit}'")


def _to_days(value: object) -> int | None:
    moment = _as_date(value)
    return moment.toordinal() if moment is not None else None


def _to_seconds(value: object) -> int | None:
    moment = _as_datetime(value)
    if moment is None:
        return None
    return (moment.date().toordinal() - 1) * 86400 + moment.hour * 3600 + moment.minute * 60 + moment.second + 1


def _unix_timestamp(values: tuple[object, ...]) -> int | None:
    if not values:
        return int(datetime.now(timezone.utc).timestamp())
    moment = _as_datetime(values[0])
    if moment is None:
        return None
    return int(moment.replace(tzinfo=timezone.utc).timestamp())


def _date_format(values: tuple[object, ...]) -> str | None:
    if _null_values(values, 2):
        return None
    moment = _as_datetime(values[0])
    if moment is None:
        return None
    return _format_mysql_datetime(moment, _text(values[1]))


def _from_unix_time(values: tuple[object, ...]) -> object:
    if _null_values(values, 1):
        return None
    try:
        moment = datetime.fromtimestamp(
            float(_number(values[0])), timezone.utc
        ).replace(tzinfo=None)
    except (TypeError, ValueError, OverflowError, OSError):
        return None
    if len(values) > 1:
        if values[1] is None:
            return None
        format_text = _text(values[1])
        if not format_text.strip():
            return None
        return _format_mysql_datetime(moment, format_text)
    return moment


def _from_days(values: tuple[object, ...]) -> date | None:
    if _null_values(values, 1):
        return None
    days = int(_number(values[0]))
    return date(1, 1, 1) + timedelta(days=days - 1) if days >= 1 else None


def _time_zone_offset(value: object) -> timedelta | None:
    text = _text(value).strip().upper()
    if text in {"UTC", "GMT", "SYSTEM"}:
        return timedelta(0)
    match = re.fullmatch(r"([+-])(\d{2}):(\d{2})", text)
    if match is None:
        return None
    delta = timedelta(hours=int(match.group(2)), minutes=int(match.group(3)))
    return -delta if match.group(1) == "-" else delta


def _convert_tz(values: tuple[object, ...]) -> datetime | None:
    if _null_values(values, 3):
        return None
    moment = _as_datetime(values[0])
    source = _time_zone_offset(values[1])
    target = _time_zone_offset(values[2])
    if moment is None or source is None or target is None:
        return None
    return moment - source + target


def _str_to_date(values: tuple[object, ...]) -> datetime | None:
    if _null_values(values, 2):
        return None
    try:
        return datetime.strptime(_text(values[0]), _mysql_to_python_format(_text(values[1])))
    except ValueError:
        return None


def _to_number(values: tuple[object, ...]) -> Decimal | None:
    if not values or values[0] is None:
        return None
    value = values[0]
    if isinstance(value, bool):
        return Decimal(int(value))
    if isinstance(value, (int, Decimal)):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(str(value))
    text = _text(value).strip()
    mask = _text(values[1]).upper() if len(values) > 1 and values[1] is not None else ""
    negative = text.startswith("(") and text.endswith(")")
    if negative:
        text = text[1:-1]
    if mask:
        decimal_separator = "." if "D" in mask else ","
        group_separator = "," if "G" in mask else "."
    else:
        decimal_separator = "."
        group_separator = ","
    cleaned = text.replace(" ", "").replace(group_separator, "")
    if decimal_separator != ".":
        cleaned = cleaned.replace(decimal_separator, ".")
    try:
        number = Decimal(cleaned)
    except (ArithmeticError, ValueError):
        return None
    return -number if negative else number


def _to_char(values: tuple[object, ...]) -> str | None:
    if not values or values[0] is None:
        return None
    mask = _text(values[1]) if len(values) > 1 and values[1] is not None else ""
    value = values[0]
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        return _format_number(value, mask) if mask else _text(value)
    if not mask:
        return _text(value)
    moment, offset = _datetime_offset(value)
    if moment is datetime.min:
        return _text(value)
    return _format_oracle_datetime(moment, mask, offset)


def _to_date(values: tuple[object, ...]) -> date | None:
    if not values or values[0] is None:
        return None
    if len(values) < 2 or values[1] is None:
        return _as_date(values[0])
    try:
        return datetime.strptime(
            _text(values[0]), _oracle_to_python_format(_text(values[1]))
        ).date()
    except ValueError:
        return None


def _to_timestamp(values: tuple[object, ...]) -> datetime | None:
    if not values or values[0] is None:
        return None
    if len(values) < 2 or values[1] is None:
        return _as_datetime(values[0])
    try:
        return datetime.strptime(
            _text(values[0]), _oracle_to_python_format(_text(values[1]))
        )
    except ValueError:
        return None


def _last_day(values: tuple[object, ...]) -> datetime | None:
    if _null_values(values, 1):
        return None
    moment = _as_datetime(values[0])
    if moment is None:
        return None
    return moment.replace(day=monthrange(moment.year, moment.month)[1])


def _next_day(values: tuple[object, ...]) -> datetime | None:
    if _null_values(values, 2):
        return None
    moment = _as_datetime(values[0])
    if moment is None:
        return None
    weekday = {
        "SUN": 6, "SUNDAY": 6,
        "MON": 0, "MONDAY": 0,
        "TUE": 1, "TUES": 1, "TUESDAY": 1,
        "WED": 2, "WEDNESDAY": 2,
        "THU": 3, "THUR": 3, "THURSDAY": 3,
        "FRI": 4, "FRIDAY": 4,
        "SAT": 5, "SATURDAY": 5,
    }.get(_text(values[1]).strip().upper())
    if weekday is None:
        return None
    delta = (weekday - moment.weekday()) % 7 or 7
    return datetime.combine(moment.date() + timedelta(days=delta), time())


def _add_months(values: tuple[object, ...]) -> datetime | None:
    if _null_values(values, 2):
        return None
    moment = _as_datetime(values[0])
    if moment is None:
        return None
    return _shift_months(moment, int(_number(values[1])))


def _months_between(values: tuple[object, ...]) -> float | None:
    if _null_values(values, 2):
        return None
    start = _as_datetime(values[0])
    end = _as_datetime(values[1])
    if start is None or end is None:
        return None
    months = (start.year - end.year) * 12 + start.month - end.month
    return months + (start.day - end.day) / 31.0


def _add_days(values: tuple[object, ...], unit: str) -> datetime | None:
    if _null_values(values, 2):
        return None
    moment = _as_datetime(values[0])
    if moment is None:
        return None
    return _apply_delta(moment, unit, _number(values[1]))


def _date_add(values: tuple[object, ...], sign: int) -> datetime | None:
    if _null_values(values, 2):
        return None
    moment = _as_datetime(values[0])
    if moment is None:
        return None
    interval = values[1]
    if isinstance(interval, IntervalValue):
        amount = interval.amount
        unit = interval.unit
        if not unit and isinstance(amount, str):
            match = re.fullmatch(r"\s*([-+]?\d+(?:\.\d+)?)\s+([A-Za-z_]+)\s*", amount)
            if match is not None:
                amount, unit = match.group(1), match.group(2)
        if not unit:
            unit = "DAY"
        return _apply_delta(moment, unit, sign * _number(amount))
    return moment + timedelta(days=sign * int(_number(interval)))


def _fraction_microseconds(fraction: int, precision: int | None) -> int:
    """Convert a SQL Server fractional-seconds value and precision to microseconds."""

    precision = 7 if precision is None else precision
    if precision <= 0:
        return 0
    if precision <= 6:
        return fraction * 10 ** (6 - precision)
    return fraction // 10 ** (precision - 6)


def _date_parts(values: tuple[object, ...], kind: str, name: str = "") -> object:
    try:
        numbers = [int(_number(value)) for value in values]
    except (TypeError, ValueError):
        return None
    if kind == "DATE":
        if len(numbers) < 3:
            return None
        return date(numbers[0], numbers[1], numbers[2])
    if kind == "TIME":
        if len(numbers) < 3:
            return None
        microsecond = (
            _fraction_microseconds(numbers[3], numbers[4])
            if len(numbers) > 3
            else 0
        )
        return time(numbers[0], numbers[1], numbers[2], microsecond)
    if len(numbers) < 3:
        return None
    if name == "DATETIME2FROMPARTS":
        microsecond = (
            _fraction_microseconds(numbers[6], numbers[7])
            if len(numbers) > 6
            else 0
        )
    else:
        microsecond = numbers[6] * 1000 if len(numbers) > 6 else 0
    return datetime(
        numbers[0],
        numbers[1],
        numbers[2],
        numbers[3] if len(numbers) > 3 else 0,
        numbers[4] if len(numbers) > 4 else 0,
        numbers[5] if len(numbers) > 5 else 0,
        microsecond,
    )


def _init_cap(text: str) -> str:
    builder: list[str] = []
    make_upper = True
    for char in text:
        if char.isalnum():
            builder.append(char.upper() if make_upper else char.lower())
            make_upper = False
        else:
            builder.append(char)
            make_upper = True
    return "".join(builder)


def _soundex(value: object) -> str:
    text = _text(value)
    if not text.strip():
        return ""
    codes = {
        "B": "1", "F": "1", "P": "1", "V": "1",
        "C": "2", "G": "2", "J": "2", "K": "2", "Q": "2", "S": "2", "X": "2", "Z": "2",
        "D": "3", "T": "3",
        "L": "4",
        "M": "5", "N": "5",
        "R": "6",
    }
    first = text[0].upper()
    encoded: list[str] = []
    previous: str | None = None
    for char in text[1:]:
        code = codes.get(char.upper())
        if code is None:
            previous = None
            continue
        if previous == code:
            continue
        encoded.append(code)
        previous = code
    return (first + "".join(encoded) + "0000")[:4]


def _text_function(name: str, values: tuple[object, ...]) -> object:
    if name == "CONCAT_WS":
        if not values or values[0] is None:
            return None
        separator = _text(values[0])
        return separator.join(_text(value) for value in values[1:] if value is not None)
    if name in {"MD5", "SHA", "SHA1", "SHA2"}:
        if _null_values(values, 1):
            return None
        payload = _text(values[0]).encode("utf-8")
        if name == "MD5":
            return hashlib.md5(payload).hexdigest()
        if name in {"SHA", "SHA1"}:
            return hashlib.sha1(payload).hexdigest()
        if len(values) < 2 or values[1] is None:
            return None
        try:
            bits = int(_number(values[1]))
        except (TypeError, ValueError):
            return None
        bits = 256 if bits == 0 else bits
        if bits == 224:
            return hashlib.sha256(payload).hexdigest()[:56]
        if bits == 256:
            return hashlib.sha256(payload).hexdigest()
        if bits == 384:
            return hashlib.sha384(payload).hexdigest()
        if bits == 512:
            return hashlib.sha512(payload).hexdigest()
        return None
    if name == "SOUNDEX":
        return None if _null_values(values, 1) else _soundex(values[0])
    if name == "DIFFERENCE":
        if _null_values(values, 2):
            return None
        left, right = _soundex(values[0]), _soundex(values[1])
        return sum(1 for first, second in zip(left, right) if first == second)
    if name == "QUOTENAME":
        if _null_values(values, 1):
            return None
        text = _text(values[0])
        delimiter = _text(values[1]) if len(values) > 1 and values[1] is not None else ""
        quote = delimiter[0] if delimiter else "["
        closing = {"[": "]", "(": ")", "<": ">", "{": "}"}.get(quote, quote)
        return quote + text.replace(closing, closing + closing) + closing
    if name == "REPLICATE":
        if _null_values(values, 2):
            return None
        return _text(values[0]) * max(0, int(_number(values[1])))
    if name == "PATINDEX":
        if _null_values(values, 2):
            return None
        pattern = _text(values[0]).replace("%", ".*").replace("_", ".")
        if pattern.startswith(".*"):
            pattern = pattern[2:]
        match = re.search(pattern, _text(values[1]), re.IGNORECASE)
        return match.start() + 1 if match else 0
    if name in {"ASCII", "UNICODE"}:
        if _null_values(values, 1):
            return None
        text = _text(values[0])
        if not text:
            return 0 if name == "ASCII" else None
        code_point = ord(text[0])
        if name == "UNICODE":
            return code_point
        if code_point <= 0xFFFF:
            return code_point
        return 0xD800 + ((code_point - 0x10000) >> 10)
    if name in {"CHAR", "NCHAR"}:
        if _null_values(values, 1):
            return None
        try:
            code = int(_number(values[0]))
            if 0 <= code <= 0x10FFFF and not 0xD800 <= code <= 0xDFFF:
                return chr(code)
        except (TypeError, ValueError, OverflowError):
            pass
        return _text(values[0])
    if name in {"LEFT", "RIGHT"}:
        if _null_values(values, 2):
            return None
        text = _text(values[0])
        length = int(_number(values[1]))
        if length <= 0:
            return ""
        return text[:length] if name == "LEFT" else text[-length:]
    if name == "INSTR":
        if _null_values(values, 2):
            return None
        haystack, needle = _text(values[0]), _text(values[1])
        return 1 if not needle else haystack.find(needle) + 1 if needle in haystack else 0
    if name in {"LOCATE", "POSITION"}:
        if name == "LOCATE":
            needle, haystack = values[0], values[1] if len(values) > 1 else None
        else:
            needle, haystack = values[0], values[1] if len(values) > 1 else None
        if needle is None or haystack is None:
            return None
        start = int(_number(values[2])) if len(values) > 2 and values[2] is not None else 1
        if start < 1:
            return 0
        index = _text(haystack).find(_text(needle), start - 1)
        return index + 1 if index >= 0 else 0
    if name in {"LPAD", "RPAD"}:
        if _null_values(values, 2):
            return None
        text = _text(values[0])
        length = int(_number(values[1]))
        pad = _text(values[2]) if len(values) > 2 else " "
        if length < 0 or not pad:
            return None
        if len(text) >= length:
            return text[:length]
        needed = length - len(text)
        filler = (pad * ((needed // len(pad)) + 1))[:needed]
        return filler + text if name == "LPAD" else text + filler
    if name == "REVERSE":
        return None if _null_values(values, 1) else _text(values[0])[::-1]
    if name == "REPEAT":
        if _null_values(values, 2):
            return None
        count = int(_number(values[1]))
        return "" if count <= 0 else _text(values[0]) * count
    if name == "SPACE":
        if _null_values(values, 1):
            return None
        return " " * max(0, int(_number(values[0])))
    if name == "TRANSLATE":
        if _null_values(values, 3):
            return None
        source = _text(values[0])
        source_chars = _text(values[1])
        target_chars = _text(values[2])
        builder: list[str] = []
        for char in source:
            index = source_chars.find(char)
            if index < 0:
                builder.append(char)
            elif index < len(target_chars):
                builder.append(target_chars[index])
        return "".join(builder)
    if name == "BIT_LENGTH":
        if _null_values(values, 1):
            return None
        value = values[0]
        if isinstance(value, bytes):
            return len(value) * 8
        return (len(_text(value).encode("utf-16-le")) // 2) * 8
    if name == "OCTET_LENGTH":
        if _null_values(values, 1):
            return None
        value = values[0]
        if isinstance(value, bytes):
            return len(value)
        return len(_text(value).encode("utf-8"))
    if name == "SPLIT_PART":
        if _null_values(values, 3):
            return None
        delimiter = _text(values[1])
        parts = [_text(values[0])] if delimiter == "" else _text(values[0]).split(delimiter)
        index = int(_number(values[2]))
        return parts[index - 1] if 0 < index <= len(parts) else ""
    if name == "STARTS_WITH":
        if _null_values(values, 2):
            return None
        return _text(values[0]).startswith(_text(values[1]))
    if name == "INITCAP":
        return None if _null_values(values, 1) else _init_cap(_text(values[0]))
    if name == "SUBSTRING_INDEX":
        if _null_values(values, 3):
            return None
        delimiter = _text(values[1])
        count = int(_number(values[2]))
        if count == 0 or delimiter == "":
            return ""
        parts = _text(values[0]).split(delimiter)
        if abs(count) >= len(parts):
            return _text(values[0])
        if count > 0:
            return delimiter.join(parts[:count])
        return delimiter.join(parts[count:])
    if name == "STUFF":
        if _null_values(values, 4):
            return None
        text = _text(values[0])
        start = int(_number(values[1]))
        length = int(_number(values[2]))
        if start <= 0 or length < 0 or start > len(text) + 1:
            return None
        zero_based = start - 1
        safe_length = min(length, len(text) - zero_based)
        return text[:zero_based] + _text(values[3]) + text[zero_based + safe_length:]
    if name == "CHARINDEX":
        needle = "" if not values or values[0] is None else _text(values[0])
        haystack = "" if len(values) < 2 or values[1] is None else _text(values[1])
        start_index = 0
        if len(values) > 2 and values[2] is not None:
            start_index = int(_number(values[2])) - 1
            if start_index < 0:
                return 0
        if needle == "":
            return start_index + 1
        index = haystack.find(needle, start_index)
        return index + 1 if index >= 0 else 0
    return NOT_HANDLED


def _date_diff_short(values: tuple[object, ...]) -> int | None:
    if len(values) != 2 or values[0] is None or values[1] is None:
        return None
    start = _as_datetime(values[0])
    end = _as_datetime(values[1])
    if start is None or end is None:
        return None
    return (start.date() - end.date()).days


def _temporal_function(name: str, values: tuple[object, ...]) -> object:
    if name in {"TO_NUMBER", "DEC"}:
        return _to_number(values)
    if name == "TO_TIMESTAMP_TZ":
        if not values or values[0] is None:
            return None
        value = values[0]
        if isinstance(value, datetime):
            return value
        text = _text(value)
        if len(values) > 1 and values[1] is not None:
            try:
                return datetime.strptime(text, _oracle_to_python_format(_text(values[1])))
            except ValueError:
                return None
        return _as_datetime_offset(text)
    if name in {"DATEDIFF", "DATEDIFF_BIG"} and len(values) == 2:
        return _date_diff_short(values)
    if name in {"DATE", "TIME", "TIMESTAMP", "DATETIME"}:
        if _null_values(values, 1):
            return None
        if name == "TIME":
            return _as_time(values[0])
        moment = _as_datetime(values[0])
        if moment is None:
            return None
        if name == "DATE":
            return moment.date()
        if name == "DATETIME" and len(values) > 1:
            interval = _text(values[1]).strip()
            match = re.match(r"^([+-])\s*(\d+)\s+([A-Za-z]+)", interval)
            if match is not None:
                sign = -1 if match.group(1) == "-" else 1
                return _apply_delta(
                    moment,
                    match.group(3),
                    sign * int(match.group(2)),
                )
        return moment
    if name == "MAKEDATE":
        if _null_values(values, 2):
            return None
        try:
            year = int(_number(values[0]))
            day_of_year = int(_number(values[1]))
            if day_of_year <= 0:
                return None
            return date(year, 1, 1) + timedelta(days=day_of_year - 1)
        except (TypeError, ValueError, OverflowError):
            return None
    if name == "MAKETIME":
        if _null_values(values, 3):
            return None
        try:
            hours = int(_number(values[0]))
            minutes = int(_number(values[1]))
            seconds = float(_number(values[2]))
            return timedelta(hours=hours, minutes=minutes, seconds=seconds)
        except (TypeError, ValueError, OverflowError):
            return None
    if name in {"DAYNAME", "MONTHNAME"}:
        if _null_values(values, 1):
            return None
        moment = _as_datetime(values[0])
        if moment is None:
            return None
        return moment.strftime("%A" if name == "DAYNAME" else "%B")
    if name in {"DAYOFMONTH", "DAYOFWEEK", "DAYOFYEAR", "WEEKDAY", "WEEK", "WEEKOFYEAR", "YEARWEEK", "QUARTER"}:
        if _null_values(values, 1):
            return None
        moment = _as_datetime(values[0])
        if moment is None:
            return None
        if name == "DAYOFMONTH":
            return moment.day
        if name == "DAYOFWEEK":
            return (moment.weekday() + 1) % 7 + 1
        if name == "DAYOFYEAR":
            return moment.timetuple().tm_yday
        if name == "WEEKDAY":
            return moment.weekday()
        if name == "QUARTER":
            return (moment.month - 1) // 3 + 1
        iso = moment.isocalendar()
        if name == "WEEKOFYEAR":
            return iso.week
        if name == "YEARWEEK":
            return iso.year * 100 + iso.week
        first = datetime(moment.year, 1, 1)
        return (moment.timetuple().tm_yday - 1 + (first.weekday() + 1) % 7) // 7
    if name == "LAST_DAY":
        return _last_day(values)
    if name == "NEXT_DAY":
        return _next_day(values)
    if name == "ADD_MONTHS":
        return _add_months(values)
    if name == "MONTHS_BETWEEN":
        return _months_between(values)
    if name == "MICROSECOND":
        if _null_values(values, 1):
            return None
        moment = _as_datetime(values[0])
        return moment.microsecond if moment is not None else None
    if name in {"DAYOFWEEK_ISO", "WEEK_ISO"}:
        if _null_values(values, 1):
            return None
        moment = _as_datetime(values[0])
        if moment is None:
            return None
        return moment.isoweekday() if name == "DAYOFWEEK_ISO" else moment.isocalendar().week
    if name == "MIDNIGHT_SECONDS":
        if _null_values(values, 1):
            return None
        if isinstance(values[0], timedelta):
            return int(values[0].total_seconds())
        moment = _as_datetime(values[0])
        if moment is not None:
            return moment.hour * 3600 + moment.minute * 60 + moment.second
        parsed = _as_time(values[0])
        return (
            parsed.hour * 3600 + parsed.minute * 60 + parsed.second
            if parsed is not None
            else None
        )
    if name in {"ADDTIME", "SUBTIME"}:
        if _null_values(values, 2):
            return None
        if isinstance(values[0], (timedelta, time)) or (
            isinstance(values[0], str)
        ):
            base_delta = _as_timedelta(values[0])
            if base_delta is not None:
                amount = _as_timedelta(values[1])
                if amount is None:
                    return None
                return (
                    base_delta + amount
                    if name == "ADDTIME"
                    else base_delta - amount
                )
        base = _as_datetime(values[0])
        amount = _as_time(values[1])
        if base is None or amount is None:
            return None
        delta = timedelta(hours=amount.hour, minutes=amount.minute, seconds=amount.second)
        result = base + delta if name == "ADDTIME" else base - delta
        if isinstance(values[0], time) or (
            isinstance(values[0], str) and ":" in values[0] and "-" not in values[0]
        ):
            return result.time()
        return result
    if name == "TIME_FORMAT":
        if _null_values(values, 2):
            return None
        moment = _as_time(values[0])
        if moment is None:
            return None
        return _format_mysql_datetime(
            datetime.combine(date(1900, 1, 1), moment), _text(values[1])
        )
    if name == "FROM_UNIXTIME":
        return _from_unix_time(values)
    if name == "FROM_DAYS":
        return _from_days(values)
    if name == "CONVERT_TZ":
        return _convert_tz(values)
    if name in {"PERIOD_ADD", "PERIOD_DIFF"}:
        if _null_values(values, 2):
            return None
        try:
            first_raw = abs(int(_number(values[0])))
            second_raw = abs(int(_number(values[1])))
        except (TypeError, ValueError):
            return None
        first_year, first_month = divmod(first_raw, 100)
        if not 1 <= first_month <= 12:
            return None
        if name == "PERIOD_ADD":
            total = first_year * 12 + first_month - 1 + int(_number(values[1]))
            year, month_index = divmod(total, 12)
            return year * 100 + month_index + 1
        second_year, second_month = divmod(second_raw, 100)
        if not 1 <= second_month <= 12:
            return None
        return (first_year * 12 + first_month) - (second_year * 12 + second_month)
    if name == "TO_DAYS":
        return None if _null_values(values, 1) else _to_days(values[0])
    if name == "TO_SECONDS":
        return None if _null_values(values, 1) else _to_seconds(values[0])
    if name == "UNIX_TIMESTAMP":
        return _unix_timestamp(values)
    if name == "DATE_FORMAT":
        return _date_format(values)
    if name == "STR_TO_DATE":
        return _str_to_date(values)
    if name == "TO_CHAR":
        return _to_char(values)
    if name == "TO_DATE":
        return _to_date(values)
    if name == "TO_TIMESTAMP":
        return _to_timestamp(values)
    if name == "SEC_TO_TIME":
        if _null_values(values, 1):
            return None
        try:
            return timedelta(seconds=float(_number(values[0])))
        except (TypeError, ValueError, OverflowError):
            return None
    if name == "TIME_TO_SEC":
        if _null_values(values, 1):
            return None
        if isinstance(values[0], timedelta):
            return int(values[0].total_seconds())
        moment = _as_time(values[0])
        return moment.hour * 3600 + moment.minute * 60 + moment.second if moment else None
    if name in {"ADDDATE", "DATE_ADD", "SUBDATE", "DATE_SUB"}:
        return _date_add(values, -1 if name in {"SUBDATE", "DATE_SUB"} else 1)
    if name in {"ADD_DAYS", "ADD_HOURS", "ADD_MINUTES", "ADD_SECONDS", "ADD_MONTHS", "ADD_YEARS"}:
        return _add_days(values, name.removeprefix("ADD_"))
    if name in {"DATEFROMPARTS", "TIMEFROMPARTS", "DATETIMEFROMPARTS", "SMALLDATETIMEFROMPARTS", "DATETIME2FROMPARTS"}:
        kind = "DATE" if name == "DATEFROMPARTS" else "TIME" if name == "TIMEFROMPARTS" else "DATETIME"
        return _date_parts(values, kind, name)
    return NOT_HANDLED


_register(
    "ASCII CHAR NCHAR UNICODE LEFT RIGHT INSTR LOCATE POSITION LPAD RPAD REVERSE REPEAT REPLICATE SPACE "
    "TRANSLATE BIT_LENGTH OCTET_LENGTH STARTS_WITH INITCAP CONCAT_WS MD5 SOUNDEX",
    ALL_PROVIDERS,
    lambda name, values: _text_function(name, values),
)
_register("SPLIT_PART", POSTGRES_PROVIDERS, lambda name, values: _text_function(name, values))
_register("SUBSTRING_INDEX", MYSQL_PROVIDERS, lambda name, values: _text_function(name, values))
_register("SHA SHA1 SHA2", MYSQL_PROVIDERS, lambda name, values: _text_function(name, values))
_register(
    "STUFF CHARINDEX PATINDEX QUOTENAME DIFFERENCE",
    SQLSERVER_PROVIDERS,
    lambda name, values: _text_function(name, values),
)
_register(
    "ABSVAL BIN ACOS ASIN ATAN ATAN2 COS COSH COT DEGREES EXP LN LOG LOG10 RADIANS RAND "
    "SIN SINH TAN TANH ACOSH ASINH ATANH PI PRINTF SQLITE3_MPRINTF",
    ALL_PROVIDERS,
    lambda name, values: _numeric_function(name, values)
    if name not in {"PRINTF", "SQLITE3_MPRINTF"}
    else _printf(values),
)
_register("LOG2", MYSQL_PROVIDERS | SQLITE_PROVIDERS | AUTO_PROVIDERS, lambda name, values: _numeric_function(name, values))
_register(
    "CHR DATALENGTH ISNUMERIC ISDATE LCM DIV ELT MAKE_SET EXPORT_SET HEXTORAW RAWTOHEX "
    "FORMATMESSAGE CONV MAKE_DATE MAKE_TIME MAKE_TIMESTAMP EOMONTH JULIANDAY",
    ALL_PROVIDERS,
    lambda name, values: _utility_function(name, values),
)
_register(
    "NLS_CHARSET_DECL_LEN NLS_CHARSET_ID NLS_CHARSET_NAME NLS_COLLATION_ID "
    "NLS_COLLATION_NAME NLS_INITCAP NLS_LOWER NLS_UPPER NLSSORT "
    "FREETEXT CONTAINS MATCH_AGAINST FOUND_ROWS ROW_COUNT LIKELY UNLIKELY LIKELIHOOD "
    "CHECKSUM BINARY_CHECKSUM NEWID NEWSEQUENTIALID SYS_GUID ZEROBLOB "
    "SQLITE3_RESULT_ZEROBLOB SQUARE REMAINDER NANVL WIDTH_BUCKET STR "
    "TO_BINARY_DOUBLE TO_BINARY_FLOAT TO_BLOB TO_CLOB TO_LOB TO_MULTI_BYTE "
    "TO_NCHAR TO_NCLOB TO_SINGLE_BYTE TO_ASCII UNISTR UNISTR_QUOTE TYPEOF UNIXEPOCH "
    "UTC_DATE UTC_TIME UTC_TIMESTAMP TIMEDIFF SYSDATE SYSTEMDATE SYSTIMESTAMP "
    "SYSDATETIMEOFFSET SYSUTCDATETIME STATEMENT_TIMESTAMP TRANSACTION_TIMESTAMP "
    "CLOCK_TIMESTAMP DATETIMEOFFSETFROMPARTS MAKE_TIMESTAMPTZ QUOTE_IDENT "
    "QUOTE_LITERAL PARSENAME PARSE_IDENT TO_DSINTERVAL TO_YMINTERVAL ATN2 AGE CHARSET "
    "COERCIBILITY COLLATION ERROR_LINE ERROR_MESSAGE ERROR_NUMBER ERROR_PROCEDURE "
    "ERROR_SEVERITY ERROR_STATE GLOB HOST HOSTMASK NETMASK NETWORK INET_SAME_FAMILY "
    "MIN_SCALE OCT ORD MASKLEN MEMBER_OF NORMALIZE NUM_NONNULLS NUM_NULLS "
    "STRFTIME STRING_ESCAPE SWITCHOFFSET TODATETIMEOFFSET SYS_EXTRACT_UTC VSIZE REF "
    "CURRENT_QUERY DAYS DECOMPRESS MAKE_INTERVAL",
    ALL_PROVIDERS,
    lambda name, values: _platform_function(name, values),
)
_register(
    " ".join(sorted(_SQLSERVER_STUB_FUNCTIONS)),
    SQLSERVER_PROVIDERS,
    lambda name, values: _sqlserver_stub_function(name, values),
)
_register(
    "CLUSTER_DETAILS CLUSTER_DISTANCE CLUSTER_ID CLUSTER_PROBABILITY "
    "CLUSTER_SET CUBE_TABLE DATAOBJ_TO_MAT_PARTITION DATAOBJ_TO_PARTITION "
    "FEATURE_COMPARE FEATURE_DETAILS FEATURE_ID FEATURE_SET FEATURE_VALUE NCGR "
    "POWERMULTISET POWERMULTISET_BY_CARDINALITY PREDICTION PREDICTION_BOUNDS "
    "PREDICTION_COST PREDICTION_DETAILS PREDICTION_PROBABILITY PREDICTION_SET "
    "PRESENTNNV PRESENTV ORA_DM_PARTITION_NAME "
    "ORA_DST_AFFECTED ORA_DST_CONVERT ORA_DST_ERROR ORA_INVOKING_USER "
    "ORA_INVOKING_USERID SYS_CONNECT_BY_PATH SYS_OP_ZONE_ID SYS_DBURIGEN "
    "SYS_TYPEID SYS_XMLAGG SYS_XMLGEN SCN_TO_TIMESTAMP TIMESTAMP_TO_SCN "
    "TO_APPROX_COUNT_DISTINCT TO_APPROX_PERCENTILE MAKE_REF",
    ORACLE_PROVIDERS,
    lambda name, values: _oracle_stub_function(name, values),
)
_register(
    " ".join(sorted(_ORACLE_STATS_FUNCTIONS)),
    ORACLE_PROVIDERS,
    lambda name, values: _oracle_stub_function(name, values),
)
_register(
    "MAKE_REF RATIO_TO_REPORT",
    ORACLE_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: None,
)
_register(
    "DEREF DEPTH DUMP EXISTSNODE ITERATION_NUMBER LNNVL NANVL BFILENAME",
    ORACLE_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: _platform_function(name, values),
)
_register(
    "CON_DBID_TO_ID CON_GUID_TO_ID CON_NAME_TO_ID CON_UID_TO_ID FROM_TZ "
    "VALIDATE_CONVERSION NEW_TIME NUMTODSINTERVAL NUMTOYMINTERVAL ORA_HASH "
    "RAWTONHEX REFTOHEX ROWIDTOCHAR ROWTONCHAR SESSIONTIMEZONE "
    "STANDARD_HASH TZ_OFFSET",
    ORACLE_PROVIDERS,
    lambda name, values: _platform_function(name, values),
)
_register(
    "ASCIISTR BIN_TO_NUM BITAND BITOR BITXOR BITNOT BITANDNOT CHARTOROWID "
    "COMPOSE DECOMPOSE DBTIMEZONE EMPTY_BLOB EMPTY_CLOB EMPTY_DBCLOB EMPTY_NCLOB",
    ORACLE_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: _oracle_db2_core_function(name, values),
)
_register(
    "BENCHMARK FIELD FIND_IN_SET FROM_BASE64 TO_BASE64 STRCMP UUID_TO_BIN "
    "BIN_TO_UUID WEIGHT_STRING",
    MYSQL_PROVIDERS,
    lambda name, values: _mysql_extra_function(name, values),
)
_register(
    "LENGTHB DECODE_ORACLE NATURAL_SORT_KEY SFORMAT KDF TRIM_ORACLE CRC32C "
    "COLUMN_CREATE COLUMN_ADD COLUMN_DELETE COLUMN_EXISTS COLUMN_CHECK "
    "COLUMN_JSON COLUMN_LIST COLUMN_GET VECTOR VEC_FROMTEXT VEC_TOTEXT "
    "VEC_DISTANCE VEC_DISTANCE_EUCLIDEAN VEC_DISTANCE_COSINE "
    "WSREP_LAST_SEEN_GTID WSREP_LAST_WRITTEN_GTID WSREP_SYNC_WAIT_UPTO_GTID",
    frozenset({"mariadb"}),
    lambda name, values: _mariadb_special_function(name, values),
)
_register(
    "JSON_COMPACT JSON_PRETTY JSON_DETAILED JSON_LOOSE JSON_NORMALIZE "
    "JSON_EQUALS JSON_EXISTS JSON_SCHEMA_VALID JSON_ARRAY_INTERSECT "
    "JSON_OBJECT_FILTER_KEYS JSON_OBJECT_TO_ARRAY JSON_KEY_VALUE",
    frozenset({"mariadb"}),
    lambda name, values: _mariadb_json_function(name, values),
)
_register(
    "TO_JSON TO_JSONB ROW_TO_JSON JSON_SCALAR JSON_SERIALIZE JSON_TYPEOF "
    "JSONB_TYPEOF JSON_ARRAY_LENGTH JSONB_ARRAY_LENGTH JSON_BUILD_ARRAY "
    "JSONB_BUILD_ARRAY JSON_BUILD_OBJECT JSONB_BUILD_OBJECT JSON_EXTRACT_PATH "
    "JSONB_EXTRACT_PATH JSON_EXTRACT_PATH_TEXT JSONB_EXTRACT_PATH_TEXT "
    "JSON_STRIP_NULLS JSONB_STRIP_NULLS JSONB_OBJECT JSONB_SET JSONB_SET_LAX "
    "JSONB_INSERT JSONB_PRETTY JSONB_PATH_EXISTS JSONB_PATH_QUERY_ARRAY",
    POSTGRES_PROVIDERS,
    lambda name, values: _postgres_json_function(name, values),
)
_register(
    "JSON_MODIFY",
    SQLSERVER_PROVIDERS,
    lambda name, values: _postgres_json_function(name, values),
)
_register(
    "CBRT RANDOM GEN_RANDOM_UUID",
    POSTGRES_PROVIDERS,
    lambda name, values: _postgres_extra_function(name, values),
)
_register(
    "REGEXP_LIKE REGEXP_REPLACE REGEXP_SUBSTR REGEXP_INSTR REGEXP_COUNT",
    MYSQL_PROVIDERS | ORACLE_PROVIDERS | DB2_PROVIDERS | POSTGRES_PROVIDERS,
    lambda name, values: _regex_and_misc_function(name, values),
)
_register(
    "REGEXP_MATCH",
    POSTGRES_PROVIDERS,
    lambda name, values: _regex_and_misc_function(name, values),
)
_register(
    "RANDOM_BYTES QUOTE SLEEP",
    MYSQL_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: _regex_and_misc_function(name, values),
)
_register(
    "NAME_CONST",
    MYSQL_PROVIDERS,
    lambda name, values: _regex_and_misc_function(name, values),
)
_register(
    "RANDOMBLOB",
    frozenset({"sqlite"}),
    lambda name, values: _regex_and_misc_function(name, values),
)
_register("FORMAT", ALL_PROVIDERS, lambda name, values: _printf(values))
_register(
    "FORMAT_BYTES FORMAT_PICO_TIME",
    MYSQL_PROVIDERS,
    lambda name, values: _format_bytes(values)
    if name == "FORMAT_BYTES"
    else _format_pico_time(values),
)
_register(
    "ISJSON JSON_PRETTY JSON_QUOTE JSON_UNQUOTE JSON_KEYS JSON_CONTAINS JSON_CONTAINS_PATH "
    "JSON_SET JSON_REMOVE JSON_SEARCH",
    ALL_PROVIDERS,
    lambda name, values: _json_function(name, values),
)
_register(
    "JSON_INSERT JSON_REPLACE JSON_APPEND JSON_ARRAY_APPEND JSON_ARRAY_INSERT "
    "JSON_MERGE JSON_MERGE_PRESERVE JSON_MERGE_PATCH JSON_DEPTH JSON_OVERLAPS "
    "JSON_STORAGE_SIZE",
    MYSQL_PROVIDERS,
    lambda name, values: _json_function(name, values),
)
_register(
    "JSONB_EXTRACT",
    POSTGRES_PROVIDERS,
    lambda name, values: _json_function(name, values),
)
_register(
    "JSON_DATAGUIDE JSON_TRANSFORM",
    ORACLE_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: _json_function(name, values),
)
_register(
    "BIGINT DECIMAL DOUBLE FLOAT INT INTEGER REAL SMALLINT VARCHAR BPCHAR "
    "DBCLOB GRAPHIC VARGRAPHIC DOUBLE_PRECISION FLOAT4 FLOAT8",
    DB2_PROVIDERS,
    lambda name, values: _db2_conversion_function(name, values),
)
_register(
    "VALUE",
    DB2_PROVIDERS,
    lambda name, values: next(
        (value for value in values if value is not None), None
    ),
)
_register(
    "REGEXP_SPLIT_TO_ARRAY STRING_TO_ARRAY",
    POSTGRES_PROVIDERS,
    lambda name, values: _regex_and_misc_function(name, values),
)
_register(
    "HEX UNHEX BIT_COUNT CRC32 COMPRESS UNCOMPRESS UNCOMPRESSED_LENGTH",
    MYSQL_PROVIDERS,
    lambda name, values: _binary_function(name, values),
)
_register("TO_HEX", POSTGRES_PROVIDERS, lambda name, values: _binary_function(name, values))
_register("COMPRESS", SQLSERVER_PROVIDERS, lambda name, values: _binary_function(name, values))
_register(
    "UUID UUID_SHORT IS_UUID INET_ATON INET_NTOA INET6_ATON INET6_NTOA "
    "IS_IPV4 IS_IPV6 IS_IPV4_COMPAT IS_IPV4_MAPPED",
    MYSQL_PROVIDERS,
    lambda name, values: _uuid_network_function(name, values),
)
_register(
    "AES_ENCRYPT AES_DECRYPT DES_ENCRYPT DES_DECRYPT ENCODE DECODE ENCRYPT",
    MYSQL_PROVIDERS,
    lambda name, values: _crypto_function(name, values),
)
_register(
    "CHAR_TO_UUID UUID_TO_CHAR GEN_UUID",
    FIREBIRD_PROVIDERS,
    lambda name, values: _uuid_network_function(name, values),
)
_register(
    "MAXVALUE MINVALUE ASCII_CHAR ASCII_VAL UNICODE_CHAR UNICODE_VAL "
    "BIN_AND BIN_OR BIN_XOR BIN_NOT BIN_SHL BIN_SHR "
    "HEX_ENCODE HEX_DECODE BASE64_ENCODE BASE64_DECODE HASH CRYPT_HASH",
    FIREBIRD_PROVIDERS | AUTO_PROVIDERS,
    lambda name, values: _firebird_scalar_function(name, values),
)
_register(
    "DECODE",
    FIREBIRD_PROVIDERS | POSTGRES_PROVIDERS | ORACLE_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: _crypto_function(name, values),
)
_register(
    "HEX UNHEX",
    FIREBIRD_PROVIDERS,
    lambda name, values: _binary_function(name, values),
)
_register(
    "ARRAY ARRAY_LENGTH ARRAY_UPPER ARRAY_LOWER ARRAY_DIMS ARRAY_NDIMS ARRAY_POSITION "
    "ARRAY_POSITIONS ARRAY_TO_STRING ARRAY_TO_JSON ARRAY_APPEND ARRAY_PREPEND ARRAY_CAT "
    "ARRAY_REMOVE ARRAY_REPLACE",
    POSTGRES_PROVIDERS,
    lambda name, values: _array_function(name, values),
)
_register(
    "CARDINALITY",
    POSTGRES_PROVIDERS | DB2_PROVIDERS | ORACLE_PROVIDERS,
    lambda name, values: _array_function(name, values),
)
_register(
    "EXTRACTVALUE UPDATEXML",
    MYSQL_PROVIDERS,
    lambda name, values: _mysql_xml_function(name, values),
)
_register(
    " ".join(sorted(_XML_FUNCTIONS)),
    ORACLE_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: _xml_function(name, values),
)
_register("DATE TIME TIMESTAMP DATETIME", ALL_PROVIDERS, lambda name, values: _temporal_function(name, values))
_register(
    "DAYNAME MONTHNAME DAYOFMONTH DAYOFWEEK DAYOFMONTH DAYOFYEAR WEEKDAY WEEK WEEKOFYEAR YEARWEEK QUARTER "
    "DAYOFWEEK_ISO WEEK_ISO MICROSECOND MIDNIGHT_SECONDS MAKEDATE MAKETIME TO_DAYS TO_SECONDS "
    "UNIX_TIMESTAMP SEC_TO_TIME TIME_TO_SEC ADDTIME SUBTIME TIME_FORMAT PERIOD_ADD PERIOD_DIFF",
    MYSQL_PROVIDERS,
    lambda name, values: _temporal_function(name, values),
)
_register(
    "DAYNAME MONTHNAME DAYOFMONTH DAYOFWEEK DAYOFYEAR WEEK QUARTER ADD_DAYS ADD_HOURS ADD_MINUTES "
    "ADD_SECONDS ADD_MONTHS ADD_YEARS DAYOFWEEK_ISO WEEK_ISO",
    DB2_PROVIDERS,
    lambda name, values: _temporal_function(name, values),
)
_register("LAST_DAY", MYSQL_PROVIDERS | ORACLE_PROVIDERS | DB2_PROVIDERS, lambda name, values: _temporal_function(name, values))
_register("NEXT_DAY MONTHS_BETWEEN ADD_MONTHS", ORACLE_PROVIDERS | DB2_PROVIDERS, lambda name, values: _temporal_function(name, values))
_register("MIDNIGHT_SECONDS", MYSQL_PROVIDERS | DB2_PROVIDERS, lambda name, values: _temporal_function(name, values))
_register("DATEDIFF DATEDIFF_BIG", MYSQL_PROVIDERS | SQLSERVER_PROVIDERS, lambda name, values: _temporal_function(name, values))
_register(
    "DATE_FORMAT STR_TO_DATE FROM_UNIXTIME FROM_DAYS CONVERT_TZ",
    MYSQL_PROVIDERS,
    lambda name, values: _temporal_function(name, values),
)
_register_raw(
    "GET_FORMAT",
    MYSQL_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_get_format(
        arguments, evaluate_arg, provider
    ),
)
_register("TO_CHAR", POSTGRES_PROVIDERS | ORACLE_PROVIDERS | DB2_PROVIDERS, lambda name, values: _temporal_function(name, values))
_register(
    "TO_DATE TO_TIMESTAMP TO_NUMBER",
    POSTGRES_PROVIDERS | ORACLE_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: _temporal_function(name, values),
)
_register(
    "TO_TIMESTAMP_TZ",
    ORACLE_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: _temporal_function(name, values),
)
_register(
    "DEC",
    ORACLE_PROVIDERS | DB2_PROVIDERS,
    lambda name, values: _temporal_function(name, values),
)
_register(
    "TO_APPROX_COUNT_DISTINCT TO_APPROX_PERCENTILE",
    ORACLE_PROVIDERS,
    lambda name, values: None,
)
_register("ADDDATE DATE_ADD SUBDATE DATE_SUB", MYSQL_PROVIDERS | AUTO_PROVIDERS, lambda name, values: _temporal_function(name, values))
_register(
    "DATEFROMPARTS TIMEFROMPARTS DATETIMEFROMPARTS SMALLDATETIMEFROMPARTS DATETIME2FROMPARTS",
    SQLSERVER_PROVIDERS,
    lambda name, values: _temporal_function(name, values),
)


def _unit_text(arguments: tuple[object, ...], index: int, evaluate_arg) -> str:
    argument = arguments[index]
    if isinstance(argument, ast.ColumnRef):
        return argument.name
    if isinstance(argument, ast.Literal):
        return _text(argument.value)
    return _text(evaluate_arg(index))


def _raw_date_add(arguments, evaluate_arg, provider, subtract: bool = False):
    if len(arguments) < 3:
        raise errors.ProgrammingError("DATEADD requires unit, amount and date")
    moment = _as_datetime(evaluate_arg(2))
    if moment is None:
        return None
    amount = _number(evaluate_arg(1))
    if subtract:
        amount = -float(amount)
    unit = _unit_text(arguments, 0, evaluate_arg)
    if provider in DB2_PROVIDERS and unit.isdigit():
        unit = _DB2_TIMESTAMPDIFF_CODES.get(int(unit), unit)
    return _apply_delta(moment, unit, amount)


def _raw_date_diff(arguments, evaluate_arg, provider):
    start = _as_datetime(evaluate_arg(1))
    end = _as_datetime(evaluate_arg(2))
    if start is None or end is None:
        return None
    unit = _unit_text(arguments, 0, evaluate_arg)
    if provider in DB2_PROVIDERS and unit.isdigit():
        unit = _DB2_TIMESTAMPDIFF_CODES.get(int(unit), unit)
    return _difference(start, end, unit)


_DB2_TIMESTAMPDIFF_CODES = {
    1: "YEAR",
    2: "QUARTER",
    4: "MONTH",
    8: "WEEK",
    16: "DAY",
    32: "HOUR",
    64: "MINUTE",
    128: "SECOND",
    256: "MICROSECOND",
}


def _raw_date_part(arguments, evaluate_arg, provider):
    return _date_part(evaluate_arg(1), _unit_text(arguments, 0, evaluate_arg))


def _raw_date_name(arguments, evaluate_arg, provider):
    key = _unit_text(arguments, 0, evaluate_arg).upper()
    if key in {"TZ", "TZOFFSET"}:
        minutes = _timezone_offset_minutes(evaluate_arg(1))
        return None if minutes is None else _format_offset(timedelta(minutes=minutes))
    moment = _as_datetime(evaluate_arg(1))
    if moment is None:
        return None
    if key in {"YEAR", "YY", "YYYY"}:
        return moment.strftime("%Y")
    if key in {"MONTH", "MM", "M"}:
        return moment.strftime("%B")
    if key in {"DAY", "DD", "D"}:
        return str(moment.day)
    if key in {"WEEKDAY", "DW", "W"}:
        return moment.strftime("%A")
    value = _date_part(moment, key)
    return None if value is None else str(value)


def _raw_get_format(arguments, evaluate_arg, provider):
    if len(arguments) < 2:
        return None
    kind = _unit_text(arguments, 0, evaluate_arg).upper()
    style = _unit_text(arguments, 1, evaluate_arg).upper()
    options = {
        "DATE": {
            "USA": "%m.%d.%Y",
            "JIS": "%Y-%m-%d",
            "ISO": "%Y-%m-%d",
            "EUR": "%d.%m.%Y",
            "INTERNAL": "%Y%m%d",
        },
        "TIME": {
            "USA": "%h:%i:%s %p",
            "JIS": "%H:%i:%s",
            "ISO": "%H:%i:%s",
            "EUR": "%H.%i.%s",
            "INTERNAL": "%H%i%s",
        },
        "DATETIME": {
            "USA": "%m.%d.%Y %h:%i:%s %p",
            "JIS": "%Y-%m-%d %H:%i:%s",
            "ISO": "%Y-%m-%d %H:%i:%s",
            "EUR": "%d.%m.%Y %H.%i.%s",
            "INTERNAL": "%Y%m%d%H%i%s",
        },
        "TIMESTAMP": {
            "USA": "%m.%d.%Y %h:%i:%s %p",
            "JIS": "%Y-%m-%d %H:%i:%s",
            "ISO": "%Y-%m-%d %H:%i:%s",
            "EUR": "%d.%m.%Y %H.%i.%s",
            "INTERNAL": "%Y%m%d%H%i%s",
        },
    }
    return options.get(kind, {}).get(style)


def _raw_date_trunc(arguments, evaluate_arg, provider):
    moment = _as_datetime(evaluate_arg(1))
    if moment is None:
        return None
    key = _unit_text(arguments, 0, evaluate_arg).upper().replace("SQL_TSI_", "")
    if key in {"YEAR", "YY", "YYYY"}:
        return moment.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    if key in {"QUARTER", "QQ", "Q"}:
        month = ((moment.month - 1) // 3) * 3 + 1
        return moment.replace(month=month, day=1, hour=0, minute=0, second=0, microsecond=0)
    if key in {"MONTH", "MM", "M"}:
        return moment.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if key in {"WEEK", "WK", "WW"}:
        return (moment - timedelta(days=moment.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    if key in {"DAY", "DD", "D"}:
        return moment.replace(hour=0, minute=0, second=0, microsecond=0)
    if key in {"HOUR", "HH"}:
        return moment.replace(minute=0, second=0, microsecond=0)
    if key in {"MINUTE", "MI", "N"}:
        return moment.replace(second=0, microsecond=0)
    if key in {"SECOND", "SS", "S"}:
        return moment.replace(microsecond=0)
    return moment


_register_raw(
    "DATEADD",
    MYSQL_PROVIDERS | SQLSERVER_PROVIDERS | FIREBIRD_PROVIDERS | AUTO_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_date_add(arguments, evaluate_arg, provider),
)
_register_raw(
    "TIMESTAMPADD",
    MYSQL_PROVIDERS | DB2_PROVIDERS | AUTO_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_date_add(arguments, evaluate_arg, provider),
)
_register_raw(
    "DATEDIFF DATEDIFF_BIG",
    MYSQL_PROVIDERS | SQLSERVER_PROVIDERS | AUTO_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_date_diff(arguments, evaluate_arg, provider),
)
_register_raw(
    "TIMESTAMPDIFF",
    MYSQL_PROVIDERS | DB2_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_date_diff(arguments, evaluate_arg, provider),
)
_register_raw(
    "DATEPART",
    SQLSERVER_PROVIDERS | DB2_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_date_part(arguments, evaluate_arg, provider),
)
_register_raw(
    "DATE_PART",
    POSTGRES_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_date_part(arguments, evaluate_arg, provider),
)
_register_raw(
    "DATETRUNC",
    SQLSERVER_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_date_trunc(arguments, evaluate_arg, provider),
)
_register_raw(
    "DATENAME",
    SQLSERVER_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_date_name(arguments, evaluate_arg, provider),
)
_register_raw(
    "DATE_TRUNC",
    POSTGRES_PROVIDERS | DB2_PROVIDERS,
    lambda arguments, evaluate_arg, provider: _raw_date_trunc(arguments, evaluate_arg, provider),
)


def evaluate(
    name: str,
    values: tuple[object, ...],
    provider: str,
    version: tuple[int, ...] = (),
) -> object:
    """Evaluate a provider function with already-evaluated arguments."""

    key = name.upper()
    if provider not in _SUPPORT.get(key, frozenset()):
        return NOT_HANDLED
    if key in {"EXTRACTVALUE", "UPDATEXML"} and provider in MYSQL_PROVIDERS:
        return _mysql_xml_function(key, values)
    if (
        provider == "mysql"
        and key in {"DES_ENCRYPT", "DES_DECRYPT", "ENCODE", "DECODE", "ENCRYPT"}
        and version
        and version[0] >= 8
    ):
        raise errors.NotSupportedError(
            f"Function {key} is not supported by MySQL 8.0 and later",
            provider=provider,
        )
    handler = _HANDLERS.get(key)
    if handler is None:
        return NOT_HANDLED
    if (
        key == "TO_CHAR"
        and provider in POSTGRES_PROVIDERS
        and values
        and isinstance(values[0], (int, float, Decimal))
        and not isinstance(values[0], bool)
        and len(values) > 1
        and values[1] is not None
    ):
        return _format_number(values[0], _text(values[1]), leading_space=True)
    if key == "TO_NUMBER" and provider in POSTGRES_PROVIDERS:
        return _to_number(values[:1])
    if key == "FORMAT":
        if provider in MYSQL_PROVIDERS:
            return _format_numeric(values)
        if provider in SQLSERVER_PROVIDERS:
            return _sqlserver_format(values)
        return _printf(values)
    if key == "LOG" and provider in SQLSERVER_PROVIDERS and len(values) >= 2:
        return _numeric_function("LOG", (values[1], values[0]))
    if key == "LOG" and provider in POSTGRES_PROVIDERS and len(values) == 1:
        return _numeric_function("LOG10", values)
    if key == "CHAR" and provider in DB2_PROVIDERS and len(values) == 1:
        return None if values[0] is None else _text(values[0])
    if key == "DECODE" and provider in ORACLE_PROVIDERS | DB2_PROVIDERS:
        return _conditional_decode(values)
    if key == "COLLATION":
        if not values or values[0] is None:
            return None
        return "utf8mb4_general_ci" if provider in MYSQL_PROVIDERS else "BINARY"
    if key == "COMPRESS" and provider in SQLSERVER_PROVIDERS:
        return _platform_function("COMPRESS", values)
    if key == "RAND" and values and values[0] is not None:
        try:
            seed = int(_number(values[0]))
        except (TypeError, ValueError):
            return None
        if provider in SQLSERVER_PROVIDERS:
            return _sqlserver_rand(seed)
        return _DotNetRandom(seed).next_double()
    if key in _REGEX_FUNCTIONS:
        return _evaluate_regex(key, values, provider)
    return handler(key, values)  # type: ignore[operator]


def evaluate_raw(
    name: str,
    arguments: tuple[object, ...],
    provider: str,
    evaluate_arg,
) -> object:
    """Evaluate functions whose first argument is a bare temporal unit."""

    key = name.upper()
    if provider not in _SUPPORT.get(key, frozenset()):
        return NOT_HANDLED
    handler = _RAW_HANDLERS.get(key)
    if handler is None:
        return NOT_HANDLED
    if key in {"DATEDIFF", "DATEDIFF_BIG"} and len(arguments) != 3:
        return NOT_HANDLED
    return handler(arguments, evaluate_arg, provider)  # type: ignore[operator]


def supported_functions(provider: str) -> frozenset[str]:
    """Return the function names available to a provider profile."""

    return frozenset(name for name, providers in _SUPPORT.items() if provider in providers)


__all__ = [
    "NOT_HANDLED",
    "ALL_PROVIDERS",
    "IntervalValue",
    "evaluate",
    "evaluate_raw",
    "supported_functions",
]
