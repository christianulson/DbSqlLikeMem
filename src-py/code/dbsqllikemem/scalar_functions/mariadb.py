"""MariaDB scalar functions registered by the MariaDb dialect in C#."""

import re

from .registry import ScalarFunctionRegistry


registration = ScalarFunctionRegistry()
_UINT32_MAX = (1 << 32) - 1
_CRC32C_POLYNOMIAL = 0x82F63B78
_INTEGER_TEXT = re.compile(r"[+-]?[0-9]+")
_MISSING = object()


def _crc32c_entry(crc: int) -> int:
    for _ in range(8):
        crc = (crc >> 1) ^ (_CRC32C_POLYNOMIAL if crc & 1 else 0)
    return crc


_CRC32C_TABLE = tuple(_crc32c_entry(index) for index in range(256))


def _payload(value) -> bytes:
    return value if isinstance(value, bytes) else str(value).encode("utf-8")


@registration.function("LENGTHB", "BIGINT", deterministic=True)
def lengthb(value) -> int | None:
    """Count bytes in binary values and in the UTF-8 form of text."""
    return None if value is None else len(_payload(value))


def _parse_seed(value) -> int:
    text = str(value).strip()
    if _INTEGER_TEXT.fullmatch(text) is None:
        return 0
    digits = text.lstrip("+-").lstrip("0") or "0"
    if len(digits) > 10:
        return 0
    numeric = int(digits)
    return numeric if not text.startswith("-") and numeric <= _UINT32_MAX else 0


@registration.function("CRC32C", "BIGINT", min_version=(10, 8), deterministic=True)
def crc32c(seed_or_payload, payload=_MISSING) -> int | None:
    """Compute a CRC-32C over one payload or continue from a supplied checksum."""
    if payload is _MISSING:
        seed, payload = 0, seed_or_payload
    else:
        seed = _parse_seed(seed_or_payload)

    if payload is None:
        return None
    crc = seed ^ _UINT32_MAX
    for byte in _payload(payload):
        crc = (crc >> 8) ^ _CRC32C_TABLE[(crc ^ byte) & 0xFF]
    return crc ^ _UINT32_MAX
