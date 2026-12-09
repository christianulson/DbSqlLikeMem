"""Minimal pure-Python DES implementation for MySQL DES_ENCRYPT/DES_DECRYPT.

The engine intentionally has no native/cryptographic dependency. This module
implements the standard 64-bit DES permutation, key schedule and S-boxes, and
uses ECB with PKCS#7 padding, matching System.Security.Cryptography.DES in the
C# mock.
"""

from __future__ import annotations


_IP = (
    58, 50, 42, 34, 26, 18, 10, 2, 60, 52, 44, 36, 28, 20, 12, 4,
    62, 54, 46, 38, 30, 22, 14, 6, 64, 56, 48, 40, 32, 24, 16, 8,
    57, 49, 41, 33, 25, 17, 9, 1, 59, 51, 43, 35, 27, 19, 11, 3,
    61, 53, 45, 37, 29, 21, 13, 5, 63, 55, 47, 39, 31, 23, 15, 7,
)
_IP_INV = (
    40, 8, 48, 16, 56, 24, 64, 32, 39, 7, 47, 15, 55, 23, 63, 31,
    38, 6, 46, 14, 54, 22, 62, 30, 37, 5, 45, 13, 53, 21, 61, 29,
    36, 4, 44, 12, 52, 20, 60, 28, 35, 3, 43, 11, 51, 19, 59, 27,
    34, 2, 42, 10, 50, 18, 58, 26, 33, 1, 41, 9, 49, 17, 57, 25,
)
_E = (
    32, 1, 2, 3, 4, 5, 4, 5, 6, 7, 8, 9, 8, 9, 10, 11, 12, 13,
    12, 13, 14, 15, 16, 17, 16, 17, 18, 19, 20, 21, 20, 21, 22, 23,
    24, 25, 24, 25, 26, 27, 28, 29, 28, 29, 30, 31, 32, 1,
)
_P = (
    16, 7, 20, 21, 29, 12, 28, 17, 1, 15, 23, 26, 5, 18, 31, 10,
    2, 8, 24, 14, 32, 27, 3, 9, 19, 13, 30, 6, 22, 11, 4, 25,
)
_PC1 = (
    57, 49, 41, 33, 25, 17, 9, 1, 58, 50, 42, 34, 26, 18, 10, 2,
    59, 51, 43, 35, 27, 19, 11, 3, 60, 52, 44, 36, 63, 55, 47, 39,
    31, 23, 15, 7, 62, 54, 46, 38, 30, 22, 14, 6, 61, 53, 45, 37,
    29, 21, 13, 5, 28, 20, 12, 4,
)
_PC2 = (
    14, 17, 11, 24, 1, 5, 3, 28, 15, 6, 21, 10, 23, 19, 12, 4,
    26, 8, 16, 7, 27, 20, 13, 2, 41, 52, 31, 37, 47, 55, 30, 40,
    51, 45, 33, 48, 44, 49, 39, 56, 34, 53, 46, 42, 50, 36, 29, 32,
)
_SHIFTS = (1, 1, 2, 2, 2, 2, 2, 2, 1, 2, 2, 2, 2, 2, 2, 1)
_S_BOXES = (
    (
        (14, 4, 13, 1, 2, 15, 11, 8, 3, 10, 6, 12, 5, 9, 0, 7),
        (0, 15, 7, 4, 14, 2, 13, 1, 10, 6, 12, 11, 9, 5, 3, 8),
        (4, 1, 14, 8, 13, 6, 2, 11, 15, 12, 9, 7, 3, 10, 5, 0),
        (15, 12, 8, 2, 4, 9, 1, 7, 5, 11, 3, 14, 10, 0, 6, 13),
    ),
    (
        (15, 1, 8, 14, 6, 11, 3, 4, 9, 7, 2, 13, 12, 0, 5, 10),
        (3, 13, 4, 7, 15, 2, 8, 14, 12, 0, 1, 10, 6, 9, 11, 5),
        (0, 14, 7, 11, 10, 4, 13, 1, 5, 8, 12, 6, 9, 3, 2, 15),
        (13, 8, 10, 1, 3, 15, 4, 2, 11, 6, 7, 12, 0, 5, 14, 9),
    ),
    (
        (10, 0, 9, 14, 6, 3, 15, 5, 1, 13, 12, 7, 11, 4, 2, 8),
        (13, 7, 0, 9, 3, 4, 6, 10, 2, 8, 5, 14, 12, 11, 15, 1),
        (13, 6, 4, 9, 8, 15, 3, 0, 11, 1, 2, 12, 5, 10, 14, 7),
        (1, 10, 13, 0, 6, 9, 8, 7, 4, 15, 14, 3, 11, 5, 2, 12),
    ),
    (
        (7, 13, 14, 3, 0, 6, 9, 10, 1, 2, 8, 5, 11, 12, 4, 15),
        (13, 8, 11, 5, 6, 15, 0, 3, 4, 7, 2, 12, 1, 10, 14, 9),
        (10, 6, 9, 0, 12, 11, 7, 13, 15, 1, 3, 14, 5, 2, 8, 4),
        (3, 15, 0, 6, 10, 1, 13, 8, 9, 4, 5, 11, 12, 7, 2, 14),
    ),
    (
        (2, 12, 4, 1, 7, 10, 11, 6, 8, 5, 3, 15, 13, 0, 14, 9),
        (14, 11, 2, 12, 4, 7, 13, 1, 5, 0, 15, 10, 3, 9, 8, 6),
        (4, 2, 1, 11, 10, 13, 7, 8, 15, 9, 12, 5, 6, 3, 0, 14),
        (11, 8, 12, 7, 1, 14, 2, 13, 6, 15, 0, 9, 10, 4, 5, 3),
    ),
    (
        (12, 1, 10, 15, 9, 2, 6, 8, 0, 13, 3, 4, 14, 7, 5, 11),
        (10, 15, 4, 2, 7, 12, 9, 5, 6, 1, 13, 14, 0, 11, 3, 8),
        (9, 14, 15, 5, 2, 8, 12, 3, 7, 0, 4, 10, 1, 13, 11, 6),
        (4, 3, 2, 12, 9, 5, 15, 10, 11, 14, 1, 7, 6, 0, 8, 13),
    ),
    (
        (4, 11, 2, 14, 15, 0, 8, 13, 3, 12, 9, 7, 5, 10, 6, 1),
        (13, 0, 11, 7, 4, 9, 1, 10, 14, 3, 5, 12, 2, 15, 8, 6),
        (1, 4, 11, 13, 12, 3, 7, 14, 10, 15, 6, 8, 0, 5, 9, 2),
        (6, 11, 13, 8, 1, 4, 10, 7, 9, 5, 0, 15, 14, 2, 3, 12),
    ),
    (
        (13, 2, 8, 4, 6, 15, 11, 1, 10, 9, 3, 14, 5, 0, 12, 7),
        (1, 15, 13, 8, 10, 3, 7, 4, 12, 5, 6, 11, 0, 14, 9, 2),
        (7, 11, 4, 1, 9, 12, 14, 2, 0, 6, 10, 13, 15, 3, 5, 8),
        (2, 1, 14, 7, 4, 10, 8, 13, 15, 12, 9, 0, 3, 5, 6, 11),
    ),
)


def _bits(data: bytes) -> str:
    return "".join(f"{byte:08b}" for byte in data)


def _permute(bits: str, table: tuple[int, ...]) -> str:
    return "".join(bits[index - 1] for index in table)


def _xor(left: str, right: str) -> str:
    return "".join("1" if a != b else "0" for a, b in zip(left, right))


def _subkeys(key: bytes) -> tuple[str, ...]:
    if len(key) != 8:
        raise ValueError("DES keys must contain exactly 8 bytes")
    bits = _permute(_bits(key), _PC1)
    left, right = bits[:28], bits[28:]
    keys: list[str] = []
    for shift in _SHIFTS:
        left = left[shift:] + left[:shift]
        right = right[shift:] + right[:shift]
        keys.append(_permute(left + right, _PC2))
    return tuple(keys)


def _crypt_block(block: bytes, keys: tuple[str, ...]) -> bytes:
    bits = _permute(_bits(block), _IP)
    left, right = bits[:32], bits[32:]
    for key in keys:
        expanded = _permute(right, _E)
        mixed = _xor(expanded, key)
        substituted = ""
        for index in range(8):
            chunk = mixed[index * 6 : (index + 1) * 6]
            row = int(chunk[0] + chunk[5], 2)
            column = int(chunk[1:5], 2)
            substituted += f"{_S_BOXES[index][row][column]:04b}"
        function = _permute(substituted, _P)
        left, right = right, _xor(left, function)
    return int(_permute(right + left, _IP_INV), 2).to_bytes(8, "big")


def _pad(data: bytes) -> bytes:
    amount = 8 - len(data) % 8
    return data + bytes([amount]) * amount


def _unpad(data: bytes) -> bytes:
    if not data or len(data) % 8:
        raise ValueError("Invalid DES padding")
    amount = data[-1]
    if amount < 1 or amount > 8 or data[-amount:] != bytes([amount]) * amount:
        raise ValueError("Invalid DES padding")
    return data[:-amount]


def encrypt_block(block: bytes, key: bytes) -> bytes:
    """Encrypt one 8-byte block with raw DES (no padding)."""

    if len(block) != 8:
        raise ValueError("DES blocks must contain exactly 8 bytes")
    return _crypt_block(block, _subkeys(key))


def decrypt_block(block: bytes, key: bytes) -> bytes:
    """Decrypt one 8-byte block with raw DES (no padding)."""

    if len(block) != 8:
        raise ValueError("DES blocks must contain exactly 8 bytes")
    return _crypt_block(block, tuple(reversed(_subkeys(key))))


def encrypt_ecb(data: bytes, key: bytes) -> bytes:
    """Encrypt bytes with DES/ECB/PKCS#7."""

    keys = _subkeys(key)
    padded = _pad(data)
    return b"".join(
        _crypt_block(padded[index : index + 8], keys)
        for index in range(0, len(padded), 8)
    )


def decrypt_ecb(data: bytes, key: bytes) -> bytes:
    """Decrypt DES/ECB/PKCS#7 bytes and remove the padding."""

    keys = tuple(reversed(_subkeys(key)))
    if not data or len(data) % 8:
        raise ValueError("Invalid DES ciphertext length")
    plain = b"".join(
        _crypt_block(data[index : index + 8], keys)
        for index in range(0, len(data), 8)
    )
    return _unpad(plain)


def known_vector() -> tuple[bytes, bytes, bytes]:
    """Return the standard DES test vector key, plaintext and ciphertext."""

    key = bytes.fromhex("133457799BBCDFF1")
    plaintext = bytes.fromhex("0123456789ABCDEF")
    ciphertext = bytes.fromhex("85E813540F0AB405")
    return key, plaintext, ciphertext


__all__ = [
    "decrypt_block",
    "decrypt_ecb",
    "encrypt_block",
    "encrypt_ecb",
    "known_vector",
]
