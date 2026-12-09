"""Infer a provider from dialect-specific syntax in a sample statement."""

import re

from .providers import get_provider
from ._sql import _mask
from .database import Connection, connect


_SIGNATURES = (
    ("mariadb", r"\b(?:INSERT|DELETE)\b.*\bRETURNING\b.*\b(?:VALUE|SEQUENCE)\b"),
    ("mysql", r"\b(?:ON\s+DUPLICATE\s+KEY|INSERT\s+IGNORE|LAST_INSERT_ID\s*\()"),
    ("postgresql", r"::[a-z]|\b(?:ILIKE|DISTINCT\s+ON|ON\s+CONFLICT|SERIAL|BIGSERIAL)\b"),
    ("sqlserver", r"\b(?:TOP\s*(?:\(|[0-9])|SCOPE_IDENTITY\s*\(|OUTPUT\s+(?:INSERTED|DELETED)\.)"),
    ("oracle", r"\bFROM\s+DUAL\b|\.(?:NEXTVAL|CURRVAL)\b|\b(?:NVL|SYSDATE)\b"),
    ("firebird", r"\bSELECT\s+(?:FIRST|SKIP)\s+\d+|\b(?:(?:GEN_ID|CRYPT_HASH)\s*\(|EXECUTE\s+BLOCK|FROM\s+RDB\$DATABASE\b)"),
    ("db2", r"\b(?:SYSIBM|SYSCAT)\s*\."),
    ("sqlite", r"\b(?:PRAGMA|SQLITE_MASTER|WITHOUT\s+ROWID)\b"),
)


def detect_provider(sql: str, *, default: str = "sqlite") -> str:
    """Return the detected provider or a caller-supplied default for ambiguous SQL."""
    clean_sql = _mask(sql)
    matches = [name for name, pattern in _SIGNATURES if re.search(pattern, clean_sql, re.IGNORECASE | re.DOTALL)]
    if len(matches) == 1:
        return matches[0]
    return get_provider(default).name


def auto_connect(
    sql: str, *, default: str = "sqlite", plan_history: int = 0, performance_metrics: bool = False,
) -> Connection:
    """Create a connection by inspecting a representative SQL statement."""
    return connect(
        detect_provider(sql, default=default), plan_history=plan_history, performance_metrics=performance_metrics,
    )
