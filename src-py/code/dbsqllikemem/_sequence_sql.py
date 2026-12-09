"""Recognize the sequence DDL subset implemented by the fixture registry."""

from dataclasses import dataclass
import re
import sqlite3

from ._sql import _FLAGS, _QUALIFIED, _mask
from .providers import Provider


_DDL = re.compile(r"\s*(CREATE|ALTER|DROP)\s+SEQUENCE\b", _FLAGS)
_NAME = re.compile(rf"\s+({_QUALIFIED})(?=\s|;|$)", _FLAGS)
_CONDITION = re.compile(r"\s+IF\s+(NOT\s+)?EXISTS\b", _FLAGS)
_OPTION = re.compile(r"\s+(START\s+WITH|INCREMENT\s+BY|RESTART\s+WITH)\s+([+-]?\d+)(?=\s|;|$)", _FLAGS)
_END = re.compile(r"\s*;?\s*\Z")


@dataclass(frozen=True)
class SequenceDdl:
    action: str
    name: str
    start: int | None = None
    increment: int | None = None
    conditional: bool = False


def sequence_ddl(sql: str, provider: Provider, version: str) -> SequenceDdl | None:
    """Parse CREATE, ALTER RESTART, and DROP SEQUENCE for supported providers."""
    command = _DDL.match(_mask(sql))
    if command is None:
        return None
    action = command[1].upper()
    if not provider.supports_sequences(version):
        raise sqlite3.NotSupportedError(f"{provider.name} {version} does not support sequences")
    position = command.end()
    condition = _CONDITION.match(sql, position) if action in {"CREATE", "DROP"} else None
    if condition is not None:
        if bool(condition[1]) != (action == "CREATE"):
            raise sqlite3.ProgrammingError("Invalid sequence existence condition")
        position = condition.end()
    name = _NAME.match(sql, position)
    if name is None:
        raise sqlite3.ProgrammingError("Expected a sequence name")
    position = name.end()
    options = {}
    allowed = {"CREATE": {"START WITH", "INCREMENT BY"}, "ALTER": {"RESTART WITH", "INCREMENT BY"}, "DROP": set()}
    while not _END.match(sql, position):
        option = _OPTION.match(sql, position)
        if option is None:
            raise sqlite3.NotSupportedError(f"Unsupported sequence option near {sql[position:].strip()!r}")
        keyword = " ".join(option[1].upper().split())
        if keyword not in allowed[action] or keyword in options:
            raise sqlite3.ProgrammingError(f"Invalid {action} SEQUENCE option {keyword}")
        options[keyword] = int(option[2])
        position = option.end()
    if action == "ALTER" and not options:
        raise sqlite3.ProgrammingError("ALTER SEQUENCE requires RESTART WITH or INCREMENT BY")
    start = options.get("START WITH", options.get("RESTART WITH"))
    return SequenceDdl(action, name[1], start, options.get("INCREMENT BY"), condition is not None)
