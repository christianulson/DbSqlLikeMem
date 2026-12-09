"""Transaction handles and provider-aware SQL transaction controls."""

from dataclasses import dataclass
from enum import StrEnum
import re
import sqlite3
from typing import TYPE_CHECKING

from ._sql import _FLAGS, _IDENTIFIER, strip_comments, unquote_identifier
from .providers import Provider

if TYPE_CHECKING:
    from .database import Connection


class IsolationLevel(StrEnum):
    """Identify the isolation level requested through the mock transaction API."""

    UNSPECIFIED = "unspecified"
    CHAOS = "chaos"
    READ_UNCOMMITTED = "read_uncommitted"
    READ_COMMITTED = "read_committed"
    REPEATABLE_READ = "repeatable_read"
    SERIALIZABLE = "serializable"
    SNAPSHOT = "snapshot"


class Transaction:
    """Own one explicit connection transaction and its named savepoints."""

    def __init__(self, connection: "Connection", isolation_level: IsolationLevel):
        self._connection = connection
        self._isolation_level = isolation_level

    @property
    def isolation_level(self) -> IsolationLevel:
        """Return the isolation level originally requested for this transaction."""
        return self._isolation_level

    @property
    def active(self) -> bool:
        """Return whether this handle still owns the active transaction."""
        return self._connection.in_transaction and self._connection._transaction is self

    def _require_active(self) -> None:
        if not self.active:
            raise sqlite3.ProgrammingError("Transaction has already ended")

    def commit(self) -> None:
        self._require_active()
        self._connection.commit()

    def rollback(self) -> None:
        self._require_active()
        self._connection.rollback()

    def savepoint(self, name: str) -> None:
        self._require_active()
        self._connection.savepoint(name)

    def rollback_to(self, name: str) -> None:
        self._require_active()
        self._connection.rollback_to(name)

    def release(self, name: str) -> None:
        self._require_active()
        self._connection.release(name)

    def close(self) -> None:
        """Roll back an unfinished transaction owned by this handle."""
        if self.active:
            self._connection.rollback()

    def __enter__(self) -> "Transaction":
        self._require_active()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()


_CONTROL = re.compile(r"\s*(?:BEGIN|START|COMMIT|END|ROLLBACK|SAVEPOINT|SAVE|RELEASE)\b", _FLAGS)
_BEGIN = re.compile(r"BEGIN(?:\s+(DEFERRED|IMMEDIATE|EXCLUSIVE))?(?:\s+TRANSACTION)?|START\s+TRANSACTION", _FLAGS)
_COMMIT = re.compile(r"COMMIT(?:\s+(?:TRANSACTION|WORK))?", _FLAGS)
_END = re.compile(r"END(?:\s+TRANSACTION)?", _FLAGS)
_ROLLBACK = re.compile(r"ROLLBACK(?:\s+(?:TRANSACTION|WORK))?", _FLAGS)
_SAVEPOINT = re.compile(rf"SAVEPOINT\s+({_IDENTIFIER})", _FLAGS)
_ROLLBACK_TO = re.compile(rf"ROLLBACK(?:\s+(?:TRANSACTION|WORK))?\s+TO\s+(?:SAVEPOINT\s+)?({_IDENTIFIER})", _FLAGS)
_RELEASE = re.compile(rf"RELEASE(\s+SAVEPOINT)?\s+({_IDENTIFIER})", _FLAGS)
_SAVE_TRANSACTION = re.compile(rf"SAVE\s+TRANSACTION\s+({_IDENTIFIER})", _FLAGS)
_ROLLBACK_TRANSACTION = re.compile(rf"ROLLBACK\s+TRANSACTION\s+({_IDENTIFIER})", _FLAGS)
_TRAN_ALIAS = re.compile(r"^(BEGIN|COMMIT|ROLLBACK|SAVE)\s+TRAN\b", _FLAGS)


@dataclass(frozen=True)
class TransactionCommand:
    operation: str
    argument: str = ""

    def execute(self, connection: "Connection") -> None:
        if self.operation == "begin":
            if not connection.in_transaction:
                connection.begin(self.argument)
        elif self.operation == "commit":
            connection.commit()
        elif self.operation == "rollback":
            connection.rollback()
        elif self.operation == "savepoint":
            connection.savepoint(self.argument)
        elif self.operation == "rollback_to":
            connection.rollback_to(self.argument)
        elif self.operation == "release":
            connection.release(self.argument)


def transaction_command(sql: str, provider: Provider) -> TransactionCommand | None:
    """Read one SQL transaction statement without evaluating unrecognized SQL."""
    if not _CONTROL.match(sql) and not sql.lstrip().startswith(("--", "/*", "#")):
        return None
    clean = strip_comments(sql, provider).strip().removesuffix(";").rstrip()
    if provider.dialect == "tsql":
        clean = _TRAN_ALIAS.sub(r"\1 TRANSACTION", clean)
    if begin := _BEGIN.fullmatch(clean):
        return TransactionCommand("begin", begin[1] or "DEFERRED")
    if _COMMIT.fullmatch(clean) or (provider.name == "sqlite" and _END.fullmatch(clean)):
        return TransactionCommand("commit")
    if _ROLLBACK.fullmatch(clean):
        return TransactionCommand("rollback")
    if release := _RELEASE.fullmatch(clean):
        if release[1] and provider.release_savepoint_sql_is_noop:
            return TransactionCommand("noop")
        return TransactionCommand("release", unquote_identifier(release[2]))

    save = _SAVEPOINT.fullmatch(clean)
    rollback = _ROLLBACK_TO.fullmatch(clean)
    if provider.dialect == "tsql":
        save = save or _SAVE_TRANSACTION.fullmatch(clean)
        rollback = rollback or _ROLLBACK_TRANSACTION.fullmatch(clean)
    if save:
        return TransactionCommand("savepoint", unquote_identifier(save[1]))
    if rollback:
        return TransactionCommand("rollback_to", unquote_identifier(rollback[1]))
    return None
