"""Operation metadata shared by DB-API interception callbacks."""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Callable

from ..metrics import PerformanceSnapshot


class EventKind(StrEnum):
    CONNECTION_OPENING = "connection_opening"
    CONNECTION_OPENED = "connection_opened"
    CONNECTION_CLOSING = "connection_closing"
    CONNECTION_CLOSED = "connection_closed"
    COMMAND_CREATED = "command_created"
    COMMAND_EXECUTING = "command_executing"
    COMMAND_EXECUTED = "command_executed"
    COMMAND_FAILED = "command_failed"
    TRANSACTION_STARTING = "transaction_starting"
    TRANSACTION_STARTED = "transaction_started"
    TRANSACTION_EXECUTING = "transaction_executing"
    TRANSACTION_EXECUTED = "transaction_executed"
    TRANSACTION_FAILED = "transaction_failed"


@dataclass
class CommandContext:
    """SQL and bindings that a command-executing callback can change.

    For an explicit batch, parameters is the iterable of BatchCommand objects.
    For executemany, it is the iterable of parameter sets.
    """

    sql: str | None
    parameters: object = field(repr=False)


@dataclass(frozen=True)
class InterceptionEvent:
    """Describe one stage of a connection, command or transaction operation."""

    kind: EventKind
    provider: str
    connection_id: str
    operation_id: int
    operation: str
    timestamp_utc: datetime = field(default_factory=lambda: datetime.now(UTC))
    sql: str | None = None
    isolation_level: str | None = None
    elapsed_ms: float | None = None
    rowcount: int | None = None
    exception: Exception | None = field(default=None, repr=False)
    command: CommandContext | None = field(default=None, repr=False, compare=False)
    performance_metrics: PerformanceSnapshot | None = None
    performance_metrics_delta: PerformanceSnapshot | None = None


Interceptor = Callable[[InterceptionEvent], None]
