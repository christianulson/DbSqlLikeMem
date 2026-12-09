"""Native interception pipeline for connections, commands and transactions."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from itertools import count
import json
import logging
from threading import Lock
from time import perf_counter, sleep
from typing import TypeVar
from uuid import uuid4

from . import errors
from .metrics import PerformanceMetrics, PerformanceSnapshot


_T = TypeVar("_T")


class EventKind(StrEnum):
    """Identify one stage of a connection, command or transaction operation."""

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
    """SQL and bindings that a command callback can rewrite."""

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


_FAULT_STAGES = frozenset({
    EventKind.CONNECTION_OPENING,
    EventKind.COMMAND_EXECUTING,
    EventKind.TRANSACTION_STARTING,
    EventKind.TRANSACTION_EXECUTING,
})


class RecordingInterceptor:
    """Keep a thread-safe history that can be shared between sessions."""

    def __init__(self) -> None:
        self._events: list[InterceptionEvent] = []
        self._lock = Lock()

    def __call__(self, event: InterceptionEvent) -> None:
        with self._lock:
            self._events.append(replace(event, command=None))

    @property
    def events(self) -> tuple[InterceptionEvent, ...]:
        with self._lock:
            return tuple(self._events)

    def clear(self) -> None:
        with self._lock:
            self._events.clear()


class FaultInjectionInterceptor:
    """Delay operations and fail matching operations before execution."""

    def __init__(
        self,
        should_fail: Callable[[InterceptionEvent], bool] | None = None,
        *,
        exception_factory: Callable[[InterceptionEvent], Exception] | None = None,
        latency: float = 0,
    ) -> None:
        if latency < 0:
            raise ValueError("latency must be nonnegative")
        self._should_fail = should_fail
        self._exception_factory = exception_factory
        self._latency = latency

    def __call__(self, event: InterceptionEvent) -> None:
        if event.kind not in _FAULT_STAGES:
            return
        if self._latency:
            sleep(self._latency)
        if self._should_fail is not None and self._should_fail(event):
            if self._exception_factory is not None:
                raise self._exception_factory(event)
            raise errors.OperationalError(
                f"Injected {event.operation} failure",
                provider=event.provider,
                code=None,
            )


def format_event(event: InterceptionEvent) -> str:
    """Format diagnostic fields as JSON without bindings or exceptions."""

    fields = {
        "kind": event.kind,
        "timestamp_utc": event.timestamp_utc.isoformat(),
        "provider": event.provider,
        "connection_id": event.connection_id,
        "operation_id": event.operation_id,
        "operation": event.operation,
        "sql": event.sql,
        "isolation_level": event.isolation_level,
        "elapsed_ms": event.elapsed_ms,
        "rowcount": event.rowcount,
        "exception_type": type(event.exception).__name__ if event.exception is not None else None,
    }
    if event.performance_metrics is not None:
        fields["performance_metrics"] = event.performance_metrics.as_dict()
    if event.performance_metrics_delta is not None:
        fields["performance_metrics_delta"] = event.performance_metrics_delta.as_dict()
    return json.dumps(
        {key: value for key, value in fields.items() if value is not None},
        ensure_ascii=False,
    )


class LoggingInterceptor:
    """Send execution events to a Python logger."""

    def __init__(self, logger: logging.Logger) -> None:
        self._logger = logger

    def __call__(self, event: InterceptionEvent) -> None:
        level = logging.WARNING if event.exception is not None else logging.DEBUG
        if self._logger.isEnabledFor(level):
            self._logger.log(level, "%s", format_event(event))


class TextWriterInterceptor:
    """Write each event as one JSON line to a text stream."""

    def __init__(self, writer) -> None:
        self._writer = writer

    def __call__(self, event: InterceptionEvent) -> None:
        self._writer.write(format_event(event) + "\n")


class InterceptionPipeline:
    """Dispatch callbacks around native connection and command operations."""

    def __init__(
        self,
        provider: str,
        interceptors: tuple[Interceptor, ...],
        metrics: PerformanceMetrics | None = None,
    ) -> None:
        self._provider = provider
        self._interceptors = interceptors
        self._metrics = metrics
        self._connection_id = uuid4().hex
        self._operation_ids = count(1)

    def event(self, kind: EventKind, operation: str, **fields) -> InterceptionEvent:
        """Build an event bound to this connection."""

        return InterceptionEvent(
            kind,
            self._provider,
            self._connection_id,
            next(self._operation_ids),
            operation,
            **fields,
        )

    def notify(self, kind: EventKind, operation: str, **fields) -> None:
        """Notify the registered interceptors about one stage."""

        self._notify(self.event(kind, operation, **fields), self._interceptors)

    @staticmethod
    def _notify(event: InterceptionEvent, interceptors) -> None:
        for interceptor in interceptors:
            if event.command is not None and event.sql != event.command.sql:
                event = replace(event, sql=event.command.sql)
            interceptor(event)

    def _measurements(self, baseline: PerformanceSnapshot | None) -> dict[str, PerformanceSnapshot]:
        if self._metrics is None or baseline is None:
            return {}
        current = self._metrics.snapshot()
        return {
            "performance_metrics": current,
            "performance_metrics_delta": current.delta(baseline),
        }

    def run(
        self,
        operation: str,
        action: Callable[[], _T],
        before: EventKind,
        after: EventKind,
        *,
        failed: EventKind | None = None,
        command: CommandContext | None = None,
        rowcount: Callable[[_T], int] | None = None,
        **fields,
    ) -> _T:
        """Run an action wrapped by before/after/failure callbacks."""

        event = self.event(
            before,
            operation,
            command=command,
            sql=command.sql if command else None,
            **fields,
        )
        self._notify(event, self._interceptors)
        baseline = (
            self._metrics.snapshot()
            if self._metrics is not None and command is not None
            else None
        )
        event = replace(event, command=None, sql=command.sql if command else None)
        measurements = None
        elapsed_ms = None
        start = perf_counter()
        try:
            result = action()
            elapsed_ms = (perf_counter() - start) * 1_000
            measurements = self._measurements(baseline)
            self._notify(
                replace(
                    event,
                    kind=after,
                    timestamp_utc=datetime.now(UTC),
                    elapsed_ms=elapsed_ms,
                    rowcount=rowcount(result) if rowcount is not None else None,
                    **measurements,
                ),
                reversed(self._interceptors),
            )
            return result
        except Exception as error:
            if failed is not None:
                if elapsed_ms is None:
                    elapsed_ms = (perf_counter() - start) * 1_000
                if measurements is None:
                    measurements = self._measurements(baseline)
                self._notify(
                    replace(
                        event,
                        kind=failed,
                        timestamp_utc=datetime.now(UTC),
                        elapsed_ms=elapsed_ms,
                        exception=error,
                        **measurements,
                    ),
                    reversed(self._interceptors),
                )
            raise

    def command(self, operation: str, context: CommandContext, action, *, rowcount=None):
        """Run one command with rewrite support and command lifecycle events."""

        return self.run(
            operation,
            lambda: action(context),
            EventKind.COMMAND_EXECUTING,
            EventKind.COMMAND_EXECUTED,
            failed=EventKind.COMMAND_FAILED,
            command=context,
            rowcount=rowcount,
        )


__all__ = [
    "CommandContext",
    "EventKind",
    "FaultInjectionInterceptor",
    "InterceptionEvent",
    "InterceptionPipeline",
    "Interceptor",
    "LoggingInterceptor",
    "RecordingInterceptor",
    "TextWriterInterceptor",
    "format_event",
]
