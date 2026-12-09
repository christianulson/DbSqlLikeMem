"""Recording, formatted logging and deterministic faults for intercepted sessions."""

from collections.abc import Callable
from dataclasses import replace
import json
import logging
import sqlite3
from threading import Lock
from time import sleep

from .events import EventKind, InterceptionEvent


_FAULT_STAGES = frozenset({
    EventKind.CONNECTION_OPENING,
    EventKind.COMMAND_EXECUTING,
    EventKind.TRANSACTION_STARTING,
    EventKind.TRANSACTION_EXECUTING,
})


class RecordingInterceptor:
    """Keep a thread-safe history that can be shared between fixture sessions."""

    def __init__(self):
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
    """Delay operations and fail matching operations before they reach the database."""

    def __init__(
        self,
        should_fail: Callable[[InterceptionEvent], bool] | None = None,
        *,
        exception_factory: Callable[[InterceptionEvent], Exception] | None = None,
        latency: float = 0,
    ):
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
            raise sqlite3.OperationalError(f"Injected {event.operation} failure")


def format_event(event: InterceptionEvent) -> str:
    """Format diagnostic fields as JSON without serializing bindings or exceptions."""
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
    return json.dumps({key: value for key, value in fields.items() if value is not None}, ensure_ascii=False)


class LoggingInterceptor:
    """Send execution events to a Python logger."""

    def __init__(self, logger: logging.Logger):
        self._logger = logger

    def __call__(self, event: InterceptionEvent) -> None:
        level = logging.WARNING if event.exception is not None else logging.DEBUG
        if self._logger.isEnabledFor(level):
            self._logger.log(level, "%s", format_event(event))


class TextWriterInterceptor:
    """Write each event as one JSON line to a text stream."""

    def __init__(self, writer):
        self._writer = writer

    def __call__(self, event: InterceptionEvent) -> None:
        self._writer.write(format_event(event) + "\n")
