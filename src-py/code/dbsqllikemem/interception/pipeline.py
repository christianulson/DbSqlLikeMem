"""Dispatch interception callbacks around connection and cursor operations."""

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from itertools import count
from time import perf_counter
from typing import TypeVar
from uuid import uuid4

from ..metrics import PerformanceSnapshot, _PerformanceMetrics
from .events import CommandContext, EventKind, InterceptionEvent, Interceptor


_T = TypeVar("_T")


class _InterceptionPipeline:
    def __init__(
        self, provider: str, interceptors: tuple[Interceptor, ...], metrics: _PerformanceMetrics | None = None,
    ):
        self._provider = provider
        self._interceptors = interceptors
        self._metrics = metrics
        self._connection_id = uuid4().hex
        self._operation_ids = count(1)

    def _event(self, kind: EventKind, operation: str, **fields) -> InterceptionEvent:
        return InterceptionEvent(
            kind, self._provider, self._connection_id, next(self._operation_ids), operation, **fields,
        )

    def command_created(self) -> None:
        self._notify(self._event(EventKind.COMMAND_CREATED, "cursor"), self._interceptors)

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
        return {"performance_metrics": current, "performance_metrics_delta": current.delta(baseline)}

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
        event = self._event(before, operation, command=command, sql=command.sql if command else None, **fields)
        self._notify(event, self._interceptors)
        baseline = self._metrics.snapshot() if self._metrics is not None and command is not None else None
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
                    event, kind=after, timestamp_utc=datetime.now(UTC), elapsed_ms=elapsed_ms,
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
                        event, kind=failed, timestamp_utc=datetime.now(UTC),
                        elapsed_ms=elapsed_ms, exception=error,
                        **measurements,
                    ),
                    reversed(self._interceptors),
                )
            raise

    def command(self, operation: str, context: CommandContext, action, *, rowcount=None):
        return self.run(
            operation, lambda: action(context), EventKind.COMMAND_EXECUTING, EventKind.COMMAND_EXECUTED,
            failed=EventKind.COMMAND_FAILED, command=context, rowcount=rowcount,
        )
