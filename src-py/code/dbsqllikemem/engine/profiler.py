"""MiniProfiler-style command timing for native DB-API connections.

C# composes ``ProfiledDbConnection`` with the mock connection. Python does not
depend on MiniProfiler, so this module offers the same useful contract: a
transparent DB-API wrapper that records every command, its duration, row count
and failure, and also publishes the aggregate phases consumed by
``engine.metrics``.
"""

from __future__ import annotations

from dataclasses import dataclass
from time import perf_counter_ns
from typing import Any, Callable

from .metrics import PerformanceSnapshot, PhaseMetric


@dataclass(frozen=True, slots=True)
class ProfilerStep:
    """Describe one executed command as a MiniProfiler-like timing step."""

    operation: str
    name: str
    duration_ns: int
    rowcount: int | None = None
    succeeded: bool = True
    error: str | None = None

    @property
    def duration_ms(self) -> float:
        """Return the step duration in milliseconds."""

        return self.duration_ns / 1_000_000


class Profiler:
    """Collect timing steps and aggregate phase metrics."""

    def __init__(self) -> None:
        self._steps: list[ProfilerStep] = []
        self._phases: dict[str, PhaseMetric] = {}

    @property
    def steps(self) -> tuple[ProfilerStep, ...]:
        """Return the recorded steps in execution order."""

        return tuple(self._steps)

    def record(self, operation: str, name: str, action: Callable[[], Any]) -> Any:
        """Run a command, record it and re-raise any failure."""

        start = perf_counter_ns()
        succeeded = True
        error: str | None = None
        rowcount: int | None = None
        try:
            result = action()
            rowcount = getattr(result, "rowcount", None)
            return result
        except Exception as exception:  # noqa: BLE001 - re-raised below
            succeeded = False
            error = f"{type(exception).__name__}: {exception}"
            raise
        finally:
            elapsed = perf_counter_ns() - start
            self._steps.append(
                ProfilerStep(
                    operation,
                    name,
                    elapsed,
                    rowcount if isinstance(rowcount, int) else None,
                    succeeded,
                    error,
                )
            )
            previous = self._phases.get(operation)
            self._phases[operation] = PhaseMetric(
                operation,
                1 if previous is None else previous.hits + 1,
                elapsed if previous is None else previous.elapsed_ns + elapsed,
            )

    def snapshot(self) -> PerformanceSnapshot:
        """Return immutable aggregate counters compatible with engine metrics."""

        return PerformanceSnapshot(
            tuple(self._phases[name] for name in sorted(self._phases))
        )

    def clear(self) -> None:
        """Discard recorded steps and phase counters."""

        self._steps.clear()
        self._phases.clear()


class ProfiledCursor:
    """Proxy a DB-API cursor while recording command timings."""

    def __init__(self, cursor: Any, profiler: Profiler) -> None:
        self._cursor = cursor
        self.profiler = profiler

    def execute(self, sql: str, parameters: object = None) -> "ProfiledCursor":
        """Execute a command and return this proxy cursor."""

        if parameters is None:
            self.profiler.record("execute", sql, lambda: self._cursor.execute(sql))
        else:
            self.profiler.record(
                "execute", sql, lambda: self._cursor.execute(sql, parameters)
            )
        return self

    def executemany(self, sql: str, parameters: object) -> "ProfiledCursor":
        """Execute a command for many parameter sets and return this cursor."""

        self.profiler.record(
            "executemany", sql, lambda: self._cursor.executemany(sql, parameters)
        )
        return self

    def executescript(self, sql: str) -> "ProfiledCursor":
        """Execute a multi-statement script when the driver supports it."""

        self.profiler.record(
            "executescript", sql, lambda: self._cursor.executescript(sql)
        )
        return self

    def callproc(self, name: str, parameters: object = None) -> object:
        """Call a stored procedure while recording the timing."""

        if parameters is None:
            return self.profiler.record(
                "callproc", name, lambda: self._cursor.callproc(name)
            )
        return self.profiler.record(
            "callproc", name, lambda: self._cursor.callproc(name, parameters)
        )

    def close(self) -> None:
        """Close the wrapped cursor."""

        self._cursor.close()

    def __iter__(self):
        return iter(self._cursor)

    def __next__(self):
        return next(self._cursor)

    def __enter__(self) -> "ProfiledCursor":
        self._cursor.__enter__()
        return self

    def __exit__(self, exc_type, exc, traceback) -> object:
        return self._cursor.__exit__(exc_type, exc, traceback)

    def __getattr__(self, name: str) -> object:
        return getattr(self._cursor, name)


class ProfiledConnection:
    """Proxy a DB-API connection and expose the table of recorded timings."""

    def __init__(self, connection: Any, profiler: Profiler | None = None) -> None:
        self.connection = connection
        self.profiler = profiler if profiler is not None else Profiler()

    def cursor(self) -> ProfiledCursor:
        """Create a timing cursor over the wrapped connection."""

        return ProfiledCursor(self.connection.cursor(), self.profiler)

    @property
    def steps(self) -> tuple[ProfilerStep, ...]:
        """Return the recorded steps for this connection."""

        return self.profiler.steps

    def close(self) -> None:
        """Close the wrapped connection."""

        self.connection.close()

    def commit(self) -> None:
        """Commit the wrapped connection."""

        self.connection.commit()

    def rollback(self) -> None:
        """Roll back the wrapped connection."""

        self.connection.rollback()

    def __enter__(self) -> "ProfiledConnection":
        return self

    def __exit__(self, exc_type, exc, traceback) -> object:
        return self.connection.__exit__(exc_type, exc, traceback)

    def __getattr__(self, name: str) -> object:
        return getattr(self.connection, name)


def profile(connection: Any, profiler: Profiler | None = None) -> ProfiledConnection:
    """Wrap a connection with timing instrumentation."""

    return ProfiledConnection(connection, profiler)


__all__ = ["ProfiledConnection", "ProfiledCursor", "Profiler", "ProfilerStep", "profile"]
