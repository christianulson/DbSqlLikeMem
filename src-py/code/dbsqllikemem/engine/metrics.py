"""Timing counters and immutable performance snapshots for native sessions."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from time import perf_counter_ns
from typing import TypeVar


_T = TypeVar("_T")


@dataclass(frozen=True)
class PhaseMetric:
    """Record the number and duration of observed attempts in one phase."""

    name: str
    hits: int
    elapsed_ns: int


@dataclass(frozen=True)
class PerformanceSnapshot:
    """Capture the current phase counters without sharing mutable state."""

    phases: tuple[PhaseMetric, ...] = ()

    def delta(self, previous: "PerformanceSnapshot") -> "PerformanceSnapshot":
        """Return the work added since an earlier snapshot."""

        before = {phase.name: phase for phase in previous.phases}
        changes: list[PhaseMetric] = []
        for phase in self.phases:
            baseline = before.get(phase.name)
            if baseline is None:
                changes.append(phase)
                continue
            hits = max(0, phase.hits - baseline.hits)
            elapsed = max(0, phase.elapsed_ns - baseline.elapsed_ns)
            if hits or elapsed:
                changes.append(PhaseMetric(phase.name, hits, elapsed))
        return PerformanceSnapshot(tuple(changes))

    def as_dict(self) -> dict[str, dict[str, int]]:
        """Expose phase counters as named fields for structured logs."""

        return {
            phase.name: {"hits": phase.hits, "elapsed_ns": phase.elapsed_ns}
            for phase in self.phases
        }


class PerformanceMetrics:
    """Measure named execution phases and produce immutable snapshots."""

    def __init__(self) -> None:
        self._phases: dict[str, PhaseMetric] = {}

    def measure(self, phase: str, action: Callable[..., _T], *args) -> _T:
        """Run one action and accumulate its duration under ``phase``."""

        start = perf_counter_ns()
        try:
            return action(*args)
        finally:
            elapsed = perf_counter_ns() - start
            current = self._phases.get(phase)
            if current is None:
                self._phases[phase] = PhaseMetric(phase, 1, elapsed)
            else:
                self._phases[phase] = PhaseMetric(phase, current.hits + 1, current.elapsed_ns + elapsed)

    def snapshot(self) -> PerformanceSnapshot:
        """Return an immutable copy of the accumulated counters."""

        return PerformanceSnapshot(tuple(self._phases[name] for name in sorted(self._phases)))


__all__ = ["PerformanceMetrics", "PerformanceSnapshot", "PhaseMetric"]
