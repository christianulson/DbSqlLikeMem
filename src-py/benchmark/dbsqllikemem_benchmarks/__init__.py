"""Measure repeated DB-API queries with and without plan collection."""

import argparse
import json
from statistics import median
from time import perf_counter

from dbsqllikemem import Column, Database


def measure(iterations: int, plan_history: int, engine: str = "legacy") -> dict:
    """Record latency and rate for indexed, parameterized lookups."""
    if iterations < 1:
        raise ValueError("iterations must be positive")
    with Database(engine=engine) as database:
        database.add_table("items", Column("id", int), Column("label"), primary_key=("id",))
        database.seed("items", ("id", "label"), [(index, f"item-{index}") for index in range(100)])
        with database.session(plan_history=plan_history) as connection, connection.cursor() as cursor:
            timings = []
            for index in range(iterations):
                started = perf_counter()
                cursor.execute("SELECT label FROM items WHERE id = ?", (index % 100,)).fetchall()
                timings.append(perf_counter() - started)
    total = sum(timings)
    return {
        "iterations": iterations,
        "plans_enabled": plan_history > 0,
        "total_ms": total * 1_000,
        "median_ms": median(timings) * 1_000,
        "queries_per_second": iterations / total,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dbsqllikemem-benchmark")
    parser.add_argument("--iterations", type=int, default=1000)
    parser.add_argument("--engine", choices=("legacy", "native"), default="legacy")
    args = parser.parse_args(argv)
    if args.iterations < 1:
        parser.error("--iterations must be positive")
    print(json.dumps([
        measure(args.iterations, 0, args.engine),
        measure(args.iterations, 16, args.engine),
    ], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
