"""Load a header-based CSV into an existing fixture table."""

from collections.abc import Callable, Mapping
import csv
from pathlib import Path

from .database import Database


def load_csv(
    database: Database,
    path: str | Path,
    table: str,
    *,
    schema: str | None = None,
    converters: Mapping[str, Callable[[str], object]] | None = None,
    encoding: str = "utf-8-sig",
    delimiter: str = ",",
) -> None:
    """Insert CSV records atomically, applying optional per-column conversions."""
    converters = {} if converters is None else converters
    with Path(path).open(encoding=encoding, newline="") as stream:
        reader = csv.reader(stream, delimiter=delimiter, strict=True)
        columns = next(reader, None)
        if not columns or any(not name for name in columns):
            raise ValueError("CSV must start with a nonempty header")
        if len({name.casefold() for name in columns}) != len(columns):
            raise ValueError("CSV header contains duplicate columns")
        unknown = converters.keys() - set(columns)
        if unknown:
            raise ValueError(f"CSV converters reference columns missing from the header: {sorted(unknown)}")

        def rows():
            for row in reader:
                if not row:
                    continue
                if len(row) != len(columns):
                    raise ValueError(f"CSV line {reader.line_num} has {len(row)} fields, expected {len(columns)}")
                yield tuple(converters[name](value) if name in converters else value
                            for name, value in zip(columns, row, strict=True))

        database.seed(table, columns, rows(), schema=schema)
