"""Read existing SQLite files without modifying them."""

from contextlib import contextmanager
from pathlib import Path
import sqlite3


@contextmanager
def read_snapshot(path: str | Path):
    """Open an existing SQLite file read-only for a consistent metadata snapshot."""
    uri = Path(path).expanduser().resolve(strict=True).as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True)
    try:
        connection.execute("BEGIN")
        yield connection
    finally:
        connection.close()
