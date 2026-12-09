"""Export a SQLite database as a Python fixture constructor."""

from pathlib import Path
import sqlite3

from .providers import get_provider
from .sqlite_file import read_snapshot


def _schema(connection: sqlite3.Connection) -> tuple[str, ...]:
    rows = connection.execute(
        "SELECT sql FROM sqlite_schema "
        "WHERE sql IS NOT NULL AND lower(substr(name, 1, 7)) <> 'sqlite_' "
        "ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'view' THEN 1 WHEN 'index' THEN 2 ELSE 3 END, rowid"
    )
    return ("BEGIN;", *(sql + ";" for sql, in rows), "COMMIT;")


def generate_fixture(path: str | Path, *, include_rows: bool = False, version: str | int | None = None, engine: str = "legacy") -> str:
    """Render executable, deterministic Python source from an existing SQLite file."""
    with read_snapshot(path) as connection:
        lines = tuple(connection.iterdump()) if include_rows else _schema(connection)
    sql = "\n".join(lines) + "\n"
    # SQLite dumps use a transaction and may contain cyclic foreign keys.
    sql = sql.replace("BEGIN TRANSACTION;\n", "BEGIN;\n", 1)
    if sql.startswith("BEGIN;\n"):
        sql = "PRAGMA foreign_keys = OFF;\n" + sql
    if sql.rstrip().endswith("COMMIT;"):
        sql = sql.rstrip() + "\nPRAGMA foreign_keys = ON;\n"
    version_arg = "" if version is None else f", version={get_provider('sqlite').resolve_version(version)!r}"
    engine_arg = "" if engine == "legacy" else f", engine={engine!r}"
    return (
        "from dbsqllikemem import Database\n\n\n"
        f"_SCHEMA = {sql!r}\n\n\n"
        "def create_database() -> Database:\n"
        '    """Load the exported SQLite fixture into memory."""\n'
        f'    database = Database("sqlite"{version_arg}{engine_arg})\n'
        "    try:\n"
        "        with database.session() as connection:\n"
        "            connection.executescript(_SCHEMA)\n"
        "    except BaseException:\n"
        "        database.close()\n"
        "        raise\n"
        "    return database\n"
    )
