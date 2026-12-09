"""Read SQLite objects, generation definitions and Explorer metadata."""

from contextlib import closing
import sqlite3

from .definitions import SchemaObject as SchemaObject


def _cursor(connection: sqlite3.Connection, sql: str, parameters: tuple = ()):
    return closing(connection.execute(sql, parameters))


def _object_rows(connection: sqlite3.Connection) -> list[tuple[str, str, str]]:
    with _cursor(connection, (
        "SELECT name, type, sql FROM sqlite_schema WHERE type IN ('table', 'view') "
        "AND lower(substr(name, 1, 7)) <> 'sqlite_' ORDER BY name"
    )) as cursor:
        return cursor.fetchall()


def read_definitions(connection: sqlite3.Connection) -> tuple[SchemaObject, ...]:
    """Read each table or view with the indexes and triggers owned by that object."""
    with _cursor(connection, (
        "SELECT tbl_name, sql FROM sqlite_schema WHERE type IN ('index', 'trigger') "
        "AND sql IS NOT NULL ORDER BY CASE type WHEN 'index' THEN 0 ELSE 1 END, name"
    )) as cursor:
        definitions: dict[str, list[str]] = {}
        for table, statement in cursor:
            definitions.setdefault(table, []).append(statement)
    return tuple(
        SchemaObject("main", name, kind.capitalize(), (sql, *definitions.get(name, ())))
        for name, kind, sql in _object_rows(connection)
        if sql is not None
    )


def list_objects(connection: sqlite3.Connection) -> list[dict]:
    """Return table and view metadata in the Explorer bridge JSON shape."""
    objects = []
    for name, kind, _ in _object_rows(connection):
        with _cursor(
            connection,
            'SELECT name, type, "notnull", cid, pk FROM pragma_table_xinfo(?) WHERE hidden <> 1 ORDER BY cid',
            (name,),
        ) as cursor:
            columns = [
                {"name": column, "dataType": datatype, "isNullable": not bool(notnull or pk),
                 "ordinalPosition": index + 1}
                for column, datatype, notnull, index, pk in cursor
            ]
        with _cursor(
            connection, 'SELECT DISTINCT id, "table" FROM pragma_foreign_key_list(?) ORDER BY id', (name,),
        ) as cursor:
            foreign_keys = [
                {"name": f"FK_{name}_{index}", "referencedSchema": "main", "referencedTable": target}
                for index, target in cursor
            ]
        objects.append({
            "schema": "main",
            "name": name,
            "objectType": kind.capitalize(),
            "columns": columns,
            "foreignKeys": foreign_keys,
        })
    return objects
