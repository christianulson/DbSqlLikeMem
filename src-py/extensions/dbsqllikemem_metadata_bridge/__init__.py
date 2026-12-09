"""Command line bridge for Explorer metadata consumers."""

import argparse
from contextlib import closing
import json
import sqlite3
import sys

from dbsqllikemem import get_provider
from dbsqllikemem.sqlite_file import read_snapshot
from dbsqllikemem_explorer_core import list_objects
from dbsqllikemem_explorer_core.catalog import CatalogError, CatalogReader

from .connectors import connect_catalog, connection_options


def _sqlite_path(connection_string: str) -> str:
    if "=" not in connection_string:
        return connection_string
    options = connection_options(connection_string)
    path = options.get("datasource") or options.get("filename")
    if not path:
        raise CatalogError("SQLite connection string requires Data Source or Filename")
    return path


def main(argv: list[str] | None = None) -> int:
    """Answer the metadata bridge's connection and object-list operations."""
    parser = argparse.ArgumentParser(prog="dbsqllikemem-metadata-bridge")
    parser.add_argument("--operation", required=True)
    parser.add_argument("--database-type", "--database_type", required=True)
    parser.add_argument("--database-name", "--database_name")
    parser.add_argument("--display-name", "--display_name")
    parser.add_argument("--schema", action="append", default=[])
    parser.add_argument("--object", action="append", default=[])
    parser.add_argument("--engine", choices=("legacy", "native"), default="legacy")
    parser.add_argument("--version")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--connection-string-stdin", action="store_true")
    source.add_argument("--connection-string", "--connection_string")
    args = parser.parse_args(argv)
    response: dict = {"success": False}
    try:
        try:
            provider = get_provider(args.database_type).name
        except ValueError as error:
            raise CatalogError("Unsupported database type") from error
        operation = args.operation.casefold()
        if operation not in {"test-connection", "list-objects", "render-fixture"}:
            raise CatalogError("Use test-connection, list-objects or render-fixture")
        value = sys.stdin.read().rstrip("\r\n") if args.connection_string_stdin else args.connection_string
        if not value:
            raise CatalogError("A database connection string is required")

        if provider == "sqlite":
            with read_snapshot(_sqlite_path(value)) as connection:
                if operation == "list-objects":
                    response["objects"] = list_objects(connection)
                elif operation == "render-fixture":
                    from dbsqllikemem.generator import generate_fixture

                    response["fixture"] = generate_fixture(
                        _sqlite_path(value),
                        include_rows=True,
                        version=args.version,
                        engine=args.engine,
                    )
                    response["engine"] = args.engine
                else:
                    with closing(connection.execute("SELECT 1 FROM sqlite_schema LIMIT 1")) as cursor:
                        cursor.fetchone()
        else:
            connection, style, database_name = connect_catalog(provider, value, args.database_name or "")
            with closing(connection):
                if operation == "list-objects":
                    response["objects"] = CatalogReader(connection, provider, style).list_objects(database_name)
                elif operation == "render-fixture":
                    reader = CatalogReader(connection, provider, style)
                    response["fixture"] = render_catalog_fixture(
                        reader,
                        database_name,
                        version=args.version,
                        schemas=args.schema,
                        objects=args.object,
                        engine=args.engine,
                    )
                    response["engine"] = args.engine
        response["success"] = True
    except CatalogError as error:
        response["message"] = str(error)
    except (sqlite3.Error, OSError):
        response["message"] = "Unable to read the database"
    except Exception:
        response["message"] = "Unable to read database metadata"
    print(json.dumps(response, ensure_ascii=False))
    return 0 if response["success"] else 1
