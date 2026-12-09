"""Command line entry points for provider discovery and fixture generation."""

import argparse
import json
from pathlib import Path
import sqlite3
import sys

from dbsqllikemem_explorer_core.catalog import CatalogError

from .catalog_generator import generate_remote_fixture
from .database import Database
from .generator import generate_fixture
from .providers import PROVIDERS, get_provider


def main(argv: list[str] | None = None) -> int:
    arguments = sys.argv[1:] if argv is None else argv

    parser = argparse.ArgumentParser(prog="dbsqllikemem")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("providers", help="list provider profiles")
    generate = commands.add_parser("generate", help="export a local SQLite file or a remote catalog as a Python fixture")
    generate.add_argument("database", type=Path, nargs="?", help="local SQLite file")
    generate.add_argument("--provider", default="sqlite")
    generate.add_argument("--version", help="fixture provider version")
    generate.add_argument("--database-name", default="", help="remote catalog name")
    generate.add_argument("--schema", action="append", default=[], help="remote schema to export")
    generate.add_argument("--object", action="append", default=[], help="remote table or sequence name, optionally qualified")
    source = generate.add_mutually_exclusive_group()
    source.add_argument("--connection-string-stdin", action="store_true")
    source.add_argument("--connection-string")
    generate.add_argument("--with-rows", action="store_true", help="copy rows from a local SQLite file")
    generate.add_argument("--engine", choices=("legacy", "native"), default="legacy")
    generate.add_argument("--output", type=Path)
    query = commands.add_parser("query", help="execute SQL statements in an isolated in-memory database")
    query.add_argument("sql")
    query.add_argument("--provider", default="sqlite")
    query.add_argument("--version")
    query.add_argument("--engine", choices=("legacy", "native"), default="legacy")
    query.add_argument("--schema", type=Path, help="optional SQLite setup script")
    args = parser.parse_args(arguments)

    try:
        if args.command == "providers":
            for provider in PROVIDERS:
                print(f"{provider.name}: {', '.join(provider.versions)}")
        elif args.command == "generate":
            provider = get_provider(args.provider).name
            if provider == "sqlite":
                if args.database is None or args.connection_string_stdin or args.connection_string:
                    raise ValueError("SQLite fixture generation requires a local database file")
                if args.schema or args.object or args.database_name:
                    raise ValueError("Catalog selection options require a remote provider")
                options = {"include_rows": args.with_rows, "version": args.version}
                if args.engine != "legacy":
                    options["engine"] = args.engine
                result = generate_fixture(args.database, **options)
            else:
                if args.database is not None or args.with_rows:
                    raise ValueError("The local database path and --with-rows apply to SQLite fixture generation")
                value = sys.stdin.read().rstrip("\r\n") if args.connection_string_stdin else args.connection_string
                if not value:
                    raise ValueError("Remote fixture generation requires a database connection string")
                options = {
                    "database_name": args.database_name,
                    "version": args.version,
                    "schemas": args.schema,
                    "objects": args.object,
                }
                if args.engine != "legacy":
                    options["engine"] = args.engine
                result = generate_remote_fixture(provider, value, **options)
            if args.output is None:
                sys.stdout.write(result)
            else:
                with args.output.open("x", encoding="utf-8", newline="\r\n") as stream:
                    stream.write(result)
        else:
            with Database(args.provider, args.version, engine=args.engine) as database, database.session() as connection:
                if args.schema is not None:
                    with args.schema.open(encoding="utf-8-sig") as stream:
                        connection.executescript(stream.read())
                with connection.execute(args.sql) as cursor:
                    result_sets = []
                    while cursor.description is not None:
                        result_sets.append(cursor.fetchall())
                        if cursor.nextset() is None:
                            break
                    response = {"rows": result_sets[0] if result_sets else None, "rowcount": cursor.rowcount}
                    if len(result_sets) > 1:
                        response["result_sets"] = result_sets
                    print(json.dumps(response, default=str, ensure_ascii=False))
    except (CatalogError, sqlite3.Error, OSError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
