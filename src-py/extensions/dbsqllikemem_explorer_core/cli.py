"""Preview and generate fixtures for objects in local or remote catalogs."""

import argparse
import json
from pathlib import Path
import sqlite3
import sys

from dbsqllikemem.providers import get_provider
from dbsqllikemem.sqlite_file import read_snapshot

from .catalog import CatalogError
from .generation import (
    CONTENT_TOKENS,
    DEFAULT_FILENAME,
    DEFAULT_TEMPLATE,
    FILENAME_TOKENS,
    REMOTE_TEMPLATE,
    ObjectMapping,
    build_plan,
    write_plan,
)
from .remote_generation import load_remote_definitions
from .sqlite_metadata import read_definitions


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dbsqllikemem-explorer")
    actions = parser.add_subparsers(dest="action", required=True)
    for action, help_text in (
        ("plan", "preview the files an object selection would generate"),
        ("generate", "write Python factories for the selected objects"),
    ):
        command = actions.add_parser(action, help=help_text)
        command.add_argument("database", metavar="SQLITE_FILE", type=Path, nargs="?")
        command.add_argument("--output", required=True, type=Path)
        command.add_argument("--provider", default="sqlite", help="catalog provider")
        command.add_argument("--database-name", default="", help="remote catalog name")
        command.add_argument("--version", help="simulated version used to normalize remote objects")
        command.add_argument("--connection-string-stdin", action="store_true", help="read the remote connection string from stdin")
        command.add_argument("--schema", action="append", default=[], metavar="NAME", help="select a remote schema")
        command.add_argument("--object", action="append", default=[], metavar="NAME", help="select by name or, for a remote catalog, schema.name")
        command.add_argument(
            "--pattern", default=DEFAULT_FILENAME,
            help="file name pattern with " + ", ".join(f"{{{token}}}" for token in FILENAME_TOKENS),
        )
        command.add_argument(
            "--template", type=Path,
            help="Python template with " + ", ".join("{{" + token + "}}" for token in CONTENT_TOKENS),
        )
        command.add_argument("--namespace", default="")
    options = parser.parse_args(argv)

    try:
        provider = get_provider(options.provider).name
        inputs = set()
        if provider == "sqlite":
            if options.database is None:
                raise ValueError("SQLite object generation requires a local database file")
            if options.connection_string_stdin or options.database_name or options.version or options.schema:
                raise ValueError("Connection strings, version and schema selection require a remote catalog")
            source = options.database.resolve(strict=True)
            inputs.add(source)
            with read_snapshot(source) as connection:
                definitions = read_definitions(connection)
            if options.object:
                wanted = set(options.object)
                present = {item.name for item in definitions}
                if missing := wanted - present:
                    raise ValueError(f"SQLite objects not found: {', '.join(sorted(missing))}")
                definitions = tuple(item for item in definitions if item.name in wanted)
            database_name = options.database.stem
            template = DEFAULT_TEMPLATE
        else:
            if options.database is not None or not options.connection_string_stdin:
                raise ValueError("Remote object generation requires --connection-string-stdin and a remote provider")
            connection_string = sys.stdin.read().rstrip("\r\n")
            if not connection_string.strip():
                raise ValueError("The remote connection string is empty")
            database_name, definitions = load_remote_definitions(
                provider, connection_string, database_name=options.database_name, version=options.version,
                schemas=options.schema, objects=options.object,
            )
            template = REMOTE_TEMPLATE

        if options.template is not None:
            template_path = options.template.resolve(strict=True)
            inputs.add(template_path)
            template = template_path.read_text(encoding="utf-8-sig")
        mappings = {
            kind: ObjectMapping(options.output, options.pattern, template, options.namespace)
            for kind in dict.fromkeys(item.object_type for item in definitions)
        }
        plan = build_plan(definitions, mappings, database_type=provider, database_name=database_name)
        if any(file.path.resolve() in inputs for file in plan.files):
            raise ValueError("A generated file targets the database or template used as input")
        paths = write_plan(plan) if options.action == "generate" else tuple(file.path for file in plan.files)
        response = {"files": [str(path) for path in paths]}
        if notes := [note for item in definitions for note in item.notes]:
            response["notes"] = notes
        print(json.dumps(response, ensure_ascii=False, indent=2))
    except (CatalogError, OSError, sqlite3.Error, ValueError, RuntimeError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0
