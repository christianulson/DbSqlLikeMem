"""Export a remote table and sequence catalog as a reusable in-memory fixture."""

from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass, field
from pprint import pformat
import re
import sqlite3
from uuid import uuid4

from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError

from dbsqllikemem_explorer_core.catalog import CatalogError, CatalogReader, CatalogReference, select_references
from dbsqllikemem_explorer_core.routine_metadata import _dbtype, read_int, read_text
from dbsqllikemem_metadata_bridge.connectors import connect_catalog

from ._sql import prepare, quote_identifier
from .database import Connection, Database
from .functions import FunctionDef
from .procedures import ProcedureDef
from .providers import Provider, get_provider


_AFFINITY = {
    "Byte": "INT", "Int16": "INT", "Int32": "INT", "Int64": "INT", "UInt64": "NUMERIC",
    "Boolean": "INT", "Single": "REAL", "Double": "REAL", "Decimal": "NUMERIC",
    "Binary": "BLOB", "Date": "TEXT", "DateTime": "TEXT", "Time": "TEXT", "Guid": "TEXT", "String": "TEXT",
}
_LITERAL = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:e[+-]?[0-9]+)?", re.IGNORECASE)
_STRING_LITERAL = re.compile(r"(?:N)?('(?:''|[^'])*')", re.IGNORECASE | re.DOTALL)
_PG_NEXT = re.compile(r"nextval\(\s*('(?:''|[^'])*')\s*::\s*(?:pg_catalog\.)?regclass\s*\)", re.IGNORECASE)

@dataclass(frozen=True)
class CatalogObjectDefinition:
    """Hold normalized DDL, schema definitions and sequence registrations for one object."""

    schemas: tuple[str, ...]
    ddl: tuple[str, ...]
    sequences: tuple[tuple[str, int, int], ...]
    notes: tuple[str, ...]


@dataclass
class _Fixture:
    provider: Provider
    version: str
    scope_indexes: bool = False
    schemas: dict[str, str] = field(default_factory=dict)
    ddl: list[str] = field(default_factory=list)
    sequences: list[tuple[str, int, int]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    index_names: dict[str, set[str]] = field(default_factory=dict)

    def physical_schema(self, schema: str) -> str:
        key = schema.casefold()
        if key in {"", "main", self.provider.default_schema}:
            return "main"
        if key == "temp":
            raise ValueError("A remote schema named temp collides with SQLite's connection-local namespace")
        return self.schemas.setdefault(key, schema)

    def index_name(self, schema: str, table: str, name: str) -> str:
        if self.scope_indexes:
            # Native index names share a schema namespace, even when the source allows per-table names.
            return f"idx_{len(table)}_{table}_{name}"
        used = self.index_names.setdefault(schema.casefold(), set())
        candidate = name
        sequence = 1
        while candidate.casefold() in used:
            candidate = f"{table}__{name}" if sequence == 1 else f"{table}__{name}_{sequence}"
            sequence += 1
        used.add(candidate.casefold())
        return candidate


def _qualified(schema: str, name: str) -> str:
    return f"{quote_identifier(schema)}.{quote_identifier(name)}" if schema else quote_identifier(name)


def _sql_string(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _flag(row: dict, name: str) -> bool:
    return read_text(row, name).casefold() in {"1", "true", "yes", "y"}


def _identity(row: dict) -> bool:
    extra = read_text(row, "extra").casefold()
    return _flag(row, "isidentity") or "identity" in extra or "auto_increment" in extra


def _expression(text: str, fixture: _Fixture) -> str:
    translated = prepare(f"SELECT {text}", fixture.provider, fixture.version)
    select = parse_one(translated.sql, read="sqlite")
    if (translated.bindings or not isinstance(select, exp.Select) or len(select.expressions) != 1
        or any(value for key, value in select.args.items() if key != "expressions")):
        raise ValueError("Expected a scalar catalog expression")
    projection = select.expressions[0]
    if isinstance(projection, (exp.Alias, exp.Star)) or projection.find(exp.Subquery) is not None:
        raise ValueError("Expected a value expression without a query or alias")
    return projection.sql(dialect="sqlite")


def _enum_literals(text: str, fixture: _Fixture) -> tuple[str, ...]:
    definition = re.fullmatch(r"ENUM\s*\((.*)\)", text, re.IGNORECASE | re.DOTALL)
    if definition is None:
        return ()
    values = parse_one(f"SELECT {definition[1]}", read=fixture.provider.dialect)
    if not isinstance(values, exp.Select) or any(
        not isinstance(item, exp.Literal) or not item.is_string for item in values.expressions
    ):
        raise ValueError("Unexpected enum definition in the catalog")
    return tuple(_sql_string(item.this) for item in values.expressions)


def _default(row: dict, fixture: _Fixture, affinity: str) -> str | None:
    raw = row.get("defaultvalue")
    if raw is None:
        return None
    text = str(raw).strip()
    while text.startswith("(") and text.endswith(")"):
        candidate = text[1:-1].strip()
        if not (_LITERAL.fullmatch(candidate.strip("() ")) or _STRING_LITERAL.fullmatch(candidate.strip("() "))):
            break
        text = candidate

    if quoted := _STRING_LITERAL.fullmatch(text):
        return quoted[1]
    if _LITERAL.fullmatch(text) or text.upper() in {"TRUE", "FALSE", "NULL"}:
        return text
    if fixture.provider.name == "postgresql" and (sequence := _PG_NEXT.fullmatch(text)):
        return f"nextval({sequence[1]})"
    if text.upper() in {"CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT DATE", "CURRENT TIME", "CURRENT TIMESTAMP"}:
        return text.upper().replace(" ", "_")
    if fixture.provider.name in {"mysql", "mariadb"} and affinity == "TEXT" and "default_generated" not in read_text(row, "extra").casefold():
        return _sql_string(str(raw))
    return _expression(text, fixture)


def _safe_expression(fixture: _Fixture, label: str, text: str, convert) -> str | None:
    try:
        return convert()
    except (sqlite3.Error, SqlglotError, ValueError):
        fixture.notes.append(f"{label}: {text}")
        return None


def _foreign_keys(fixture: _Fixture, reference: CatalogReference, rows: list[dict]) -> list[str]:
    groups = {}
    for index, row in enumerate(rows):
        column = read_text(row, "columnname")
        target = read_text(row, "reftable")
        target_column = read_text(row, "refcolumn")
        if not all((column, target, target_column)):
            continue
        constraint = read_text(row, "constraintname") or f"FK_{reference.name}_{column}_{index}"
        target_schema = read_text(row, "refschema") or reference.schema
        key = (constraint, target_schema, target)
        groups.setdefault(key, []).append((read_int(row, "seq"), column, target_column))

    definitions = []
    for (name, ref_schema, table), pairs in groups.items():
        if ref_schema.casefold() != reference.schema.casefold():
            fixture.notes.append(f"{reference.schema}.{reference.name}: cross-schema foreign key {name} -> {ref_schema}.{table}")
            continue
        ordered = sorted(pairs, key=lambda pair: pair[0])
        columns = ", ".join(quote_identifier(column) for _, column, _ in ordered)
        targets = ", ".join(quote_identifier(column) for _, _, column in ordered)
        definitions.append(f"CONSTRAINT {quote_identifier(name)} FOREIGN KEY ({columns}) REFERENCES {quote_identifier(table)} ({targets})")
    return definitions


def _unique(row: dict) -> bool:
    return (
        _flag(row, "isunique") or read_text(row, "uniqueness").casefold() == "unique"
        or read_text(row, "uniquerule").upper() in {"U", "P"}
        or read_int(row, "nonunique", None) == 0
    )


def _indexes(fixture: _Fixture, reference: CatalogReference, schema: str, rows: list[dict]) -> None:
    by_name = {}
    for row in rows:
        name = read_text(row, "indexname")
        if name and name.casefold() not in {"primary", "pk"} and not name.casefold().startswith("pk_"):
            by_name.setdefault(name, []).append(row)
    for name, entries in sorted(by_name.items()):
        expressions = []
        for row in sorted(entries, key=lambda entry: read_int(entry, "seq")):
            if column := read_text(row, "columnname"):
                expressions.append(quote_identifier(column))
            elif text := read_text(row, "indexexpression"):
                expression = _safe_expression(
                    fixture, f"{reference.schema}.{reference.name}: index {name}", text,
                    lambda: _expression(text, fixture),
                )
                if expression is None:
                    break
                expressions.append(expression)
            else:
                fixture.notes.append(f"{reference.schema}.{reference.name}: missing key expression for index {name}")
                break
        else:
            option = "UNIQUE " if any(_unique(row) for row in entries) else ""
            physical_name = fixture.index_name(schema, reference.name, name)
            target = quote_identifier(reference.name)
            fixture.ddl.append(f"CREATE {option}INDEX {_qualified(schema, physical_name)} ON {target} ({', '.join(expressions)})")


def _table(fixture: _Fixture, reference: CatalogReference, metadata: dict[str, list[dict]]) -> None:
    schema = fixture.physical_schema(reference.schema)
    primary_key = tuple(read_text(row, "columnname") for row in metadata["primary_key"] if read_text(row, "columnname"))
    columns = sorted(metadata["object_columns"], key=lambda row: read_int(row, "ordinal"))
    definitions = []
    has_auto_primary_key = False
    for row in columns:
        name = read_text(row, "columnname")
        if not name:
            continue
        dbtype = _dbtype(fixture.provider.name, {**row, "parametername": name})
        raw_type = read_text(row, "datatype").casefold()
        if raw_type.startswith(("datetime", "timestamp", "time ")):
            fallback = "TEXT"
        elif raw_type.startswith("number"):
            fallback = "NUMERIC"
        else:
            fallback = "BLOB"
        affinity = _AFFINITY.get(dbtype, fallback)
        auto_primary_key = primary_key == (name,) and _identity(row) and affinity == "INT"
        if auto_primary_key:
            has_auto_primary_key = True
            definitions.append(f"{quote_identifier(name)} INTEGER PRIMARY KEY AUTOINCREMENT")
            continue
        if _identity(row):
            fixture.notes.append(f"{reference.schema}.{reference.name}.{name}: identity outside an integer single-column primary key")

        declaration = f"{quote_identifier(name)} {affinity}"
        if name in primary_key or not _flag(row, "isnullable"):
            declaration += " NOT NULL"
        label = f"{reference.schema}.{reference.name}.{name}"
        if generated := read_text(row, "columngenerated"):
            expression = _safe_expression(fixture, f"{label}: generated", generated, lambda: _expression(generated, fixture))
            if expression is not None:
                declaration += f" GENERATED ALWAYS AS ({expression}) STORED"
        else:
            default = _safe_expression(fixture, f"{label}: default", read_text(row, "defaultvalue"), lambda: _default(row, fixture, affinity))
            if default is not None:
                declaration += f" DEFAULT ({default})"
        declared_type = read_text(row, "columntype")
        if declared_type.casefold().startswith("set("):
            fixture.notes.append(f"{label}: SET value constraints: {declared_type}")
        else:
            try:
                choices = _enum_literals(declared_type, fixture)
            except (SqlglotError, ValueError):
                fixture.notes.append(f"{label}: enum: {declared_type}")
            else:
                if choices:
                    declaration += f" CHECK ({quote_identifier(name)} IN ({', '.join(choices)}))"
        definitions.append(declaration)

    if not definitions:
        raise ValueError("Catalog table has no columns")
    if primary_key and not has_auto_primary_key:
        definitions.append("PRIMARY KEY (" + ", ".join(map(quote_identifier, primary_key)) + ")")
    definitions.extend(_foreign_keys(fixture, reference, metadata["foreign_keys"]))
    fixture.ddl.append(f"CREATE TABLE {_qualified(schema, reference.name)} ({', '.join(definitions)})")
    _indexes(fixture, reference, schema, metadata["indexes"])


def _sequence(fixture: _Fixture, reference: CatalogReference, rows: list[dict]) -> None:
    row = rows[0] if rows else {}
    start = read_int(row, "startvalue", 1)
    increment = read_int(row, "incrementby", 1)
    current = read_int(row, "currentvalue", None)
    if increment == 0:
        fixture.notes.append(f"{reference.schema}.{reference.name}: zero increment uses the remote server configuration")
        return
    next_value = start if current is None else current + increment
    name = _qualified(reference.schema, reference.name)
    fixture.sequences.append((name, next_value, increment))


def _read_catalog_definition(fixture: _Fixture, reader: CatalogReader, reference: CatalogReference) -> None:
    if reference.kind == "Sequence":
        _sequence(fixture, reference, reader.sequence_metadata(reference))
        return
    metadata = reader.table_metadata(reference, include_triggers=False, include_index_expressions=True)
    _table(fixture, reference, metadata)


def read_catalog_object(
    reader: CatalogReader, reference: CatalogReference, *, version: str | int | None = None,
) -> CatalogObjectDefinition:
    """Normalize a table, a view's table-shaped contract or a sequence for separate installation."""
    if reference.kind not in {"Table", "View", "Sequence"}:
        raise ValueError(f"No catalog DDL for {reference.kind}")
    provider = get_provider(reader.provider)
    fixture = _Fixture(provider, provider.resolve_version(version), scope_indexes=True)
    if reference.kind == "Sequence" and not provider.supports_sequences(fixture.version):
        raise CatalogError(f"Sequences are unavailable at {provider.name} {fixture.version}")
    _read_catalog_definition(fixture, reader, reference)
    if reference.kind == "View":
        fixture.notes.append(f"{reference.schema}.{reference.name}: view exposed as a table with its catalog columns")
    if reference.kind == "Sequence" and not fixture.sequences:
        raise CatalogError("Sequence options could not be represented")
    return CatalogObjectDefinition(
        tuple(fixture.schemas.values()), tuple(fixture.ddl), tuple(fixture.sequences), tuple(fixture.notes),
    )


def render_catalog_fixture(
    reader: CatalogReader, database_name: str = "", *, version: str | int | None = None,
    schemas: Iterable[str] = (), objects: Iterable[str] = (), engine: str = "legacy",
) -> str:
    """Read and render the table and sequence definitions selected from a catalog."""
    profile = get_provider(reader.provider)
    fixture = _Fixture(profile, profile.resolve_version(version))
    references = select_references(
        reader.references(database_name), kinds=frozenset({"Table", "Sequence"}), schemas=schemas,
        objects=objects, description="tables or sequences",
    )
    for reference in references:
        try:
            _read_catalog_definition(fixture, reader, reference)
        except Exception as error:
            raise CatalogError(f"Could not export '{reference.schema}.{reference.name}' ({reference.kind})") from error

    declarations = (
        ("SCHEMAS", tuple(fixture.schemas.values())), ("SCHEMA_DDL", tuple(fixture.ddl)),
        ("SEQUENCES", tuple(fixture.sequences)), ("FIXTURE_NOTES", tuple(fixture.notes)),
    )
    body = "\n\n".join(f"{name} = {pformat(value, width=99)}" for name, value in declarations)
    return (
        '"""In-memory fixture exported from a database catalog."""\n\n'
        "from dbsqllikemem import Database\n"
        "from dbsqllikemem.catalog_generator import load_catalog_fixture\n\n\n"
        f"{body}\n\n\n"
        "def create_database() -> Database:\n"
        '    """Create the in-memory database populated with catalog definitions."""\n'
        f"    return load_catalog_fixture({profile.name!r}, {fixture.version!r}, SCHEMAS, SCHEMA_DDL, SEQUENCES, engine={engine!r})\n"
    )


def generate_remote_fixture(
    provider: str, connection_string: str, *, database_name: str = "", version: str | int | None = None,
    schemas: Iterable[str] = (), objects: Iterable[str] = (), engine: str = "legacy",
) -> str:
    """Read an external catalog once and generate Python source without connection secrets."""
    profile = get_provider(provider)
    version = profile.resolve_version(version)
    if profile.name == "sqlite":
        raise ValueError("Use the local SQLite fixture generator for SQLite files")
    name = profile.name
    connection, style, database_name = connect_catalog(name, connection_string, database_name)
    with closing(connection):
        options = {"version": version, "schemas": schemas, "objects": objects}
        if engine != "legacy":
            options["engine"] = engine
        return render_catalog_fixture(
            CatalogReader(connection, name, style), database_name, **options
        )


def apply_catalog_object(
    connection: Connection, provider: str, schemas: tuple[str, ...], ddl: tuple[str, ...],
    sequences: tuple[tuple[str, int, int], ...],
    *,
    procedure: ProcedureDef | None = None,
    function: FunctionDef | None = None,
) -> None:
    """Install one generated object's normalized definition in an existing fixture."""
    if connection._closed:
        raise sqlite3.ProgrammingError("Connection is closed")
    provider_name = getattr(connection.database.provider, "name", connection.database.provider)
    if provider_name != provider:
        raise ValueError(f"The catalog object requires a {provider} fixture")
    supports_sequences = getattr(connection.database.provider, "supports_sequences", None)
    if sequences and supports_sequences is not None and not supports_sequences(connection.version):
        raise sqlite3.NotSupportedError(f"Sequences are unavailable at {provider} {connection.version}")
    for schema in schemas:
        connection.database.add_schema(schema, if_not_exists=True)
    native = not hasattr(connection, "_raw")
    if ddl and native:
        connection.executescript("\n".join(ddl))
    elif ddl:
        connection._sync_schemas()
        raw = connection._raw
        savepoint = f"dbslm_catalog_{uuid4().hex}"
        raw.execute(f"SAVEPOINT {savepoint}").close()
        try:
            for statement in ddl:
                raw.execute(statement).close()
            raw.execute(f"RELEASE SAVEPOINT {savepoint}").close()
        except BaseException:
            if raw.in_transaction:
                raw.execute(f"ROLLBACK TO SAVEPOINT {savepoint}").close()
                raw.execute(f"RELEASE SAVEPOINT {savepoint}").close()
            raise
    for name, start, increment in sequences:
        connection.database.register_sequence(name, start=start, increment=increment)
    if procedure is not None:
        connection.database.add_procedure(procedure)
    if function is not None:
        connection.database.add_function(function)


def load_catalog_fixture(
    provider: str, version: str, schemas: tuple[str, ...], ddl: tuple[str, ...],
    sequences: tuple[tuple[str, int, int], ...], *, engine: str = "legacy",
) -> Database:
    """Apply normalized catalog DDL and sequences using the ordinary in-memory database."""
    if engine != "legacy":
        if engine != "native":
            raise ValueError(f"Unsupported database engine {engine!r}")
        from .engine import NativeDatabase

        database = NativeDatabase(provider, version)
        try:
            for schema in schemas:
                database.add_schema(schema, if_not_exists=True)
            for name, start, increment in sequences:
                database.register_sequence(name, start=start, increment=increment)
            with database.session() as connection:
                connection.executescript("\n".join(ddl))
        except BaseException:
            database.close()
            raise
        return database

    database = Database(provider, version)
    try:
        for schema in schemas:
            database.add_schema(schema)
        for name, start, increment in sequences:
            database.register_sequence(name, start=start, increment=increment)
        with database.session() as connection:
            connection.begin()
            for statement in ddl:
                connection._raw.execute(statement).close()
    except BaseException:
        database.close()
        raise
    return database
