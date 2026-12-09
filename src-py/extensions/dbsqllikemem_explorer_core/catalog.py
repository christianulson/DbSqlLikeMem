"""Read C# Explorer catalog objects through DB-API connections."""

from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass
import re

from .catalogs import CATALOGS
from .routine_metadata import read_int, read_text, routine_details


_MARKER = re.compile(r"(?<![@:])[@:](databaseName|schemaName|objectName)\b", re.IGNORECASE)
_OBJECT_TYPES = {kind.casefold(): kind for kind in ("Table", "View", "Sequence", "Procedure", "Function")}
_TABLE_DETAILS = ("object_columns", "primary_key", "indexes", "foreign_keys", "triggers")
_MYSQL_INDEX_COLUMNS = (
    "SELECT INDEX_NAME AS IndexName, NON_UNIQUE AS NonUnique, COLUMN_NAME AS ColumnName, "
    "SEQ_IN_INDEX AS Seq, EXPRESSION AS IndexExpression FROM INFORMATION_SCHEMA.STATISTICS "
    "WHERE TABLE_SCHEMA=@schemaName AND TABLE_NAME=@objectName ORDER BY INDEX_NAME, SEQ_IN_INDEX"
)
_MARIADB_SEQUENCE_DDL = re.compile(
    r"^\s*CREATE\s+SEQUENCE\s+(?:\x60(?:\x60\x60|[^\x60])*\x60(?:\.\x60(?:\x60\x60|[^\x60])*\x60)?|\S+)\s+(.+)$",
    re.IGNORECASE | re.DOTALL,
)


class CatalogError(Exception):
    """Report an Explorer failure using context safe to show to the caller."""


@dataclass(frozen=True)
class CatalogReference:
    """Identify a catalog object independently of its details and output format."""

    schema: str
    name: str
    kind: str

    def parameters(self) -> dict[str, str]:
        return {"schemaName": self.schema, "objectName": self.name}


def select_references(
    references: Iterable[CatalogReference], *, kinds: frozenset[str], schemas: Iterable[str] = (),
    objects: Iterable[str] = (), description: str = "objects",
) -> tuple[CatalogReference, ...]:
    """Resolve qualified or unqualified names before loading any object details."""
    wanted_schemas = {schema.casefold() for schema in schemas}
    wanted_objects = {name.casefold() for name in objects}
    selected = []
    matches = set()
    found_schemas = set()
    for reference in references:
        schema = reference.schema.casefold()
        if reference.kind not in kinds or (wanted_schemas and schema not in wanted_schemas):
            continue
        found_schemas.add(schema)
        overlap = {reference.name.casefold(), f"{schema}.{reference.name}".casefold()} & wanted_objects
        if wanted_objects and not overlap:
            continue
        matches.update(overlap)
        selected.append(reference)
    if missing := wanted_schemas - found_schemas:
        raise CatalogError(f"Catalog schemas without {description}: {', '.join(sorted(missing))}")
    if missing := wanted_objects - matches:
        raise CatalogError(f"Catalog {description} not found: {', '.join(sorted(missing))}")
    return tuple(sorted(selected, key=lambda item: (item.schema, item.kind, item.name)))


def _bind_query(sql: str, parameters: dict, style: str) -> tuple[str, tuple]:
    """Convert catalog placeholders to the selected driver's bind syntax."""
    sql = sql.strip().removesuffix(";")
    values = []
    lookup = {key.casefold(): value for key, value in parameters.items()}

    def bind(match: re.Match) -> str:
        values.append(lookup[match[1].casefold()])
        if style == "numeric":
            return f":{len(values)}"
        return "%s" if style == "format" else "?"

    if style == "format" and _MARKER.search(sql):
        sql = sql.replace("%", "%%")
    return _MARKER.sub(bind, sql), tuple(values)


def _query(connection, sql: str, parameters: dict, style: str) -> list[dict]:
    statement, values = _bind_query(sql, parameters, style)
    with closing(connection.cursor()) as cursor:
        if values:
            cursor.execute(statement, values)
        else:
            cursor.execute(statement)
        columns = tuple(str(column[0]).casefold() for column in cursor.description)
        result = []
        for row in cursor.fetchall():
            materialized = {}
            for key, value in zip(columns, row, strict=True):
                if key in {"bodysql", "defaultvalue"} and callable(getattr(value, "read", None)):
                    value = value.read()
                materialized[key] = value
            result.append(materialized)
        return result


def _table_details(rows: dict[str, list[dict]], schema: str) -> dict:
    columns = [
        {
            "name": read_text(row, "columnname"),
            "dataType": read_text(row, "datatype"),
            "isNullable": read_text(row, "isnullable").casefold() in {"1", "true", "yes", "y"},
            "ordinalPosition": read_int(row, "ordinal"),
        }
        for row in rows["object_columns"] if read_text(row, "columnname")
    ]
    foreign_keys = [
        {
            "name": read_text(row, "columnname"),
            "referencedSchema": read_text(row, "refschema") or schema,
            "referencedTable": read_text(row, "reftable"),
        }
        for row in rows["foreign_keys"]
        if all(read_text(row, key) for key in ("columnname", "reftable", "refcolumn"))
    ]
    details = {}
    if columns:
        details["columns"] = sorted(columns, key=lambda item: (item["ordinalPosition"], item["name"].casefold()))
    if foreign_keys:
        details["foreignKeys"] = sorted(foreign_keys, key=lambda item: item["name"].casefold())
    return details


def _sequence_details(rows: list[dict]) -> dict:
    if not rows:
        return {}
    metadata = {
        field: value
        for field in ("startValue", "incrementBy", "currentValue")
        if (value := read_text(rows[0], field))
    }
    return {"sequenceMetadata": metadata} if metadata else {}


class CatalogReader:
    """Read ordered catalog objects and the detail fields used by the Explorer."""

    def __init__(self, connection, provider: str, paramstyle: str):
        if paramstyle not in {"format", "numeric", "qmark"}:
            raise ValueError(f"Unsupported catalog parameter style {paramstyle!r}")
        self.connection = connection
        self.provider = provider
        self.paramstyle = paramstyle
        self.queries = CATALOGS[provider]

    def query(self, kind: str, **parameters) -> list[dict]:
        """Run a fixed query from this provider's catalog."""
        return self.query_sql(self.queries[kind], **parameters)

    def query_sql(self, sql: str, **parameters) -> list[dict]:
        """Use the same bindings for a provider-specific catalog projection."""
        return _query(self.connection, sql, parameters, self.paramstyle)

    def sequence_metadata(self, reference: CatalogReference) -> list[dict]:
        """Read the initial value, increment and current value for a sequence."""
        try:
            return self.query("sequence_metadata", **reference.parameters())
        except Exception as error:
            if self.provider != "mariadb" or not error.args or error.args[0] not in {1109, 1146}:
                raise
        # Servers without INFORMATION_SCHEMA.SEQUENCES expose the settings in
        # SHOW CREATE SEQUENCE. Reading that DDL never advances the sequence.
        qualified = ".".join(chr(96) + part.replace(chr(96), chr(96) * 2) + chr(96) for part in (reference.schema, reference.name))
        rows = self.query_sql(f"SHOW CREATE SEQUENCE {qualified}")
        if not rows:
            return []
        ddl = read_text(rows[0], "create sequence") or read_text(rows[0], "create table")
        clause = _MARIADB_SEQUENCE_DDL.fullmatch(ddl)
        if clause is None:
            raise CatalogError("MariaDB returned an unrecognized sequence definition")
        return [{
            key: match[1]
            for key, expression in (
                ("startvalue", r"\bSTART\s+WITH\s+([+-]?[0-9]+)\b"),
                ("incrementby", r"\bINCREMENT\s+BY\s+([+-]?[0-9]+)\b"),
            )
            if (match := re.search(expression, clause[1], re.IGNORECASE))
        }]

    def references(self, database_name: str = "") -> list[CatalogReference]:
        """List object identities so callers can select what details to read."""
        if self.provider in {"mysql", "mariadb"} and not database_name:
            database_rows = _query(self.connection, "SELECT DATABASE() AS DatabaseName", {}, self.paramstyle)
            database_name = read_text(database_rows[0], "databasename") if database_rows else ""
            if not database_name:
                raise CatalogError("Select a database to list MySQL or MariaDB objects")

        try:
            listed = self.query("list_objects", databaseName=database_name)
        except Exception as error:
            raise CatalogError(f"Could not list {self.provider} catalog objects") from error

        references = []
        seen = set()
        for row in listed:
            schema = read_text(row, "schemaname")
            name = read_text(row, "objectname")
            kind = _OBJECT_TYPES.get(read_text(row, "objecttype").casefold())
            if not name or kind is None:
                continue
            reference = CatalogReference(schema, name, kind)
            if reference not in seen:
                references.append(reference)
                seen.add(reference)
        return references

    def table_metadata(
        self, reference: CatalogReference, *, include_triggers: bool = True, include_index_expressions: bool = False,
    ) -> dict[str, list[dict]]:
        """Return catalog rows for columns, keys and indexes before bridge formatting."""
        keys = _TABLE_DETAILS if include_triggers else _TABLE_DETAILS[:-1]
        parameters = reference.parameters()
        result = {}
        for key in keys:
            if key == "indexes" and include_index_expressions and self.provider == "mysql":
                try:
                    result[key] = self.query_sql(_MYSQL_INDEX_COLUMNS, **parameters)
                    continue
                except Exception as error:
                    if not error.args or error.args[0] != 1054:
                        raise
            result[key] = self.query(key, **parameters)
        return result

    def list_objects(self, database_name: str = "") -> list[dict]:
        """Read the bridge payload without encoding names into delimiter strings."""
        objects = []
        for reference in self.references(database_name):
            schema, name, kind = reference.schema, reference.name, reference.kind
            try:
                if kind == "Sequence":
                    details = _sequence_details(self.sequence_metadata(reference))
                elif kind in {"Procedure", "Function"}:
                    parameters = reference.parameters()
                    details = routine_details(
                        self.provider, kind, self.query("routine_metadata", **parameters),
                        self.query("routine_parameters", **parameters),
                    )
                else:
                    details = _table_details(self.table_metadata(reference), schema)
            except Exception as error:
                raise CatalogError(f"Could not load metadata for '{schema}.{name}' ({kind})") from error
            objects.append({"schema": schema, "name": name, "objectType": kind, **details})
        return objects
