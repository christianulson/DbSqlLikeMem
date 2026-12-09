"""Build individual Explorer factories from remote catalog definitions."""

from collections.abc import Iterable
from contextlib import closing
from datetime import date, datetime, time
from decimal import Decimal
import re
from uuid import UUID

from dbsqllikemem import Connection, FunctionDef, FunctionParameter, ProcedureDef, ProcedureParameter
from dbsqllikemem._sql import _mask, compile_function, quote_identifier, strip_comments
from dbsqllikemem.catalog_generator import apply_catalog_object, read_catalog_object
from dbsqllikemem.providers import Provider, get_provider
from dbsqllikemem_metadata_bridge.connectors import connect_catalog

from .catalog import CatalogError, CatalogReader, CatalogReference, select_references
from .definitions import SchemaObject
from .routine_metadata import _dbtype, _function_type, _is_output, _is_return, read_int, read_text


_REMOTE_OBJECT_TYPES = frozenset({"Table", "View", "Procedure", "Function", "Sequence"})
_PROCEDURE_TYPES = {
    "Byte": int, "Int16": int, "Int32": int, "Int64": int, "UInt64": int,
    "Boolean": bool, "Single": float, "Double": float, "Decimal": Decimal,
    "Binary": bytes, "Date": date, "DateTime": datetime, "Time": time,
    "Guid": UUID, "String": str, "Object": object,
}


def install_catalog_procedure(
    connection: Connection,
    provider: str,
    name: str,
    required: tuple[tuple[str, str], ...],
    optional: tuple[tuple[str, str], ...],
    outputs: tuple[tuple[str, str], ...],
    returned: tuple[str, str] | None,
) -> None:
    """Register a generated procedure signature on the caller's fixture."""

    def parameter(item: tuple[str, str]) -> ProcedureParameter:
        return ProcedureParameter(item[0], _PROCEDURE_TYPES.get(item[1], object))

    definition = ProcedureDef(
        name,
        required_in=tuple(map(parameter, required)),
        optional_in=tuple(map(parameter, optional)),
        out_params=tuple(map(parameter, outputs)),
        return_param=parameter(returned) if returned is not None else None,
    )
    apply_catalog_object(connection, provider, (), (), (), procedure=definition)


def _procedure(reader: CatalogReader, reference: CatalogReference) -> SchemaObject:
    params = reference.parameters()
    metadata = reader.query("routine_metadata", **params)
    rows = sorted(reader.query("routine_parameters", **params), key=lambda row: read_int(row, "ordinal"))
    required, optional, outputs = [], [], []
    returned = None
    for row in rows:
        name = read_text(row, "parametername")
        kind = _dbtype(reader.provider, row)
        if _is_return(row):
            returned = (name or "return", kind)
            continue
        parameter = (name or f"p{read_int(row, 'ordinal')}", kind)
        if _is_output(row):
            outputs.append(parameter)
            if "IN" not in read_text(row, "parametermode").upper():
                continue
        target = optional if read_text(row, "defaultvalue") else required
        target.append(parameter)
    if returned is None and metadata and (return_type := read_text(metadata[0], "returntypesql")):
        returned = ("return", _dbtype(reader.provider, {"datatype": return_type, "parametername": "return"}))

    qualified = ".".join(quote_identifier(part) for part in (reference.schema, reference.name) if part)
    args = (reader.provider, qualified, tuple(required), tuple(optional), tuple(outputs), returned)
    body = (
        "from dbsqllikemem_explorer_core.remote_generation import install_catalog_procedure\n"
        f"install_catalog_procedure(connection, {', '.join(map(repr, args))})"
    )
    return SchemaObject(reference.schema, reference.name, reference.kind, (), body)


def _function_expression(source: str, provider: Provider) -> str:
    sql = strip_comments(source, provider).strip()
    clean = _mask(sql, provider)
    if re.match(r"(?is)^(?:(?:CREATE(?:\s+OR\s+(?:ALTER|REPLACE))?|ALTER)\s+)?FUNCTION\b", clean):
        block = re.search(r"(?i)\bBEGIN\b", clean)
        if block is not None:
            if provider.name == "oracle" and not re.search(r"(?i)\b(?:AS|IS)\s*$", clean[:block.start()]):
                raise CatalogError("Oracle routine declarations are unsupported")
            sql = sql[block.start():]
        elif returned := re.search(r"(?i)\bRETURN\b", clean):
            sql = sql[returned.start():]
        else:
            raise CatalogError("The routine definition has no scalar return expression")
        clean = _mask(sql, provider)
    if start := re.match(r"(?is)^(?:(?:AS|IS)\s+)?BEGIN\s+RETURN\b", clean):
        end = re.search(r"(?is)\bEND\s*;?\s*$", clean)
        if end is None:
            raise CatalogError("The function's RETURN block has no closing END")
        sql = sql[start.end():end.start()]
    elif re.match(r"(?is)^(?:(?:AS|IS)\s+)?BEGIN\b", clean):
        raise CatalogError("The function body must contain a single RETURN expression")
    elif start := re.match(r"(?i)^(?:SELECT|RETURN)\b", clean):
        sql = sql[start.end():]
    expression = sql.strip().removesuffix(";").strip()
    if not expression:
        raise CatalogError("The catalog did not expose a scalar function body")
    return expression


def _function(reader: CatalogReader, reference: CatalogReference, version: str) -> SchemaObject:
    args = reference.parameters()
    metadata = reader.query("routine_metadata", **args)
    if len(metadata) > 1:
        raise CatalogError("Overloaded catalog functions require a single unambiguous signature")
    routine = metadata[0] if metadata else {}
    rows = sorted(reader.query("routine_parameters", **args), key=lambda row: read_int(row, "ordinal"))
    source = read_text(routine, "bodysql")
    explicit_defaults = {}
    if reader.provider == "firebird":
        sources = reader.query("function_source", **args)
        source = read_text(sources[0], "bodysql") if sources else ""
        explicit_defaults = {
            read_int(row, "ordinal"): re.sub(r"(?i)^(?:DEFAULT\b|=)\s*", "", read_text(row, "defaultvalue"))
            for row in reader.query("function_defaults", **args)
        }

    parameters = []
    result_type = read_text(routine, "returntypesql")
    for row in rows:
        if _is_return(row):
            result_type = _function_type(reader.provider, row) or result_type
            continue
        if _is_output(row) or any(
            read_text(row, flag).casefold() in {"1", "true", "yes", "y"}
            for flag in ("isvariadic", "isorderbyclause", "isframeclause")
        ):
            raise CatalogError("The routine requires a non-scalar calling convention")
        ordinal = read_int(row, "ordinal")
        name = read_text(row, "parametername")
        if read_text(row, "unnamedparameter").casefold() in {"1", "true", "yes", "y"}:
            name = ""
        default = explicit_defaults.get(ordinal) or read_text(row, "defaultvalue") or None
        if reader.provider == "oracle" and default == "Y":
            raise CatalogError("The Oracle catalog exposed an optional parameter without its default expression")
        parameters.append(FunctionParameter(name or f"p{ordinal}", _function_type(reader.provider, row) or None, default))
    if result_type.upper().startswith(("TABLE", "SETOF")):
        raise CatalogError("Table-returning functions require a different fixture contract")

    profile = get_provider(reader.provider)
    qualified = ".".join(quote_identifier(part) for part in (reference.schema, reference.name) if part)
    expression = _function_expression(source, profile)
    definition = FunctionDef(qualified, expression, tuple(parameters), result_type or None)
    compile_function(definition, profile, version, {}, reference.schema or None)
    code = [f"FunctionParameter({parameter.name!r}, {parameter.type_sql!r}, {parameter.default_sql!r})"
            for parameter in parameters]
    arguments = f"({', '.join(code)},)" if code else "()"
    imports = "FunctionDef, FunctionParameter" if code else "FunctionDef"
    body = (
        f"from dbsqllikemem import {imports}\n"
        "from dbsqllikemem.catalog_generator import apply_catalog_object\n"
        f"definition = FunctionDef({qualified!r}, {expression!r}, {arguments}, {definition.return_type_sql!r})\n"
        f"apply_catalog_object(connection, {profile.name!r}, (), (), (), function=definition)"
    )
    return SchemaObject(reference.schema, reference.name, reference.kind, (), body)


def read_remote_definitions(
    reader: CatalogReader,
    database_name: str = "",
    *,
    version: str | int | None = None,
    schemas: Iterable[str] = (),
    objects: Iterable[str] = (),
) -> tuple[SchemaObject, ...]:
    """Load the selected definitions needed to render remote object factories."""
    profile = get_provider(reader.provider)
    version = profile.resolve_version(version)
    references = select_references(
        reader.references(database_name), kinds=_REMOTE_OBJECT_TYPES, schemas=schemas,
        objects=objects, description="tables, views, procedures, functions or sequences",
    )
    result = []
    for reference in references:
        try:
            if reference.kind == "Procedure":
                result.append(_procedure(reader, reference))
            elif reference.kind == "Function":
                result.append(_function(reader, reference, version))
            else:
                definition = read_catalog_object(reader, reference, version=version)
                args = (profile.name, definition.schemas, definition.ddl, definition.sequences)
                body = (
                    "from dbsqllikemem.catalog_generator import apply_catalog_object\n"
                    f"apply_catalog_object(connection, {', '.join(map(repr, args))})"
                )
                result.append(SchemaObject(
                    reference.schema, reference.name, reference.kind, definition.ddl, body, definition.notes,
                ))
        except Exception as error:
            raise CatalogError(
                f"Could not generate a fixture for '{reference.schema}.{reference.name}' ({reference.kind})",
            ) from error
    return tuple(result)


def load_remote_definitions(
    provider: str,
    connection_string: str,
    *,
    database_name: str = "",
    version: str | int | None = None,
    schemas: Iterable[str] = (),
    objects: Iterable[str] = (),
) -> tuple[str, tuple[SchemaObject, ...]]:
    """Read a remote catalog once and return its name and selected fixture definitions."""
    profile = get_provider(provider)
    if profile.name == "sqlite":
        raise ValueError("Use the SQLite Explorer for local database files")
    version = profile.resolve_version(version)
    connection, style, actual_database = connect_catalog(profile.name, connection_string, database_name)
    with closing(connection):
        definitions = read_remote_definitions(
            CatalogReader(connection, profile.name, style), actual_database,
            version=version, schemas=schemas, objects=objects,
        )
    return actual_database, definitions
