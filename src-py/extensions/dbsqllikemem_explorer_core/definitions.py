"""Represent an Explorer object across local and remote catalogs."""

from dataclasses import dataclass


@dataclass(frozen=True)
class SchemaObject:
    """Identify an object and carry the statements used to create its fixture."""

    schema: str
    name: str
    object_type: str
    statements: tuple[str, ...]
    create_body: str | None = None
    notes: tuple[str, ...] = ()
