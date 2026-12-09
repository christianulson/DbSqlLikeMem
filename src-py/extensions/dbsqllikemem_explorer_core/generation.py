"""Build and write Python object factories using the Explorer generation contracts."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from textwrap import indent

from .definitions import SchemaObject


CONTENT_TOKENS = (
    "ClassName", "ObjectName", "Schema", "ObjectType", "DatabaseType",
    "DatabaseName", "Namespace", "DefinitionSql", "CreateBody", "FixtureNotes",
)
FILENAME_TOKENS = ("NamePascal", "Name", "Type", "Schema", "DatabaseType", "DatabaseName", "Namespace")
DEFAULT_FILENAME = "{NamePascal}{Type}Factory.py"
DEFAULT_TEMPLATE = '''from dbsqllikemem import Connection


def create(connection: Connection) -> None:
    """Create this object in the caller's fixture connection."""
{{CreateBody}}
'''
REMOTE_TEMPLATE = DEFAULT_TEMPLATE.replace(
    "def create(", "FIXTURE_NOTES = {{FixtureNotes}}\n\n\ndef create(",
)

_CONTENT_TOKEN = re.compile(r"\{\{([^{}\r\n]+)\}\}")
_FILENAME_TOKEN = re.compile(r"\{([^{}\r\n]+)\}")
_INVALID_FILENAME = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_WINDOWS_DEVICE = re.compile(r"^(?:con|prn|aux|nul|com[1-9¹²³]|lpt[1-9¹²³])$", re.IGNORECASE)
_METADATA_MARKER = "# DBSqlLikeMem:"


@dataclass(frozen=True)
class ObjectMapping:
    """Determine the directory, name pattern and template for an object type."""

    directory: Path
    file_name_pattern: str = DEFAULT_FILENAME
    template: str = DEFAULT_TEMPLATE
    namespace: str = ""


@dataclass(frozen=True)
class GeneratedFile:
    """Hold the rendered contents and destination of one generation artifact."""

    path: Path
    content: str


@dataclass(frozen=True)
class GenerationPlan:
    """Report missing mappings or hold all artifacts ready to write."""

    missing_mappings: tuple[str, ...]
    files: tuple[GeneratedFile, ...]


def _pascal_case(name: str) -> str:
    parts = re.findall(r"[^\W_]+", name, re.UNICODE)
    converted = "".join(part[:1].upper() + part[1:] for part in parts)
    converted = "".join(character for character in converted if ("_" + character).isidentifier())
    if not converted.isidentifier():
        converted = "Db" + converted
    return converted


def _replace_tokens(template: str, pattern: re.Pattern, values: Mapping[str, str]) -> str:
    tokens = {key.casefold(): value for key, value in values.items()}
    unknown = sorted({match[0] for match in pattern.finditer(template) if match[1].casefold() not in tokens})
    if unknown:
        raise ValueError(f"Unsupported template tokens {', '.join(unknown)}")
    return pattern.sub(lambda match: tokens[match[1].casefold()], template)


def _metadata_header(schema_object: SchemaObject) -> str:
    fields = {"Schema": schema_object.schema, "Object": schema_object.name, "Type": schema_object.object_type}
    header = []
    for key, value in fields.items():
        escaped = value.replace("\\", "\\\\").replace("\r", "\\r").replace("\n", "\\n")
        header.append(f"{_METADATA_MARKER}{key}={escaped}\n")
    return "".join(header)


def _output_path(directory: Path, name: str) -> Path:
    primary_name = name.partition(".")[0]
    if not name.strip() or name.endswith((".", " ")) or _INVALID_FILENAME.search(name) or _WINDOWS_DEVICE.fullmatch(primary_name):
        raise ValueError(f"Invalid generated file name {name!r}")
    return directory.resolve() / name


def build_plan(
    objects: Iterable[SchemaObject],
    mappings: Mapping[str, ObjectMapping] | None,
    *,
    database_type: str,
    database_name: str,
) -> GenerationPlan:
    """Validate mappings, render templates and reject colliding file paths before writing."""
    items = tuple(objects)
    configured = {} if mappings is None else {name.casefold(): mapping for name, mapping in mappings.items()}
    missing = tuple(dict.fromkeys(item.object_type for item in items if item.object_type.casefold() not in configured))
    if missing:
        return GenerationPlan(missing, ())

    files = []
    target_paths = set()
    for item in items:
        mapping = configured[item.object_type.casefold()]
        name_pascal = _pascal_case(item.name)
        context = {
            "Schema": item.schema,
            "DatabaseType": database_type,
            "DatabaseName": database_name,
            "Namespace": mapping.namespace,
        }
        pattern = mapping.file_name_pattern
        file_name = _replace_tokens(
            pattern if pattern.strip() else DEFAULT_FILENAME,
            _FILENAME_TOKEN,
            {**context, "Name": item.name, "NamePascal": name_pascal, "Type": item.object_type},
        )
        path = _output_path(mapping.directory, file_name)
        key = os.path.normcase(os.fspath(path))
        if key in target_paths:
            raise ValueError(f"Multiple objects target {path}. Include the schema or object type in the file name.")
        target_paths.add(key)
        body = item.create_body
        if body is None:
            body = f"for statement in {item.statements!r}:\n    connection.execute(statement).close()"
        content = _replace_tokens(
            mapping.template,
            _CONTENT_TOKEN,
            {
                **context,
                "ClassName": name_pascal + item.object_type + "Factory",
                "ObjectName": item.name,
                "ObjectType": item.object_type,
                "DefinitionSql": repr(item.statements),
                "CreateBody": indent(body, "    "),
                "FixtureNotes": repr(item.notes),
            },
        )
        if not any(line.startswith(_METADATA_MARKER) for line in content.splitlines()):
            content = _metadata_header(item) + content
        files.append(GeneratedFile(path, content))
    return GenerationPlan((), tuple(files))


def write_plan(plan: GenerationPlan) -> tuple[Path, ...]:
    """Stage all output content, then atomically replace each target file."""
    if plan.missing_mappings:
        raise ValueError(f"Missing mappings for {', '.join(plan.missing_mappings)}")
    for file in plan.files:
        if file.path.exists() and not file.path.is_file():
            raise ValueError(f"Output path is not a file: {file.path}")

    staged: list[tuple[Path, Path]] = []
    try:
        for file in plan.files:
            file.path.parent.mkdir(parents=True, exist_ok=True)
            with NamedTemporaryFile(
                mode="w", encoding="utf-8", newline="\r\n", dir=file.path.parent, delete=False,
            ) as stream:
                staged.append((Path(stream.name), file.path))
                stream.write(file.content.replace("\r\n", "\n").replace("\r", "\n"))
        for temporary, target in staged:
            temporary.replace(target)
    finally:
        for temporary, _ in staged:
            temporary.unlink(missing_ok=True)
    return tuple(file.path for file in plan.files)
