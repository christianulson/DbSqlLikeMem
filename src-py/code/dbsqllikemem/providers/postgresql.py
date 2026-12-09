"""Version profiles for PostgreSQL (Npgsql)."""

from ._profile import Provider


PROFILE = Provider(
    name="postgresql",
    function_ddl_style="postgresql",
    supports_replace_function=True,
    versions=("6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16", "17"),
    dialect="postgres",
    aliases=("npgsql", "postgres"),
    default_schema="public",
    sequence_min_version=(6,),
    version_gates=(
        (r"\bON\s+CONFLICT\b", (9,)),
        (r"\bAS\s+(?:NOT\s+)?MATERIALIZED\b", (12,)),
        (r"\bMERGE\s+INTO\b", (15,)),
    ),
)
