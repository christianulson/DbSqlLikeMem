"""Version profiles for mysql."""

from ._profile import Provider


PROFILE = Provider(
    name="mysql",
    function_ddl_style="inline",
    versions=("3.0", "4.0", "5.5", "5.6", "5.7", "8.0", "8.4"),
    dialect="mysql",
    version_gates=(
        (r"\b(?:WITH\s+(?:RECURSIVE\s+)?\w+\s+AS\s*\(|OVER\s*\()", (8, 0)),
    ),
)
