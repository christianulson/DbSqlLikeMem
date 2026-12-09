"""Version profiles for sqlite."""

from ._profile import Provider


PROFILE = Provider(
    name="sqlite",
    versions=("3.24", "3.25", "3.33", "3.35", "3.38", "3.40", "3.51"),
    dialect="sqlite",
    aliases=("sqlite3",),
    version_gates=(
        (r"\bOVER\s*\(", (3, 25)),
        (r"\bUPDATE\b.*\bSET\b.*\bFROM\b", (3, 33)),
        (r"\bRETURNING\b|\bAS\s+(?:NOT\s+)?MATERIALIZED\b", (3, 35)),
        (r"->>?", (3, 38)),
        (r"\bNULLS\s+(?:FIRST|LAST)\b", (3, 30)),
        (r"\b(?:RIGHT|FULL)\s+(?:OUTER\s+)?JOIN\b", (3, 40)),
    ),
)
