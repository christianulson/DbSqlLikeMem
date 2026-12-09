"""Version profiles for mariadb."""

from ..scalar_functions.mariadb import registration
from ._profile import Provider


PROFILE = Provider(
    name="mariadb",
    function_ddl_style="inline",
    versions=("10.3", "10.5", "10.6", "10.8", "11.0"),
    dialect="mysql",
    sequence_min_version=(10, 3),
    scalar_functions=registration.functions,
    version_gates=(
        (r"\bRETURNING\b", (10, 5)),
        (r"\bJSON_TABLE\s*\(", (10, 6)),
    ),
)
