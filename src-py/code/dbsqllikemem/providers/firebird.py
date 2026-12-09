"""Version profiles for firebird."""

from ..scalar_functions.firebird import registration
from ._profile import Provider


PROFILE = Provider(
    name="firebird",
    function_ddl_style="as_return",
    function_ddl_min_version=(3, 0),
    versions=("2.1", "2.5", "3.0", "4.0", "5.0"),
    dialect=None,
    sequence_min_version=(2, 1),
    scalar_functions=registration.functions,
)
