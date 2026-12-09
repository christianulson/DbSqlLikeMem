"""Version profiles for db2."""

from ._profile import Provider


PROFILE = Provider(
    name="db2",
    function_ddl_style="inline",
    supports_replace_function=True,
    versions=("8", "9", "10", "11"),
    dialect=None,
    sequence_min_version=(8,),
)
