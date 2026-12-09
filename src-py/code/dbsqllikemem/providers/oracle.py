"""Version profiles for oracle."""

from ._profile import Provider


PROFILE = Provider(
    name="oracle",
    function_ddl_style="oracle",
    supports_replace_function=True,
    versions=("7", "8", "9", "10", "11", "12", "18", "19", "21", "23"),
    dialect="oracle",
    sequence_min_version=(7,),
)
