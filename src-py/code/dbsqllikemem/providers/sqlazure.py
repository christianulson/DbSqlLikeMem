"""Version profiles for sqlazure."""

from ._profile import Provider


PROFILE = Provider(
    name="sqlazure",
    function_ddl_style="as_return",
    versions=("100", "110", "120", "130", "140", "150", "160", "170"),
    dialect="tsql",
    aliases=("azuresql",),
    default_schema="dbo",
    supports_release_savepoint=False,
    release_savepoint_sql_is_noop=True,
    sequence_min_version=(110,),
)
