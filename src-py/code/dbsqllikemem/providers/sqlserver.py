"""Version profiles for sqlserver."""

from ._profile import Provider


PROFILE = Provider(
    name="sqlserver",
    function_ddl_style="as_return",
    versions=("7", "2000", "2005", "2008", "2012", "2014", "2016", "2017", "2019", "2022"),
    dialect="tsql",
    aliases=("mssql", "tsql"),
    default_schema="dbo",
    supports_release_savepoint=False,
    release_savepoint_sql_is_noop=True,
    sequence_min_version=(2012,),
    version_gates=(
        (r"\bWITH\s+\w+\s+AS\s*\(", (2005,)),
        (r"\bMERGE\s+INTO\b", (2008,)),
        (r"\bNEXT\s+VALUE\s+FOR\b|\bOFFSET\s+\d+\s+ROWS?\b", (2012,)),
    ),
)
