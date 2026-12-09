"""Provider identities and simulated versions."""

from dataclasses import dataclass

from ..scalar_functions import ScalarFunction


@dataclass(frozen=True)
class Provider:
    """Describe version numbers and the upstream SQL parser to use."""

    name: str
    versions: tuple[str, ...]
    dialect: str | None
    aliases: tuple[str, ...] = ()
    default_schema: str | None = None
    sequence_min_version: tuple[int, ...] | None = None
    version_gates: tuple[tuple[str, tuple[int, ...]], ...] = ()
    supports_release_savepoint: bool = True
    release_savepoint_sql_is_noop: bool = False
    scalar_functions: tuple[ScalarFunction, ...] = ()
    function_ddl_style: str | None = None
    function_ddl_min_version: tuple[int, ...] = ()
    supports_replace_function: bool = False

    def resolve_version(self, value: str | int | None) -> str:
        if value is None:
            return self.versions[-1]
        supplied = str(value).strip()
        for version in self.versions:
            if supplied in (version, version.replace(".", "")):
                return version
        supported = ", ".join(self.versions)
        raise ValueError(f"Unsupported {self.name} version {value!r}. Choose {supported}.")

    def supports_sequences(self, version: str) -> bool:
        """Return whether the profile exposes the sequence registry through SQL."""
        return self.sequence_min_version is not None and self.version_number(version) >= self.sequence_min_version

    def supports_function_ddl(self, version: str) -> bool:
        """Match the provider's availability of stored scalar function DDL."""
        return self.function_ddl_style is not None and self.version_number(version) >= self.function_ddl_min_version

    @staticmethod
    def version_number(version: str) -> tuple[int, ...]:
        return tuple(map(int, version.split(".")))
