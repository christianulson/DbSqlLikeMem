"""Select the SQL profiles implemented in the Python provider projects."""

from . import db2, firebird, mariadb, mysql, oracle, postgresql, sqlazure, sqlite, sqlserver
from ._profile import Provider


PROVIDERS = (
    mysql.PROFILE, mariadb.PROFILE, firebird.PROFILE, sqlserver.PROFILE,
    sqlazure.PROFILE, oracle.PROFILE, postgresql.PROFILE, sqlite.PROFILE, db2.PROFILE,
)


def get_provider(name: str) -> Provider:
    """Resolve a provider name or common alias."""
    key = name.strip().casefold().replace(" ", "").replace("_", "").replace("-", "")
    for provider in PROVIDERS:
        if key == provider.name or key in provider.aliases:
            return provider
    raise ValueError(f"Unknown provider {name!r}")
