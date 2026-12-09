"""Reusable database fixtures for unittest and pytest consumer suites."""

from contextlib import contextmanager
from unittest import TestCase

from .database import Database


@contextmanager
def database_fixture(provider: str = "sqlite", *, version: str | int | None = None, setup=None):
    """Create an isolated database and apply optional schema and seed setup."""
    with Database(provider, version) as database:
        if setup is not None:
            setup(database)
        yield database


class DatabaseTestCase(TestCase):
    """Provide each test with a fresh database and a managed connection."""

    provider = "sqlite"
    version = None

    def setUp(self) -> None:
        super().setUp()
        self.database = self.enterContext(database_fixture(self.provider, version=self.version))
        self.connection = self.database.connect(plan_history=16)
        self.addCleanup(self.connection.close)
