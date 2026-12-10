"""SQL Server table-hint syntax scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class SqlServerTableHintTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
        connection.execute(
            "INSERT INTO users VALUES (1, 'Ana'), (2, 'Bia')"
        )

    def test_bare_hint_after_alias(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT u.id FROM users u (NOLOCK) ORDER BY u.id"
                ).fetchall(),
            )

    def test_with_hints_after_alias(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [("Ana",)],
                connection.execute(
                    "SELECT name FROM users u WITH "
                    "(NOLOCK, INDEX([IX_Users_Name])) WHERE u.id = 1"
                ).fetchall(),
            )

    def test_hints_before_alias(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT u.id FROM users WITH (NOLOCK) u ORDER BY u.id"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
