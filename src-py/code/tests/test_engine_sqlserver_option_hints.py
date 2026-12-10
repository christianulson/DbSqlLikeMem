"""SQL Server OPTION query-hint parser scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class SqlServerOptionHintTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute("CREATE TABLE users (id INT)")
        connection.execute("INSERT INTO users VALUES (1), (2)")

    def test_select_with_option_query_hint(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT id FROM users ORDER BY id "
                    "OPTION (MAXDOP 1, RECOMPILE)"
                ).fetchall(),
            )

    def test_union_with_option_query_hint(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT id FROM users UNION "
                    "SELECT id FROM users ORDER BY id "
                    "OPTION (MAXDOP 1)"
                ).fetchall(),
            )

    def test_option_with_join_hint_is_ignored(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT id FROM users ORDER BY id "
                    "OPTION (HASH JOIN)"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
