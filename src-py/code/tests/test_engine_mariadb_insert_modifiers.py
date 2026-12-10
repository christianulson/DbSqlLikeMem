"""MariaDB INSERT/REPLACE modifier scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class MariaDbInsertModifierTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute(
            "CREATE TABLE users "
            "(id INT PRIMARY KEY, name VARCHAR(20), email VARCHAR(40))"
        )

    def test_insert_low_priority_value_returning(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(905, "A")],
                connection.execute(
                    "INSERT LOW_PRIORITY INTO users VALUE "
                    "(905, 'A', 'a@maria.test') RETURNING id, name"
                ).fetchall(),
            )

    def test_insert_and_replace_delayed_value_returning(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(907, "Insert")],
                connection.execute(
                    "INSERT DELAYED INTO users VALUE "
                    "(907, 'Insert', 'i@maria.test') RETURNING id, name"
                ).fetchall(),
            )
            self.assertEqual(
                [(908, "Replace")],
                connection.execute(
                    "REPLACE DELAYED INTO users VALUE "
                    "(908, 'Replace', 'r@maria.test') RETURNING id, name"
                ).fetchall(),
            )

    def test_replace_low_priority_value_replaces_row(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            self._seed(connection)
            connection.execute(
                "INSERT INTO users VALUES (906, 'Old', 'old@maria.test')"
            )
            self.assertEqual(
                [(906, "New")],
                connection.execute(
                    "REPLACE LOW_PRIORITY INTO users VALUE "
                    "(906, 'New', 'new@maria.test') RETURNING id, name"
                ).fetchall(),
            )
            self.assertEqual(
                [(906, "New", "new@maria.test")],
                connection.execute(
                    "SELECT id, name, email FROM users"
                ).fetchall(),
            )

    def test_insert_ignore_high_priority_skips_duplicate(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            self._seed(connection)
            connection.execute(
                "INSERT INTO users VALUES (910, 'Seed', 'seed@maria.test')"
            )
            self.assertEqual(
                [(911, "Fresh")],
                connection.execute(
                    "INSERT HIGH_PRIORITY IGNORE INTO users VALUES "
                    "(910, 'Dup', 'dup@maria.test'), "
                    "(911, 'Fresh', 'fresh@maria.test') "
                    "RETURNING id, name"
                ).fetchall(),
            )
            self.assertEqual(
                [(910, "Seed"), (911, "Fresh")],
                connection.execute(
                    "SELECT id, name FROM users ORDER BY id"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
