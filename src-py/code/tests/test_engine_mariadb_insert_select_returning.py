"""MariaDB INSERT/REPLACE ... SELECT ... RETURNING scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class MariaDbInsertSelectReturningTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute(
            "CREATE TABLE source_users "
            "(id INT PRIMARY KEY, name VARCHAR(20), email VARCHAR(40))"
        )
        connection.execute(
            "CREATE TABLE archive_users "
            "(id INT PRIMARY KEY, name VARCHAR(20), email VARCHAR(40))"
        )
        connection.execute(
            "INSERT INTO source_users VALUES "
            "(1101, 'Ana', 'ana@maria.test'), "
            "(1102, 'Bia', 'bia@maria.test')"
        )
        connection.execute(
            "INSERT INTO archive_users VALUES "
            "(1101, 'Legacy', 'legacy@maria.test')"
        )

    def test_insert_select_on_duplicate_returning_order(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [
                    (1101, "Ana", "ana@maria.test"),
                    (1102, "Bia", "bia@maria.test"),
                ],
                connection.execute(
                    "INSERT INTO archive_users (id, name, email) "
                    "SELECT id, name, email FROM source_users "
                    "WHERE id >= 1101 ORDER BY id "
                    "ON DUPLICATE KEY UPDATE "
                    "name = VALUES(name), email = VALUES(email) "
                    "RETURNING id, name, email"
                ).fetchall(),
            )

    def test_replace_select_returning_order(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [
                    (1101, "Ana", "ana@maria.test"),
                    (1102, "Bia", "bia@maria.test"),
                ],
                connection.execute(
                    "REPLACE INTO archive_users (id, name, email) "
                    "SELECT id, name, email FROM source_users "
                    "WHERE id >= 1101 ORDER BY id "
                    "RETURNING id, name, email"
                ).fetchall(),
            )

    def test_insert_ignore_select_returns_only_inserted(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1102, "Bia", "bia@maria.test")],
                connection.execute(
                    "INSERT IGNORE INTO archive_users (id, name, email) "
                    "SELECT id, name, email FROM source_users "
                    "WHERE id >= 1101 ORDER BY id "
                    "RETURNING id, name, email"
                ).fetchall(),
            )
            self.assertEqual(
                [(1101, "Legacy"), (1102, "Bia")],
                connection.execute(
                    "SELECT id, name FROM archive_users ORDER BY id"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
