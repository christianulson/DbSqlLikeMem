"""Extra MariaDB INSERT/REPLACE/RETURNING scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class MariaDbInsertExtraTests(unittest.TestCase):
    def test_insert_set_with_modifiers_and_duplicate_returning(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users "
                "(id INT PRIMARY KEY, name VARCHAR(20), email VARCHAR(40))"
            )
            connection.execute(
                "INSERT INTO users VALUES "
                "(1601, 'Original', 'original@maria.test')"
            )
            self.assertEqual(
                [(1601, "Replacement", "repl@maria.test")],
                connection.execute(
                    "INSERT LOW_PRIORITY INTO users "
                    "SET id = 1601, name = 'Replacement', "
                    "email = 'repl@maria.test' "
                    "ON DUPLICATE KEY UPDATE "
                    "name = VALUES(name), email = VALUES(email) "
                    "RETURNING id, name, email"
                ).fetchall(),
            )

    def test_insert_select_returning_inserted_projection(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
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
                "(1001, 'Ana', 'ana@maria.test'), "
                "(1002, 'Bia', 'bia@maria.test')"
            )
            self.assertEqual(
                [
                    (1001, "Ana", "ana@maria.test"),
                    (1002, "Bia", "bia@maria.test"),
                ],
                connection.execute(
                    "INSERT INTO archive_users (id, name, email) "
                    "SELECT id, name, email FROM source_users "
                    "WHERE id >= 1001 ORDER BY id "
                    "RETURNING id, name, email"
                ).fetchall(),
            )

    def test_insert_partition_value_routes_row(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20)) "
                "PARTITION BY RANGE (id) ("
                "PARTITION p0 VALUES LESS THAN (10), "
                "PARTITION p1 VALUES LESS THAN MAXVALUE)"
            )
            connection.execute(
                "INSERT LOW_PRIORITY INTO users PARTITION (p0) "
                "VALUE (5, 'a')"
            )
            connection.execute(
                "INSERT INTO users PARTITION (p1) VALUE (15, 'b')"
            )
            self.assertEqual(
                [(5,)],
                connection.execute(
                    "SELECT id FROM users PARTITION (p0)"
                ).fetchall(),
            )
            self.assertEqual(
                [(15,)],
                connection.execute(
                    "SELECT id FROM users PARTITION (p1)"
                ).fetchall(),
            )

    def test_replace_set_with_modifiers_returning(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users "
                "(id INT PRIMARY KEY, name VARCHAR(20), email VARCHAR(40))"
            )
            connection.execute(
                "INSERT INTO users VALUES (1, 'old', 'old@maria.test')"
            )
            self.assertEqual(
                [(1, "new")],
                connection.execute(
                    "REPLACE LOW_PRIORITY INTO users "
                    "SET id = 1, name = 'new', "
                    "email = 'new@maria.test' RETURNING id, name"
                ).fetchall(),
            )
            self.assertEqual(
                [(2, "two")],
                connection.execute(
                    "REPLACE DELAYED INTO users "
                    "SET id = 2, name = 'two', "
                    "email = 'two@maria.test' RETURNING id, name"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
