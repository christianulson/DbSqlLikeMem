"""MariaDB SOUNDS LIKE, sequences and _ROWID scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class MariaDbMiscTests(unittest.TestCase):
    def test_sounds_like_uses_soundex(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            self.assertEqual(
                [(1, 0)],
                connection.execute(
                    "SELECT "
                    "CASE WHEN 'Robert' SOUNDS LIKE 'Rupert' "
                    "THEN 1 ELSE 0 END, "
                    "CASE WHEN 'Robert' SOUNDS LIKE 'XYZ' "
                    "THEN 1 ELSE 0 END"
                ).fetchall(),
            )

    def test_sequence_families(self) -> None:
        with NativeDatabase("mariadb", version="10.3") as database, database.session() as connection:
            connection.execute(
                "CREATE SEQUENCE seq_users START WITH 10 INCREMENT BY 2"
            )
            self.assertEqual(
                [(10,)],
                connection.execute("SELECT NEXT VALUE FOR seq_users").fetchall(),
            )
            self.assertEqual(
                [(10,)],
                connection.execute(
                    "SELECT PREVIOUS VALUE FOR seq_users"
                ).fetchall(),
            )

    def test_insert_with_sequence_expressions(self) -> None:
        with NativeDatabase("mariadb", version="10.3") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20))"
            )
            connection.execute(
                "CREATE SEQUENCE seq_users START WITH 20 INCREMENT BY 5"
            )
            self.assertEqual(
                2,
                connection.execute(
                    "INSERT INTO users VALUES "
                    "(NEXT VALUE FOR seq_users, 'Ana'), "
                    "(NEXT VALUE FOR seq_users, 'Bia')"
                ).rowcount,
            )
            self.assertEqual(
                [(20, "Ana"), (25, "Bia")],
                connection.execute(
                    "SELECT id, name FROM users ORDER BY id"
                ).fetchall(),
            )

    def test_rowid_resolves_single_primary_key(self) -> None:
        with NativeDatabase("mariadb", version="10.5") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20))"
            )
            connection.execute(
                "INSERT INTO users VALUES (909, 'RowId')"
            )
            self.assertEqual(
                [(909,)],
                connection.execute(
                    "SELECT _ROWID FROM users WHERE id = 909"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
