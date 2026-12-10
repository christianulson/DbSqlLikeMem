"""SQL Server hash temporary table scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import (
    NativeDatabase,
    TableNotFoundError,
    UnsupportedFeatureError,
)


class SqlServerTemporaryTableTests(unittest.TestCase):
    def test_local_hash_table_lifecycle(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE #tmp (id INT, name VARCHAR(10))"
            )
            connection.execute(
                "INSERT INTO #tmp VALUES (1, 'a'), (2, 'b')"
            )
            self.assertEqual(
                [(1, "a"), (2, "b")],
                connection.execute(
                    "SELECT id, name FROM #tmp ORDER BY id"
                ).fetchall(),
            )
            connection.execute("DROP TABLE #tmp")
            with self.assertRaises(TableNotFoundError):
                connection.execute("SELECT id FROM #tmp").fetchall()

    def test_local_hash_table_is_connection_scoped(self) -> None:
        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                connection.execute("CREATE TABLE #local (id INT)")
                connection.execute("INSERT INTO #local VALUES (1)")
            with database.session() as other:
                with self.assertRaises(TableNotFoundError):
                    other.execute("SELECT id FROM #local").fetchall()

    def test_global_hash_table_is_shared_between_sessions(self) -> None:
        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE users (id INT, name VARCHAR(20), tenantid INT)"
                )
                connection.execute(
                    "INSERT INTO users VALUES "
                    "(1, 'John', 10), (2, 'Bob', 10), (3, 'Jane', 20)"
                )
                connection.execute(
                    "CREATE TABLE ##tmp_users AS "
                    "SELECT id, name FROM users WHERE tenantid = 10"
                )
            with database.session() as consumer:
                self.assertEqual(
                    [(1,), (2,)],
                    consumer.execute(
                        "SELECT id FROM ##tmp_users ORDER BY id"
                    ).fetchall(),
                )

    def test_create_temporary_table_variants(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users (id INT, name VARCHAR(20), tenantid INT)"
            )
            connection.execute(
                "INSERT INTO users VALUES "
                "(1, 'John', 10), (2, 'Bob', 10), (3, 'Jane', 20)"
            )
            connection.execute(
                "CREATE TEMPORARY TABLE tmp_users AS "
                "SELECT id, name FROM users WHERE tenantid = 10"
            )
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT id FROM tmp_users ORDER BY id"
                ).fetchall(),
            )
            connection.execute(
                "CREATE TEMPORARY TABLE tmp_explicit "
                "(id INT, name VARCHAR(20)) AS "
                "SELECT id, name FROM users WHERE tenantid = 10"
            )
            self.assertEqual(
                [(1, "John"), (2, "Bob")],
                connection.execute(
                    "SELECT id, name FROM tmp_explicit ORDER BY id"
                ).fetchall(),
            )

    def test_select_into_hash_table(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute(
                "INSERT INTO users VALUES (1, 'a'), (2, 'b')"
            )
            connection.execute(
                "SELECT id, name INTO #copy FROM users WHERE id = 2"
            )
            self.assertEqual(
                [(2, "b")],
                connection.execute(
                    "SELECT id, name FROM #copy"
                ).fetchall(),
            )

    def test_create_or_replace_table_is_rejected(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute(
                    "CREATE OR REPLACE TABLE tmp_bad AS "
                    "SELECT 1 AS id"
                )


if __name__ == "__main__":
    unittest.main()
