"""SQL Server batch row-count semantics around transaction control."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ProcedureDef


class SqlServerRowCountBatchTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute("CREATE TABLE users (id INT, name VARCHAR(30))")
        connection.execute(
            "INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')"
        )

    def _run(self, connection, sql: str) -> list[list[tuple[object, ...]]]:
        cursor = connection.execute(sql)
        results: list[list[tuple[object, ...]]] = []
        while True:
            results.append(cursor.fetchall())
            if not cursor.nextset():
                break
        return results

    def test_transaction_control_resets_rowcount(self) -> None:
        cases = {
            "BEGIN TRANSACTION; SELECT @@ROWCOUNT;": [[], [(0,)]],
            "ROLLBACK; SELECT @@ROWCOUNT;": [[], [(0,)]],
            "BEGIN TRANSACTION; SAVEPOINT sp1; SELECT @@ROWCOUNT;": [
                [],
                [],
                [(0,)],
            ],
            (
                "BEGIN TRANSACTION; SAVEPOINT sp1; "
                "UPDATE users SET name = 'Tmp' WHERE id = 1; "
                "ROLLBACK TO SAVEPOINT sp1; SELECT @@ROWCOUNT;"
            ): [[], [], [], [], [(0,)]],
            (
                "BEGIN TRANSACTION; SAVEPOINT sp1; "
                "RELEASE SAVEPOINT sp1; SELECT @@ROWCOUNT;"
            ): [[], [], [], [(0,)]],
            "UPDATE users SET name = 'After' WHERE id = 1; "
            "COMMIT; SELECT @@ROWCOUNT;": [[], [], [(0,)]],
        }
        for sql, expected in cases.items():
            with self.subTest(sql=sql):
                with NativeDatabase("sqlserver") as database, database.session() as connection:
                    self._seed(connection)
                    self.assertEqual(expected, self._run(connection, sql))

    def test_direct_begin_and_commit_reset_rowcount(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self._seed(connection)
            connection.commit()
            connection.begin()
            self.assertEqual([(0,)], connection.execute("SELECT @@ROWCOUNT").fetchall())
            connection.commit()
            self.assertEqual([(0,)], connection.execute("SELECT @@ROWCOUNT").fetchall())

    def test_mixed_batches_reflect_last_statement(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [[(1,), (2,)], [], [(1,)]],
                self._run(
                    connection,
                    "SELECT id FROM users ORDER BY id; "
                    "UPDATE users SET name = 'Mixed' WHERE id = 1; "
                    "SELECT @@ROWCOUNT;",
                ),
            )
            self.assertEqual(
                [[], [(1,), (2,)], [(2,)]],
                self._run(
                    connection,
                    "UPDATE users SET name = 'Last Select' WHERE id = 1; "
                    "SELECT id FROM users ORDER BY id; SELECT @@ROWCOUNT;",
                ),
            )

    def test_call_resets_rowcount(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            database.add_procedure(ProcedureDef("sp_ping", [], [], [], None))
            self._seed(connection)
            self.assertEqual(
                [[], [(0,)]],
                self._run(connection, "CALL sp_ping(); SELECT @@ROWCOUNT;"),
            )
            self.assertEqual(
                [[], [], [], [(0,)]],
                self._run(
                    connection,
                    "CALL sp_ping(); UPDATE users SET name = 'Call' "
                    "WHERE id = 1; COMMIT; SELECT @@ROWCOUNT;",
                ),
            )


if __name__ == "__main__":
    unittest.main()
