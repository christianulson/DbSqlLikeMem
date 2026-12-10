"""Firebird EXECUTE BLOCK cursor and parameterized loop scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class FirebirdExecuteBlockLoopTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute("CREATE TABLE numbers (id INT)")
        connection.execute("INSERT INTO numbers VALUES (1), (2), (3)")
        connection.execute(
            "CREATE TABLE loop_out (value INT, label VARCHAR(30))"
        )

    def test_for_select_loop_with_cursor(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                3,
                connection.execute(
                    "EXECUTE BLOCK (tenantId INT = 0) "
                    "RETURNS (counter INT) AS BEGIN "
                    "FOR SELECT id FROM numbers ORDER BY id "
                    "INTO counter AS CURSOR cur DO BEGIN "
                    "INSERT INTO loop_out VALUES (:counter, 'select'); "
                    "END END"
                ).rowcount,
            )
            self.assertEqual(
                [(1, "select"), (2, "select"), (3, "select")],
                connection.execute(
                    "SELECT value, label FROM loop_out ORDER BY value"
                ).fetchall(),
            )

    def test_for_execute_statement_loop_with_cursor(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                3,
                connection.execute(
                    "EXECUTE BLOCK RETURNS (counter INT) AS BEGIN "
                    "FOR EXECUTE STATEMENT "
                    "('SELECT id FROM numbers ORDER BY id') "
                    "INTO counter AS CURSOR cur DO BEGIN "
                    "INSERT INTO loop_out VALUES (:counter, 'execute'); "
                    "END END"
                ).rowcount,
            )
            self.assertEqual(
                [(1, "execute"), (2, "execute"), (3, "execute")],
                connection.execute(
                    "SELECT value, label FROM loop_out ORDER BY value"
                ).fetchall(),
            )

    def test_parameterized_for_execute_statement_loop(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                2,
                connection.execute(
                    "EXECUTE BLOCK RETURNS (counter INT) AS BEGIN "
                    "FOR EXECUTE STATEMENT "
                    "('SELECT id FROM numbers WHERE id >= :min_id "
                    "ORDER BY id') (min_id := 2) "
                    "INTO counter AS CURSOR cur DO BEGIN "
                    "INSERT INTO loop_out VALUES (:counter, 'param'); "
                    "END END"
                ).rowcount,
            )
            self.assertEqual(
                [(2, "param"), (3, "param")],
                connection.execute(
                    "SELECT value, label FROM loop_out ORDER BY value"
                ).fetchall(),
            )

    def test_for_execute_statement_autonomous_loop(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                3,
                connection.execute(
                    "EXECUTE BLOCK (tenantId INT = 0) "
                    "RETURNS (counter INT) AS BEGIN "
                    "FOR EXECUTE STATEMENT "
                    "('SELECT id FROM numbers ORDER BY id') "
                    "WITH AUTONOMOUS TRANSACTION INTO counter DO BEGIN "
                    "INSERT INTO loop_out VALUES (:counter, 'auto'); "
                    "END END"
                ).rowcount,
            )
            self.assertEqual(
                [(1, "auto"), (2, "auto"), (3, "auto")],
                connection.execute(
                    "SELECT value, label FROM loop_out ORDER BY value"
                ).fetchall(),
            )

    def test_for_execute_statement_external_loop(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                2,
                connection.execute(
                    "EXECUTE BLOCK RETURNS (counter INT) AS BEGIN "
                    "FOR EXECUTE STATEMENT "
                    "('SELECT id FROM numbers WHERE id <= 2 ORDER BY id') "
                    "ON EXTERNAL DATA SOURCE 'fb://external-loop' "
                    "AS USER 'SYSDBA' PASSWORD 'masterkey' "
                    "ROLE 'RDB$ADMIN' INTO counter DO BEGIN "
                    "INSERT INTO loop_out VALUES (:counter, 'external'); "
                    "END END"
                ).rowcount,
            )
            self.assertEqual(
                [(1, "external"), (2, "external")],
                connection.execute(
                    "SELECT value, label FROM loop_out ORDER BY value"
                ).fetchall(),
            )

    def test_multi_column_loops(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE pairs (a INT, b VARCHAR(10))"
            )
            connection.execute(
                "INSERT INTO pairs VALUES (1, 'x'), (2, 'y')"
            )
            connection.execute(
                "CREATE TABLE pair_out (a INT, b VARCHAR(20))"
            )
            self.assertEqual(
                2,
                connection.execute(
                    "EXECUTE BLOCK RETURNS (x INT, y VARCHAR(10)) AS BEGIN "
                    "FOR SELECT a, b FROM pairs ORDER BY a INTO x, y DO BEGIN "
                    "INSERT INTO pair_out VALUES (:x, :y); END END"
                ).rowcount,
            )
            self.assertEqual(
                2,
                connection.execute(
                    "EXECUTE BLOCK RETURNS (x INT, y VARCHAR(10)) AS BEGIN "
                    "FOR EXECUTE STATEMENT "
                    "('SELECT a, b FROM pairs ORDER BY a') "
                    "INTO x, y AS CURSOR cur DO BEGIN "
                    "INSERT INTO pair_out VALUES (:x + 10, :y); "
                    "END END"
                ).rowcount,
            )
            self.assertEqual(
                [(1, "x"), (2, "y"), (11, "x"), (12, "y")],
                connection.execute(
                    "SELECT a, b FROM pair_out ORDER BY a, b"
                ).fetchall(),
            )

    def test_execute_statement_into_and_caller_privileges(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE scalar_out (value INT)")
            self.assertEqual(
                1,
                connection.execute(
                    "EXECUTE BLOCK RETURNS (a INT, b INT) AS BEGIN "
                    "EXECUTE STATEMENT 'SELECT 1, 2' INTO :a, :b; "
                    "INSERT INTO scalar_out VALUES (:a + :b); END"
                ).rowcount,
            )
            self.assertEqual(
                1,
                connection.execute(
                    "EXECUTE BLOCK RETURNS (v INT) AS BEGIN "
                    "EXECUTE STATEMENT 'SELECT 7' WITH CALLER PRIVILEGES "
                    "INTO :v; INSERT INTO scalar_out VALUES (:v); END"
                ).rowcount,
            )
            self.assertEqual(
                [(3,), (7,)],
                connection.execute(
                    "SELECT value FROM scalar_out ORDER BY value"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
