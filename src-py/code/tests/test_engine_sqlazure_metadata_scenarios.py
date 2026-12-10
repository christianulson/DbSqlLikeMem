"""SQL Azure output/metadata/rowcount scenarios ported from the C# behavior tests."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, UnsupportedFeatureError


class SqlAzureMetadataScenarioTests(unittest.TestCase):
    def test_insert_output_returns_inserted_projection(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users (id INT PRIMARY KEY, "
                "name VARCHAR(40), email VARCHAR(80))"
            )
            cursor = connection.execute(
                "INSERT INTO users (id, name, email) OUTPUT inserted.id, "
                "inserted.name AS user_name VALUES "
                "(701, 'Output Insert', 'insert@test.local')"
            )
            self.assertEqual(
                [(701, "Output Insert")],
                cursor.fetchall(),
            )
            self.assertEqual(
                ["id", "user_name"],
                [column[0] for column in cursor.description],
            )
            self.assertEqual(
                [(701, "Output Insert", "insert@test.local")],
                connection.execute(
                    "SELECT id, name, email FROM users"
                ).fetchall(),
            )

    def test_update_output_returns_deleted_and_inserted(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users (id INT PRIMARY KEY, "
                "name VARCHAR(40), email VARCHAR(80))"
            )
            connection.execute(
                "INSERT INTO users VALUES "
                "(702, 'Before Update', 'before@test.local')"
            )
            cursor = connection.execute(
                "UPDATE users SET name = 'After Update' OUTPUT "
                "deleted.name AS old_name, inserted.name AS new_name "
                "WHERE id = 702"
            )
            self.assertEqual(
                [("Before Update", "After Update")],
                cursor.fetchall(),
            )
            self.assertEqual(
                ["old_name", "new_name"],
                [column[0] for column in cursor.description],
            )

    def test_delete_output_returns_deleted_snapshot(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users (id INT PRIMARY KEY, "
                "name VARCHAR(40), email VARCHAR(80))"
            )
            connection.execute(
                "INSERT INTO users VALUES (703, 'To Delete', 'delete@test.local')"
            )
            cursor = connection.execute(
                "DELETE FROM users OUTPUT deleted.id, deleted.name "
                "WHERE id = 703"
            )
            self.assertEqual([(703, "To Delete")], cursor.fetchall())
            self.assertEqual(
                [],
                connection.execute("SELECT id FROM users").fetchall(),
            )

    def test_unpivot_expands_rows_and_skips_nulls(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users (id INT, name VARCHAR(40), email VARCHAR(80))"
            )
            connection.execute(
                "INSERT INTO users VALUES "
                "(871, 'Ana', 'ana@example.com'), (872, 'Bia', NULL)"
            )
            self.assertEqual(
                [
                    (871, "Email", "ana@example.com"),
                    (871, "Name", "Ana"),
                    (872, "Name", "Bia"),
                ],
                connection.execute(
                    "SELECT up.Id AS UserId, up.FieldName AS FieldName, "
                    "up.FieldValue AS FieldValue "
                    "FROM (SELECT Id, Name, Email FROM users "
                    "WHERE Id IN (871, 872)) src "
                    "UNPIVOT (FieldValue FOR FieldName IN (Name, Email)) up "
                    "ORDER BY up.Id, up.FieldName"
                ).fetchall(),
            )

    def test_unpivot_preserves_source_type_and_nullability(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            cursor = connection.execute(
                "SELECT up.Id, up.FieldName, up.FieldValue "
                "FROM (SELECT 1 AS Id, "
                "CAST('Ana' AS NVARCHAR(50)) AS Name, "
                "CAST('ana@example.com' AS NVARCHAR(100)) AS Email) src "
                "UNPIVOT (FieldValue FOR FieldName IN (Name, Email)) up"
            )
            self.assertEqual(
                (int, str, str),
                tuple(column[1] for column in cursor.description),
            )
            self.assertFalse(cursor.description[1][-1])
            self.assertFalse(cursor.description[2][-1])
            mixed = connection.execute(
                "SELECT up.Id, up.FieldValue "
                "FROM (SELECT 1 AS Id, "
                "CAST('Ana' AS NVARCHAR(50)) AS Name, "
                "CAST(42 AS INT) AS Score) src "
                "UNPIVOT (FieldValue FOR FieldName IN (Name, Score)) up"
            )
            self.assertIs(object, mixed.description[1][1])
            self.assertEqual(
                [(1, "Ana"), (1, 42)],
                mixed.fetchall(),
            )

    def test_pivot_preserves_copied_column_type(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            cursor = connection.execute(
                "SELECT p.Category, p.T10 FROM ("
                "SELECT CAST('A' AS NVARCHAR(10)) AS Category, "
                "10 AS TenantId, CAST(2.0 AS FLOAT) AS Amount "
                "UNION ALL SELECT CAST('A' AS NVARCHAR(10)), 10, "
                "CAST(4.0 AS FLOAT)) src "
                "PIVOT (MAX(Amount) FOR TenantId IN (10 AS T10)) p"
            )
            self.assertEqual(
                (str, float),
                tuple(column[1] for column in cursor.description),
            )
            self.assertEqual([("A", 4.0)], cursor.fetchall())

    def test_found_rows_is_rejected_and_rowcount_is_supported(self) -> None:
        for provider in ("sqlserver", "sqlazure"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE users (id INT, name VARCHAR(20))"
                    )
                    connection.execute(
                        "INSERT INTO users VALUES (131, 'RowCount A'), "
                        "(132, 'RowCount B')"
                    )
                    with self.assertRaises(UnsupportedFeatureError) as failure:
                        connection.execute("SELECT FOUND_ROWS()")
                    self.assertIn(
                        "FOUND_ROWS", str(failure.exception)
                    )
                    cursor = connection.execute(
                        "SELECT TOP 1 name FROM users ORDER BY id; "
                        "SELECT ROWCOUNT()"
                    )
                    self.assertEqual([("RowCount A",)], cursor.fetchall())
                    self.assertTrue(cursor.nextset())
                    self.assertEqual([(1,)], cursor.fetchall())
                    cursor = connection.execute(
                        "SELECT TOP 1 name FROM users ORDER BY id; "
                        "SELECT @@ROWCOUNT"
                    )
                    self.assertEqual([("RowCount A",)], cursor.fetchall())
                    self.assertTrue(cursor.nextset())
                    self.assertEqual([(1,)], cursor.fetchall())

    def test_batch_rowcount_after_transaction_commands(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            for sql in (
                "BEGIN TRANSACTION; SELECT @@ROWCOUNT;",
                "BEGIN TRANSACTION; SAVEPOINT sp1; "
                "RELEASE SAVEPOINT sp1; SELECT @@ROWCOUNT;",
            ):
                with self.subTest(sql=sql):
                    cursor = connection.execute(sql)
                    while cursor.description is None and cursor.nextset():
                        pass
                    self.assertEqual([(0,)], cursor.fetchall())
                    connection.rollback()


if __name__ == "__main__":
    unittest.main()
