"""SQL Server/SQL Azure function DDL replacement rules."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, UnsupportedFeatureError


class SqlServerFunctionDdlTests(unittest.TestCase):
    def test_sqlazure_rejects_or_replace_and_accepts_or_alter(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            connection.execute(
                "CREATE FUNCTION dbo.adjust(value INT) RETURNS INT "
                "AS BEGIN RETURN value; END"
            )
            with self.assertRaises(UnsupportedFeatureError) as failure:
                connection.execute(
                    "CREATE OR REPLACE FUNCTION dbo.adjust(value INT) "
                    "RETURNS INT AS BEGIN RETURN value + 1; END"
                )
            self.assertIn(
                "CREATE OR REPLACE FUNCTION", str(failure.exception)
            )
            connection.execute(
                "CREATE OR ALTER FUNCTION dbo.adjust(value INT) "
                "RETURNS INT AS BEGIN RETURN value + 1; END"
            )
            self.assertEqual(
                2,
                connection.execute("SELECT dbo.adjust(1)").fetchone()[0],
            )

    def test_postgresql_and_oracle_accept_or_replace(self) -> None:
        for provider in ("postgresql", "oracle"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE FUNCTION fn_x(v INT) RETURNS INT "
                        "AS BEGIN RETURN v; END"
                    )
                    connection.execute(
                        "CREATE OR REPLACE FUNCTION fn_x(v INT) "
                        "RETURNS INT AS BEGIN RETURN v + 1; END"
                    )
                    self.assertEqual(
                        2,
                        connection.execute("SELECT fn_x(1)").fetchone()[0],
                    )


if __name__ == "__main__":
    unittest.main()
