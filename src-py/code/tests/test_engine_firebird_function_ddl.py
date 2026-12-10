"""Firebird scalar FUNCTION DDL scenarios ported from the C# tests."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import (
    NativeDatabase,
    ProgrammingError,
    UnsupportedFeatureError,
)


class FirebirdFunctionDdlTests(unittest.TestCase):
    def test_create_function_follows_version_gate(self) -> None:
        create = (
            "CREATE FUNCTION fn_users(baseValue INT, incrementValue INT) "
            "RETURNS INT AS BEGIN RETURN baseValue + incrementValue; END"
        )
        for version in ("2.1", "2.5"):
            with self.subTest(version=version):
                with NativeDatabase("firebird", version=version) as database, database.session() as connection:
                    with self.assertRaises(UnsupportedFeatureError) as failure:
                        connection.execute(create)
                    self.assertIn("CREATE FUNCTION", str(failure.exception))
        with NativeDatabase("firebird", version="3.0") as database, database.session() as connection:
            connection.execute(create)
            self.assertEqual(
                42,
                connection.execute(
                    "SELECT fn_users(40, 2) FROM RDB$DATABASE"
                ).fetchone()[0],
            )
            connection.execute("DROP FUNCTION IF EXISTS fn_users")
            with self.assertRaises(ProgrammingError) as failure:
                connection.execute(
                    "SELECT fn_users(40, 2) FROM RDB$DATABASE"
                )
            self.assertIn("FN_USERS", str(failure.exception))

    def test_function_default_parameter_is_used(self) -> None:
        for declaration in (
            "incrementValue INT DEFAULT 2",
            "incrementValue INT = 2",
        ):
            with self.subTest(declaration=declaration):
                with NativeDatabase("firebird", version="3.0") as database, database.session() as connection:
                    connection.execute(
                        "CREATE FUNCTION fn_users(baseValue INT, "
                        f"{declaration}) RETURNS INT AS BEGIN "
                        "RETURN baseValue + incrementValue; END"
                    )
                    self.assertEqual(
                        42,
                        connection.execute(
                            "SELECT fn_users(40) FROM RDB$DATABASE"
                        ).fetchone()[0],
                    )
                    self.assertEqual(
                        43,
                        connection.execute(
                            "SELECT fn_users(40, 3) FROM RDB$DATABASE"
                        ).fetchone()[0],
                    )

    def test_create_or_replace_is_rejected_and_alter_replaces(self) -> None:
        with NativeDatabase("firebird", version="3.0") as database, database.session() as connection:
            connection.execute(
                "CREATE FUNCTION fn_users(baseValue INT) RETURNS INT "
                "AS BEGIN RETURN baseValue; END"
            )
            with self.assertRaises(UnsupportedFeatureError) as failure:
                connection.execute(
                    "CREATE OR REPLACE FUNCTION fn_users(baseValue INT) "
                    "RETURNS INT AS BEGIN RETURN baseValue + 1; END"
                )
            self.assertIn(
                "CREATE OR REPLACE FUNCTION", str(failure.exception)
            )
            connection.execute(
                "CREATE OR ALTER FUNCTION fn_users(baseValue INT) "
                "RETURNS INT AS BEGIN RETURN baseValue + 1; END"
            )
            self.assertEqual(
                2,
                connection.execute(
                    "SELECT fn_users(1) FROM RDB$DATABASE"
                ).fetchone()[0],
            )

    def test_create_or_replace_function_is_rejected_on_sqlserver(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE FUNCTION dbo.adjust(value INT) RETURNS INT "
                "AS BEGIN RETURN value + 1; END"
            )
            with self.assertRaises(UnsupportedFeatureError) as failure:
                connection.execute(
                    "CREATE OR REPLACE FUNCTION dbo.adjust(value INT) "
                    "RETURNS INT AS BEGIN RETURN value + 2; END"
                )
            self.assertIn(
                "CREATE OR REPLACE FUNCTION", str(failure.exception)
            )
            connection.execute(
                "CREATE OR ALTER FUNCTION dbo.adjust(value INT) "
                "RETURNS INT AS BEGIN RETURN value + 2; END"
            )
            self.assertEqual(
                3,
                connection.execute("SELECT dbo.adjust(1)").fetchone()[0],
            )

    def test_gen_id_sequence_semantics(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE SEQUENCE seq_gen START WITH 10 INCREMENT BY 10"
            )
            self.assertEqual(
                1,
                connection.execute(
                    "SELECT GEN_ID(seq_gen, 1) FROM RDB$DATABASE"
                ).fetchone()[0],
            )
            self.assertEqual(
                1,
                connection.execute(
                    "SELECT GEN_ID(seq_gen, 0) FROM RDB$DATABASE"
                ).fetchone()[0],
            )
            self.assertEqual(
                11,
                connection.execute(
                    "SELECT NEXT VALUE FOR seq_gen FROM RDB$DATABASE"
                ).fetchone()[0],
            )


if __name__ == "__main__":
    unittest.main()
