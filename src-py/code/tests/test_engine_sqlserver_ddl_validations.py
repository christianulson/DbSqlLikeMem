"""SQL Server DDL validation scenarios for ALTER TABLE and type arguments."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ParseError, UnsupportedFeatureError


class SqlServerDdlValidationTests(unittest.TestCase):
    def test_alter_table_rejects_alias_and_derived_source(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT)")
            for sql in (
                "ALTER TABLE users u ADD extra INT",
                "ALTER TABLE (SELECT id FROM users) x ADD extra INT",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(ParseError):
                        connection.execute(sql)

    def test_empty_and_trailing_type_arguments_are_rejected(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            for sql in (
                "ALTER TABLE users ADD bad VARCHAR()",
                "ALTER TABLE users ADD bad2 VARCHAR(20,)",
                "ALTER TABLE users ADD bad3 DECIMAL(10,)",
                "ALTER TABLE users ADD bad4 DECIMAL(,)",
                "CREATE TABLE bad_t (v VARCHAR())",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(ParseError):
                        connection.execute(sql)

    def test_sequence_ddl_follows_version_gate(self) -> None:
        for version in ("2008",):
            with self.subTest(version=version):
                with NativeDatabase("sqlserver", version=version) as database, database.session() as connection:
                    for sql in (
                        "CREATE SEQUENCE seq_x START WITH 1",
                        "DROP SEQUENCE seq_x",
                        "ALTER SEQUENCE seq_x RESTART WITH 1",
                    ):
                        with self.subTest(sql=sql):
                            with self.assertRaises(
                                UnsupportedFeatureError
                            ) as failure:
                                connection.execute(sql)
                            self.assertIn(
                                "sequence",
                                str(failure.exception).lower(),
                            )
        with NativeDatabase("sqlserver", version="2012") as database, database.session() as connection:
            connection.execute("CREATE SEQUENCE seq_x START WITH 5")
            connection.execute("ALTER SEQUENCE seq_x RESTART WITH 10")
            connection.execute("DROP SEQUENCE seq_x")

    def test_valid_types_are_still_accepted(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT)")
            connection.execute(
                "ALTER TABLE users ADD good VARCHAR(30)"
            )
            connection.execute(
                "ALTER TABLE users ADD good2 DECIMAL(10,2)"
            )
            connection.execute("INSERT INTO users VALUES (1, 'a', 1.25)")
            self.assertEqual(
                [(1, "a", 1.25)],
                connection.execute(
                    "SELECT id, good, good2 FROM users"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
