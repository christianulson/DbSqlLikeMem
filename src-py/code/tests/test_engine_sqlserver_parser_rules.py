"""SQL Server parser rules: sequence helpers and OFFSET ordering."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ProgrammingError, UnsupportedFeatureError


class SqlServerParserRuleTests(unittest.TestCase):
    def test_postgresql_sequence_functions_are_rejected(self) -> None:
        for provider in ("sqlserver", "sqlazure"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE SEQUENCE seq_x START WITH 1")
                    for sql in (
                        "SELECT NEXTVAL('seq_x')",
                        "SELECT CURRVAL('seq_x')",
                        "SELECT SETVAL('seq_x', 30)",
                        "SELECT LASTVAL()",
                    ):
                        with self.subTest(sql=sql):
                            with self.assertRaises(
                                UnsupportedFeatureError
                            ) as failure:
                                connection.execute(sql)
                            self.assertIn(
                                sql.split("(")[0].split()[-1].upper(),
                                str(failure.exception),
                            )

    def test_postgresql_sequence_functions_still_work(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE SEQUENCE seq_x START WITH 1")
            self.assertEqual(
                (1, 1),
                connection.execute(
                    "SELECT NEXTVAL('seq_x'), CURRVAL('seq_x')"
                ).fetchone(),
            )

    def test_offset_requires_order_by(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT)")
            connection.execute("INSERT INTO users VALUES (1), (2)")
            with self.assertRaises(ProgrammingError) as failure:
                connection.execute(
                    "SELECT id FROM users OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY"
                )
            self.assertIn("ORDER BY", str(failure.exception))
            self.assertEqual(
                [(2,)],
                connection.execute(
                    "SELECT id FROM users ORDER BY id "
                    "OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
