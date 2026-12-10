"""PostgreSQL regex family and LOG semantics."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class PostgreSqlRegexAndLogTests(unittest.TestCase):
    def test_regex_family(self) -> None:
        with NativeDatabase("postgresql", version="15") as database, database.session() as connection:
            self.assertEqual(
                [(2, 4, 1)],
                connection.execute(
                    "SELECT REGEXP_COUNT('abc123abc', 'abc'), "
                    "REGEXP_INSTR('abc123abc', '123'), "
                    "REGEXP_LIKE('abc123', '[0-9]+')"
                ).fetchall(),
            )
            self.assertEqual(
                [(["abc", "123"],)],
                connection.execute(
                    "SELECT REGEXP_MATCH("
                    "'abc123', '([a-z]+)([0-9]+)')"
                ).fetchall(),
            )
            self.assertEqual(
                [("abc-abc", ["a", "b", "c"], "123")],
                connection.execute(
                    "SELECT REGEXP_REPLACE('abc123abc', '[0-9]+', '-'), "
                    "REGEXP_SPLIT_TO_ARRAY('a,b;c', '[,;]'), "
                    "REGEXP_SUBSTR('abc123abc', '[0-9]+')"
                ).fetchall(),
            )

    def test_regex_replace_flags(self) -> None:
        with NativeDatabase("postgresql", version="15") as database, database.session() as connection:
            self.assertEqual(
                [("axc",)],
                connection.execute(
                    "SELECT REGEXP_REPLACE('aBc', 'b', 'x', 'i')"
                ).fetchall(),
            )

    def test_log_semantics(self) -> None:
        with NativeDatabase("postgresql", version="15") as database, database.session() as connection:
            self.assertEqual(
                [(2.0, 2.0, 3.0)],
                connection.execute(
                    "SELECT LOG(100), LOG(10, 100), LOG10(1000)"
                ).fetchall(),
            )
            value = connection.execute("SELECT LN(EXP(1))").fetchone()[0]
            self.assertAlmostEqual(1.0, value, places=12)

    def test_mysql_log_one_argument_stays_natural(self) -> None:
        with NativeDatabase("mysql", version="8.0") as database, database.session() as connection:
            value = connection.execute("SELECT LOG(10)").fetchone()[0]
            self.assertGreater(value, 2.0)
            self.assertEqual(
                [(2.0,)],
                connection.execute("SELECT LOG(10, 100)").fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
