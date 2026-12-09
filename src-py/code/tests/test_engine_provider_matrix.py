"""Cross-provider execution matrix for shared native scalar functions.

These cases intentionally run under every provider profile. Provider-specific
families remain covered by the fidelity suite; this file proves the shared
core keeps the same behavior across all dialects.
"""

from __future__ import annotations

from datetime import date, datetime, time
import unittest

from dbsqllikemem.engine import NativeDatabase


PROVIDERS = (
    "sqlite",
    "mysql",
    "mariadb",
    "sqlserver",
    "sqlazure",
    "postgresql",
    "oracle",
    "db2",
    "firebird",
)

SCALAR_CASES = {
    "ABS(-2)": 2,
    "COALESCE(NULL, 5)": 5,
    "LOWER('ABC')": "abc",
    "UPPER('abc')": "ABC",
    "LCASE('ABC')": "abc",
    "UCASE('abc')": "ABC",
    "REPLACE('abc', 'b', 'X')": "aXc",
    "LEN('abc')": 3,
    "LENGTH('abc')": 3,
    "CHAR_LENGTH('abc')": 3,
    "CHARACTER_LENGTH('abc')": 3,
    "TRIM('  x  ')": "x",
    "LTRIM('  x  ')": "x  ",
    "RTRIM('  x  ')": "  x",
    "NULLIF(1, 1)": None,
    "NULLIF(1, 2)": 1,
    "IFNULL(NULL, 4)": 4,
    "ISNULL(NULL, 5)": 5,
    "NVL(NULL, 6)": 6,
    "NVL2(NULL, 1, 2)": 2,
    "NVL2(0, 1, 2)": 1,
    "IIF(1 = 1, 'a', 'b')": "a",
    "IF(1 = 1, 'a', 'b')": "a",
    "CONCAT('a', 'b')": "ab",
    "SUBSTR('abcdef', 2, 3)": "bcd",
    "SUBSTRING('abcdef', 2, 3)": "bcd",
    "MOD(10, 3)": 1,
    "POWER(2, 3)": 8.0,
    "SQRT(9)": 3.0,
    "SIGN(-3)": -1,
    "CAST('5' AS INT)": 5,
    "TRY_CAST('x' AS INT)": None,
    "CONVERT(INT, '5')": 5,
    "TRY_CONVERT(INT, 'x')": None,
    "LIKE('abc', 'a%')": 1,
    "LIKE('abc', 'b%')": 0,
}


class ProviderMatrixTests(unittest.TestCase):
    def test_shared_scalar_matrix(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    for expression, expected in SCALAR_CASES.items():
                        with self.subTest(provider=provider, expression=expression):
                            self.assertEqual(
                                connection.execute(f"SELECT {expression}").fetchone(),
                                (expected,),
                            )
                    now_values = connection.execute(
                        "SELECT CURRENT_DATE, CURRENT_TIME, LOCALTIME, LOCALTIMESTAMP"
                    ).fetchone()
                    self.assertIsInstance(now_values[0], date)
                    self.assertIsInstance(now_values[1], time)
                    self.assertIsInstance(now_values[2], time)
                    self.assertIsInstance(now_values[3], datetime)

    def test_shared_aggregate_matrix(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE matrix_values (v INT)")
                    connection.execute(
                        "INSERT INTO matrix_values VALUES (1), (2), (3)"
                    )
                    row = connection.execute(
                        "SELECT COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v), "
                        "TOTAL(v) FROM matrix_values"
                    ).fetchone()
                    self.assertEqual(row[0], 3)
                    self.assertEqual(row[1], 6)
                    self.assertAlmostEqual(float(row[2]), 2.0)
                    self.assertEqual(row[3], 1)
                    self.assertEqual(row[4], 3)
                    self.assertEqual(row[5], 6.0)
                    self.assertEqual(
                        connection.execute(
                            "SELECT COUNT(*) FROM matrix_values"
                        ).fetchone(),
                        (3,),
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT ABS(SUM(v) - 6) FROM matrix_values"
                        ).fetchone(),
                        (0,),
                    )

    def test_shared_sequence_matrix(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE SEQUENCE matrix_seq START WITH 2 INCREMENT BY 3"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT NEXT VALUE FOR matrix_seq"
                        ).fetchone(),
                        (2,),
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT NEXT VALUE FOR matrix_seq"
                        ).fetchone(),
                        (5,),
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT PREVIOUS VALUE FOR matrix_seq"
                        ).fetchone(),
                        (5,),
                    )


if __name__ == "__main__":
    unittest.main()
