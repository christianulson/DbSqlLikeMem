"""SQL Azure versioned scalar function scenarios ported from SqlAzureFunctionTests."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
import unittest

from dbsqllikemem.engine import NativeDatabase, UnsupportedFeatureError


class SqlAzureVersionedFunctionTests(unittest.TestCase):
    def test_versioned_scalar_functions_respect_compatibility(self) -> None:
        gated = (
            "FORMAT(42, 'D4')",
            "PARSE('42' AS INT)",
            "TRY_CONVERT(INT, '42')",
            "TRY_PARSE('42' AS INT)",
            "EOMONTH('2020-02-15')",
            "DATEFROMPARTS(2020, 2, 29)",
            "DATETIMEFROMPARTS(2020, 2, 29, 10, 11, 12, 0)",
            "DATETIME2FROMPARTS(2020, 2, 29, 10, 11, 12, 1234567, 7)",
            "DATETIMEOFFSETFROMPARTS(2020, 2, 29, 10, 11, 12, 1234567, 1, 0, 7)",
            "TIMEFROMPARTS(10, 11, 12, 1234567, 7)",
            "SMALLDATETIMEFROMPARTS(2020, 2, 29, 10, 11)",
        )
        with NativeDatabase("sqlazure", version="100") as database, database.session() as connection:
            for sql in gated:
                with self.subTest(sql=sql):
                    with self.assertRaises(UnsupportedFeatureError):
                        connection.execute(f"SELECT {sql}")
        with NativeDatabase("sqlazure", version="110") as database, database.session() as connection:
            self.assertEqual("0042", connection.execute(
                "SELECT FORMAT(42, 'D4')"
            ).fetchone()[0])
            self.assertEqual(42, connection.execute(
                "SELECT PARSE('42' AS INT)"
            ).fetchone()[0])
            self.assertEqual(42, connection.execute(
                "SELECT TRY_CONVERT(INT, '42')"
            ).fetchone()[0])
            self.assertEqual(42, connection.execute(
                "SELECT TRY_PARSE('42' AS INT)"
            ).fetchone()[0])
            self.assertEqual(date(2020, 2, 29), connection.execute(
                "SELECT DATEFROMPARTS(2020, 2, 29)"
            ).fetchone()[0])
            self.assertEqual(datetime(2020, 2, 29), connection.execute(
                "SELECT EOMONTH('2020-02-15')"
            ).fetchone()[0])

    def test_from_parts_precision_and_offsets(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            self.assertEqual(
                datetime(2020, 2, 29, 10, 11, 12, 123000),
                connection.execute(
                    "SELECT DATETIME2FROMPARTS("
                    "2020, 2, 29, 10, 11, 12, 123, 3)"
                ).fetchone()[0],
            )
            self.assertEqual(
                datetime(2020, 2, 29, 10, 11, 12, 123456),
                connection.execute(
                    "SELECT DATETIME2FROMPARTS("
                    "2020, 2, 29, 10, 11, 12, 123456, 6)"
                ).fetchone()[0],
            )
            self.assertEqual(
                time(10, 11, 12, 123000),
                connection.execute(
                    "SELECT TIMEFROMPARTS(10, 11, 12, 123, 3)"
                ).fetchone()[0],
            )
            self.assertEqual(
                time(10, 11, 12, 123456),
                connection.execute(
                    "SELECT TIMEFROMPARTS(10, 11, 12, 1234567, 7)"
                ).fetchone()[0],
            )
            self.assertEqual(
                datetime(2020, 2, 29, 10, 11, 12, 123000),
                connection.execute(
                    "SELECT DATETIMEFROMPARTS(2020, 2, 29, 10, 11, 12, 123)"
                ).fetchone()[0],
            )
            self.assertEqual(
                datetime(2020, 2, 29, 10, 11, 0),
                connection.execute(
                    "SELECT SMALLDATETIMEFROMPARTS(2020, 2, 29, 10, 11)"
                ).fetchone()[0],
            )
            offset = connection.execute(
                "SELECT DATETIMEOFFSETFROMPARTS("
                "2020, 2, 29, 10, 11, 12, 1234567, 1, 0, 7)"
            ).fetchone()[0]
            self.assertEqual(
                datetime(
                    2020, 2, 29, 10, 11, 12, 123456,
                    tzinfo=timezone(timedelta(hours=1)),
                ),
                offset,
            )

    def test_date_helpers_and_timezone_functions(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            self.assertEqual(
                datetime(2020, 2, 16),
                connection.execute(
                    "SELECT DATEADD(day, 1, '2020-02-15')"
                ).fetchone()[0],
            )
            self.assertEqual(
                2,
                connection.execute(
                    "SELECT DATEDIFF(day, '2020-01-01', '2020-01-03')"
                ).fetchone()[0],
            )
            self.assertEqual(
                "February",
                connection.execute(
                    "SELECT DATENAME(month, '2020-02-10')"
                ).fetchone()[0],
            )
            self.assertEqual(
                310,
                connection.execute(
                    "SELECT DATEPART(tz, '2007-05-10 00:00:01.1234567 +05:10')"
                ).fetchone()[0],
            )
            self.assertEqual(
                "+05:10",
                connection.execute(
                    "SELECT DATENAME(tz, '2007-05-10 00:00:01.1234567 +05:10')"
                ).fetchone()[0],
            )
            self.assertEqual(
                datetime(
                    2020, 2, 29, 10, 11, 12,
                    tzinfo=timezone(timedelta(hours=2)),
                ),
                connection.execute(
                    "SELECT TODATETIMEOFFSET('2020-02-29T10:11:12', '+02:00')"
                ).fetchone()[0],
            )
            self.assertEqual(
                datetime(
                    2020, 2, 29, 9, 11, 12,
                    tzinfo=timezone.utc,
                ),
                connection.execute(
                    "SELECT SWITCHOFFSET('2020-02-29T10:11:12+01:00', '+00:00')"
                ).fetchone()[0],
            )

    def test_session_context_and_json_gates(self) -> None:
        with NativeDatabase("sqlazure", version="100") as database, database.session() as connection:
            for sql in (
                "SELECT SESSION_CONTEXT(N'tenant_id')",
                "SELECT ISJSON('{\"a\":1}')",
                "SELECT JSON_MODIFY('{\"a\":1}', '$.a', 2)",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(UnsupportedFeatureError):
                        connection.execute(sql)
        with NativeDatabase("sqlazure", version="130") as database, database.session() as connection:
            self.assertIsNone(
                connection.execute(
                    "SELECT SESSION_CONTEXT(N'tenant_id')"
                ).fetchone()[0]
            )
            self.assertEqual(
                1,
                connection.execute("SELECT ISJSON('{\"a\":1}')").fetchone()[0],
            )
            self.assertEqual(
                '{"a":2}',
                connection.execute(
                    "SELECT JSON_MODIFY('{\"a\":1}', '$.a', 2)"
                ).fetchone()[0],
            )

    def test_metadata_helpers(self) -> None:
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            self.assertEqual(
                1,
                connection.execute("SELECT GETANSINULL()").fetchone()[0],
            )
            self.assertEqual(
                2,
                connection.execute("SELECT DATALENGTH('AB')").fetchone()[0],
            )
            self.assertEqual(
                1,
                connection.execute("SELECT ISDATE('2020-01-01')").fetchone()[0],
            )
            self.assertEqual(
                0,
                connection.execute("SELECT ISDATE('invalid')").fetchone()[0],
            )
            self.assertEqual(
                5,
                connection.execute(
                    "SELECT PATINDEX('%Bob%', 'Ana Bob')"
                ).fetchone()[0],
            )
            self.assertEqual(
                0,
                connection.execute(
                    "SELECT PATINDEX('%Z%', 'Ana Bob')"
                ).fetchone()[0],
            )


if __name__ == "__main__":
    unittest.main()
