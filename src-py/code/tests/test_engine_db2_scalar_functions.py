"""DB2 scalar function families and provider-specific syntax."""

from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal
import unittest

from dbsqllikemem.engine import NativeDatabase, UnsupportedFeatureError


class Db2ScalarFunctionTests(unittest.TestCase):
    def test_current_date_time_and_timestamp(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            row = connection.execute(
                "SELECT CURRENT DATE, CURRENT TIME, CURRENT TIMESTAMP"
            ).fetchone()
            self.assertIsInstance(row[0], date)
            self.assertIsInstance(row[1], time)
            self.assertIsInstance(row[2], datetime)

    def test_value_and_null_helpers(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            self.assertEqual(
                (("fallback",) * 4) + (None,),
                connection.execute(
                    "SELECT VALUE(NULL, 'fallback'), "
                    "IFNULL(NULL, 'fallback'), NVL(NULL, 'fallback'), "
                    "COALESCE(NULL, 'fallback'), NULLIF('Ana', 'Ana')"
                ).fetchone(),
            )

    def test_type_named_conversions_and_char(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            self.assertEqual(
                (
                    "65",
                    42,
                    Decimal("12.5"),
                    12.5,
                    12.5,
                    42,
                    42,
                    12.5,
                    7,
                    "Ana",
                ),
                connection.execute(
                    "SELECT CHAR(65), BIGINT('42'), DECIMAL('12.5'), "
                    "DOUBLE('12.5'), FLOAT('12.5'), INT('42'), "
                    "INTEGER('42'), REAL('12.5'), SMALLINT('7'), "
                    "VARCHAR('Ana')"
                ).fetchone(),
            )
            self.assertEqual(
                (12.5, 12.5, 12.5),
                connection.execute(
                    "SELECT DOUBLE_PRECISION('12.5'), FLOAT4('12.5'), "
                    "FLOAT8('12.5')"
                ).fetchone(),
            )

    def test_date_functions(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            self.assertEqual(
                (
                    datetime(2020, 2, 29),
                    "Friday",
                    6,
                    45,
                    datetime(2020, 2, 29),
                    datetime(2020, 3, 31),
                    1.0,
                    datetime(2020, 2, 17),
                ),
                connection.execute(
                    "SELECT LAST_DAY('2020-02-14'), DAYNAME('2020-02-14'), "
                    "DAYOFWEEK('2020-02-14'), DAYOFYEAR('2020-02-14'), "
                    "EOMONTH('2020-02-14'), EOMONTH('2020-02-14', 1), "
                    "MONTHS_BETWEEN('2020-03-14', '2020-02-14'), "
                    "NEXT_DAY('2020-02-14', 'monday')"
                ).fetchone(),
            )

    def test_decode_and_dec(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            self.assertEqual(
                ("match", "miss", Decimal("12.5")),
                connection.execute(
                    "SELECT DECODE('A', 'A', 'match', 'miss'), "
                    "DECODE('B', 'A', 'match', 'miss'), DEC('12.5')"
                ).fetchone(),
            )

    def test_lob_and_graphic_conversions(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            self.assertEqual(
                (b"", "", "", "", "Ana", "Ana", "Ana", "Ana"),
                connection.execute(
                    "SELECT EMPTY_BLOB(), EMPTY_CLOB(), EMPTY_DBCLOB(), "
                    "EMPTY_NCLOB(), BPCHAR('Ana'), DBCLOB('Ana'), "
                    "GRAPHIC('Ana'), VARGRAPHIC('Ana')"
                ).fetchone(),
            )

    def test_curdate_keyword(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            value = connection.execute("SELECT CURDATE").fetchone()[0]
            self.assertIsInstance(value, date)
            self.assertEqual(date.today(), value)

    def test_timestampdiff_interval_codes(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            self.assertEqual(
                (2, 2, 5, 30),
                connection.execute(
                    "SELECT TIMESTAMPDIFF(16, '2020-02-14', '2020-02-16'), "
                    "TIMESTAMPDIFF(32, '2020-02-14 10:00:00', "
                    "'2020-02-14 12:00:00'), "
                    "TIMESTAMPDIFF(64, '2020-02-14 10:00:00', "
                    "'2020-02-14 10:05:00'), "
                    "TIMESTAMPDIFF(128, '2020-02-14 10:00:00', "
                    "'2020-02-14 10:00:30')"
                ).fetchone(),
            )

    def test_regr_icpt_alias_and_cardinality(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT)")
            connection.execute("INSERT INTO users VALUES (1), (2)")
            self.assertEqual(
                (0.0,),
                connection.execute(
                    "SELECT REGR_ICPT(id, id) FROM users"
                ).fetchone(),
            )
            connection.execute(
                "CREATE TABLE samples (id INT, tags VARCHAR(20)[])"
            )
            connection.execute(
                "INSERT INTO samples VALUES (1, ARRAY['a','b','c'])"
            )
            self.assertEqual(
                (3, ["a", "b", "c"]),
                connection.execute(
                    "SELECT CARDINALITY(tags), tags FROM samples"
                ).fetchone(),
            )

    def test_timestampadd_interval_codes_and_row_count(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute(
                "INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')"
            )
            self.assertEqual(
                [(datetime(2020, 2, 16),)],
                connection.execute(
                    "SELECT TIMESTAMPADD(16, 2, '2020-02-14')"
                ).fetchall(),
            )
            cursor = connection.execute(
                "SELECT name FROM users ORDER BY id "
                "FETCH FIRST 1 ROWS ONLY; SELECT ROW_COUNT();"
            )
            self.assertEqual([("Ana",)], cursor.fetchall())
            self.assertTrue(cursor.nextset())
            self.assertEqual([(1,)], cursor.fetchall())

    def test_iif_is_rejected(self) -> None:
        with NativeDatabase("db2", version="11") as database, database.session() as connection:
            with self.assertRaises(UnsupportedFeatureError) as failure:
                connection.execute("SELECT IIF(1 = 1, 'yes', 'no')")
            self.assertIn("IIF", str(failure.exception))


if __name__ == "__main__":
    unittest.main()
