"""Cover the Firebird-specific scalar grammar through DB-API."""

from datetime import date, datetime, time, timedelta
from hashlib import md5, sha1, sha256, sha512
import unittest

from dbsqllikemem import Column, Database, ProgrammingError
from dbsqllikemem.auto import auto_connect, detect_provider


class FirebirdScalarTests(unittest.TestCase):
    def test_crypt_hash_parses_nested_values_and_returns_binary_digests(self):
        payload = b"\x00\xff"
        with Database("firebird") as database, database.session() as connection:
            with connection.execute(
                """
                SELECT CRYPT_HASH(UPPER(? || ' using x') /* comment */ USING sha256),
                       CRYPT_HASH(? USING SHA512),
                       CRYPT_HASH('Firebird' USING MD5),
                       CRYPT_HASH(NULL USING SHA1),
                       CRYPT_HASH('data' USING UNKNOWN_ALGORITHM)
                FROM RDB$DATABASE
                """,
                ("Firebird", payload),
            ) as cursor:
                self.assertEqual((
                    sha256(b"FIREBIRD USING X").digest(),
                    sha512(payload).digest(),
                    md5(b"Firebird", usedforsecurity=False).digest(),
                    None,
                    None,
                ), cursor.fetchone())

    def test_crypt_hash_and_dateadd_validate_their_separators(self):
        with Database("firebird") as database, database.session() as connection:
            with self.assertRaisesRegex(ProgrammingError, "CRYPT_HASH requires"):
                connection.execute("SELECT CRYPT_HASH('Firebird', 'SHA1')")
            with self.assertRaisesRegex(ProgrammingError, "DATEADD requires"):
                connection.execute("SELECT DATEADD(1 DAY, '2024-01-31')")

    def test_dateadd_accepts_bound_amounts_and_dates_and_clamps_calendar_rollover(self):
        with Database("firebird") as database, database.session() as connection:
            with connection.execute(
                """
                SELECT DATEADD((? + 1) MONTH TO ?),
                       DATEADD(-1 YEAR TO '2024-02-29'),
                       DATEADD(1.5 HOUR TO '2024-12-31 23:00:00'),
                       DATEADD(125 MILLISECOND TO '2024-01-01 12:00:00'),
                       DATEADD(1 DAY TO NULL),
                       DATEADD(1 UNKNOWN_UNIT TO '2024-01-31')
                FROM RDB$DATABASE
                """,
                (0, "2024-01-31 12:30:00"),
            ) as cursor:
                self.assertEqual((
                    "2024-02-29 12:30:00",
                    "2023-02-28 00:00:00",
                    "2025-01-01 00:30:00",
                    "2024-01-01 12:00:00.125000",
                    None,
                    None,
                ), cursor.fetchone())

    def test_current_and_relative_clock_expressions_share_the_local_date(self):
        with Database("firebird") as database, database.session() as connection:
            with connection.execute(
                """
                SELECT CURRENT_DATE, CURRENT /* local */ DATE, CURRENT TIME, CURRENT TIMESTAMP,
                       LOCALTIMESTAMP, LOCALTIME, NOW, TODAY, TOMORROW, YESTERDAY,
                       ' tomorrow ', DATEADD(1 DAY TO CURRENT_TIMESTAMP), ?
                FROM RDB$DATABASE
                """,
                ("TODAY",),
            ) as cursor:
                (current_date, spaced_date, current_time, timestamp, local_timestamp, local_time,
                 now, today, tomorrow, yesterday, literal, next_day, bound) = cursor.fetchone()
        day = date.fromisoformat(current_date)
        self.assertEqual(day, datetime.fromisoformat(timestamp).date())
        self.assertEqual(current_date, spaced_date)
        self.assertEqual(current_date, today)
        self.assertEqual(timestamp, now)
        self.assertEqual(timestamp, local_timestamp)
        self.assertEqual(time.fromisoformat(current_time), time.fromisoformat(local_time))
        self.assertEqual((day + timedelta(days=1)).isoformat(), tomorrow)
        self.assertEqual((day - timedelta(days=1)).isoformat(), yesterday)
        self.assertEqual(tomorrow, literal)
        self.assertEqual(datetime.fromisoformat(timestamp) + timedelta(days=1), datetime.fromisoformat(next_day))
        self.assertEqual("TODAY", bound)

    def test_clock_projections_keep_names_in_derived_queries(self):
        with Database("firebird") as database, database.session() as connection:
            with connection.execute(
                "SELECT current_date AS reported_date, computed.today "
                "FROM (SELECT TODAY) AS computed",
            ) as cursor:
                self.assertEqual(("reported_date", "TODAY"), tuple(column[0] for column in cursor.description))
                reported, today = cursor.fetchone()
                self.assertEqual(reported, today)

    def test_a_real_column_takes_priority_over_a_clock_identifier(self):
        with Database("firebird") as database:
            database.add_table("items", Column("today"))
            database.seed("items", ("today",), [("first",)])
            with database.session() as connection:
                with connection.execute('SELECT today, "today", items.today FROM items') as cursor:
                    self.assertEqual(("first", "first", "first"), cursor.fetchone())

    def test_auto_connect_detects_firebird_scalar_syntax(self):
        sql = "SELECT CRYPT_HASH(? USING SHA1)"
        self.assertEqual("firebird", detect_provider(sql))
        self.assertEqual("firebird", detect_provider("SELECT CURRENT DATE FROM RDB$DATABASE"))
        self.assertEqual("sqlite", detect_provider("SELECT 'CRYPT_HASH(data USING SHA1)'"))
        connection = auto_connect(sql)
        try:
            with connection.execute(sql, (b"data",)) as cursor:
                self.assertEqual((sha1(b"data").digest(),), cursor.fetchone())
        finally:
            connection.close()
