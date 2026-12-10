"""PostgreSQL function families mirrored from the C# Npgsql tests."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
import unittest

from dbsqllikemem.engine import NativeDatabase


class PostgreSqlFunctionFamilyTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
        connection.execute(
            "INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')"
        )

    def test_system_and_time_functions(self) -> None:
        with NativeDatabase("postgresql", version="15") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                (
                    "user_postgres",
                    "user_postgres",
                    "postgres",
                    "postgres",
                    "public",
                    '"$user", public',
                    "DbSqlLikeMem",
                    "15",
                    "150000",
                    "PostgreSQL 15",
                    ["public"],
                ),
                connection.execute(
                    "SELECT CURRENT_USER, CURRENT_ROLE(), "
                    "CURRENT_DATABASE(), CURRENT_CATALOG(), "
                    "CURRENT_SCHEMA(), CURRENT_SETTING('search_path'), "
                    "CURRENT_SETTING('application_name'), "
                    "CURRENT_SETTING('server_version'), "
                    "CURRENT_SETTING('server_version_num'), VERSION(), "
                    "CURRENT_SCHEMAS()"
                ).fetchone(),
            )
            row = connection.execute(
                "SELECT CURRENT_DATE, CURRENT_TIME, CURRENT_TIMESTAMP, "
                "NOW(), CLOCK_TIMESTAMP(), STATEMENT_TIMESTAMP(), "
                "TRANSACTION_TIMESTAMP(), LOCALTIME(), LOCALTIMESTAMP()"
            ).fetchone()
            self.assertIsInstance(row[0], date)
            self.assertIsInstance(row[1], time)
            self.assertIsInstance(row[2], datetime)
            self.assertIsInstance(row[7], time)
            self.assertIsInstance(row[8], datetime)

    def test_date_and_formatting_functions(self) -> None:
        with NativeDatabase("postgresql", version="15") as database, database.session() as connection:
            self.assertEqual(
                (
                    datetime(2024, 1, 2),
                    2.0,
                    2,
                    timedelta(days=1),
                    date(2024, 1, 2),
                    time(3, 4, 5),
                    datetime(2024, 1, 2, 3, 4, 5),
                    timedelta(days=9, seconds=11045),
                    date(2024, 1, 2),
                ),
                connection.execute(
                    "SELECT DATE_TRUNC('day', '2024-01-02 03:04:05'), "
                    "DATE_PART('month', '2024-02-03'), "
                    "EXTRACT(MONTH FROM '2024-02-03'), "
                    "AGE('2024-01-02', '2024-01-01'), "
                    "MAKE_DATE(2024, 1, 2), MAKE_TIME(3, 4, 5), "
                    "MAKE_TIMESTAMP(2024, 1, 2, 3, 4, 5), "
                    "MAKE_INTERVAL(0, 0, 1, 2, 3, 4, 5), "
                    "TO_DATE('2024-01-02', 'YYYY-MM-DD')"
                ).fetchone(),
            )
            self.assertEqual(
                (" 1234.50", "hello Ana, \"User Name\", 'O''Reilly', %"),
                connection.execute(
                    "SELECT TO_CHAR(1234.5, '9999D00'), "
                    "FORMAT('hello %s, %I, %L, %%', 'Ana', "
                    "'User Name', 'O''Reilly')"
                ).fetchone(),
            )

    def test_text_unicode_and_array_functions(self) -> None:
        with NativeDatabase("postgresql", version="15") as database, database.session() as connection:
            self.assertEqual(
                (
                    "Ana",
                    24,
                    "Ana Maria",
                    "A",
                    "b",
                    "Ana-Maria",
                    2,
                    "Jose",
                    "\u00e9",
                ),
                connection.execute(
                    "SELECT BTRIM('  Ana  '), BIT_LENGTH('abc'), "
                    "INITCAP('ana maria'), CHR(65), "
                    "SPLIT_PART('a,b,c', ',', 2), "
                    "CONCAT_WS('-', 'Ana', NULL, 'Maria'), "
                    "MIN_SCALE(8.4100), TO_ASCII('Jos\u00e9'), "
                    "NORMALIZE('e\u0301', 'NFC')"
                ).fetchone(),
            )
            self.assertEqual(
                (
                    "a;b",
                    2,
                    1,
                    2,
                    2,
                    "[1:2]",
                    1,
                    ["a", "b", "c"],
                    ["z", "a", "b"],
                    ["a", "b", "c", "d"],
                    ["b"],
                    ["x", "b", "x"],
                    [1, 3],
                    '["a","b"]',
                ),
                connection.execute(
                    "SELECT ARRAY_TO_STRING("
                    "STRING_TO_ARRAY('a,b', ','), ';'), "
                    "ARRAY_LENGTH(STRING_TO_ARRAY('a,b', ','), 1), "
                    "ARRAY_LOWER(STRING_TO_ARRAY('a,b', ','), 1), "
                    "ARRAY_UPPER(STRING_TO_ARRAY('a,b', ','), 1), "
                    "ARRAY_POSITION(STRING_TO_ARRAY('a,b', ','), 'b'), "
                    "ARRAY_DIMS(STRING_TO_ARRAY('a,b', ',')), "
                    "ARRAY_NDIMS(STRING_TO_ARRAY('a,b', ',')), "
                    "ARRAY_APPEND(STRING_TO_ARRAY('a,b', ','), 'c'), "
                    "ARRAY_PREPEND('z', STRING_TO_ARRAY('a,b', ',')), "
                    "ARRAY_CAT(STRING_TO_ARRAY('a,b', ','), "
                    "STRING_TO_ARRAY('c,d', ',')), "
                    "ARRAY_REMOVE(STRING_TO_ARRAY('a,b,a', ','), 'a'), "
                    "ARRAY_REPLACE(STRING_TO_ARRAY('a,b,a', ','), "
                    "'a', 'x'), "
                    "ARRAY_POSITIONS(STRING_TO_ARRAY('a,b,a', ','), 'a'), "
                    "ARRAY_TO_JSON(STRING_TO_ARRAY('a,b', ','))"
                ).fetchone(),
            )

    def test_aggregate_and_window_functions(self) -> None:
        with NativeDatabase("postgresql", version="15") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                (
                    ["Ana", "Bob"],
                    2,
                    1,
                    2,
                    3,
                    1.5,
                    "Ana,Bob",
                    True,
                    True,
                    True,
                ),
                connection.execute(
                    "SELECT ARRAY_AGG(name), COUNT(*), MIN(id), MAX(id), "
                    "SUM(id), AVG(id), STRING_AGG(name, ','), "
                    "BOOL_AND(id > 0), BOOL_OR(name = 'Ana'), "
                    "EVERY(id > 0) FROM users"
                ).fetchone(),
            )
            self.assertEqual(
                [(1, 1), (2, 1)],
                connection.execute(
                    "SELECT ROW_NUMBER() OVER (ORDER BY id), "
                    "RANK() OVER (ORDER BY LENGTH(name)) "
                    "FROM users ORDER BY id"
                ).fetchall(),
            )

    def test_sequence_and_conditional_functions(self) -> None:
        with NativeDatabase("postgresql", version="15") as database, database.session() as connection:
            connection.execute("CREATE SEQUENCE seq_users")
            self.assertEqual(
                [(1, 1, 5, 5, 6)],
                connection.execute(
                    "SELECT NEXTVAL('seq_users'), CURRVAL('seq_users'), "
                    "SETVAL('seq_users', 5, true), LASTVAL(), "
                    "NEXTVAL('seq_users')"
                ).fetchall(),
            )
            self._seed(connection)
            self.assertEqual(
                [("first", True, True, True)],
                connection.execute(
                    "SELECT CASE WHEN id = 1 THEN 'first' ELSE 'other' END, "
                    "name ILIKE 'a%', 2 = ANY (SELECT id FROM users), "
                    "1 = SOME (SELECT id FROM users) "
                    "FROM users WHERE id = 1"
                ).fetchall(),
            )

    def test_jsonb_pretty(self) -> None:
        with NativeDatabase("postgresql", version="15") as database, database.session() as connection:
            pretty = connection.execute(
                "SELECT JSONB_PRETTY('{\"a\":1,\"b\":{\"c\":2}}')"
            ).fetchone()[0]
            self.assertIn("\n", pretty)
            self.assertIn('"a": 1', pretty)
            self.assertIn('"c": 2', pretty)


if __name__ == "__main__":
    unittest.main()
