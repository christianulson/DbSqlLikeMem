"""Cross-provider parser/execution scenarios ported from the C# suites."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import unittest

from dbsqllikemem.engine import (
    NativeDatabase,
    ParseError,
    ProgrammingError,
    UnsupportedFeatureError,
)


class ProviderScenarioTests(unittest.TestCase):
    def test_sqlserver_json_and_openjson(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE json_t (id INT, name NVARCHAR(20), v INT)")
            connection.execute(
                "INSERT INTO json_t VALUES (1, 'a', 10), (2, 'b', 20)"
            )
            path = connection.execute(
                "SELECT * FROM json_t FOR JSON PATH"
            ).fetchone()[0]
            self.assertIn('"id": 1', path)
            self.assertIn('"name": "b"', path)
            auto = connection.execute(
                "SELECT * FROM json_t FOR JSON AUTO"
            ).fetchone()[0]
            self.assertIn('"id": 1', auto)
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM OPENJSON('[{\"id\":1},{\"id\":2}]')"
                ).fetchall(),
                [(0, '{"id": 1}', 5), (1, '{"id": 2}', 5)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM OPENJSON('[{\"id\":1},{\"id\":2}]') "
                    "WITH (id INT '$.id')"
                ).fetchall(),
                [(1,), (2,)],
            )

    def test_sqlserver_cross_apply_openjson_with_schema(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE apply_t (id INT)")
            connection.execute("INSERT INTO apply_t VALUES (1), (2)")
            self.assertEqual(
                connection.execute(
                    "SELECT t.id, j.id FROM apply_t t "
                    "CROSS APPLY OPENJSON('[{\"id\":7}]') "
                    "WITH (id INT '$.id') j ORDER BY t.id"
                ).fetchall(),
                [(1, 7), (2, 7)],
            )
            connection.execute("CREATE TABLE apply_values (id INT, v INT)")
            connection.execute(
                "INSERT INTO apply_values VALUES (1, 10), (2, 20)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT t.id, x.v FROM apply_values t "
                    "CROSS APPLY (SELECT v FROM apply_values t2 "
                    "WHERE t2.id = t.id) x ORDER BY t.id"
                ).fetchall(),
                [(1, 10), (2, 20)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT t.id, x.v FROM apply_values t "
                    "OUTER APPLY (SELECT v FROM apply_values t2 "
                    "WHERE t2.id = t.id + 10) x ORDER BY t.id"
                ).fetchall(),
                [(1, None), (2, None)],
            )

    def test_sqlserver_pivot_with_data(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE pivot_t (id INT, v INT)")
            connection.execute(
                "INSERT INTO pivot_t VALUES (1, 10), (2, 20)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM (SELECT id, v FROM pivot_t) src "
                    "PIVOT (SUM(v) FOR id IN ([1], [2])) p"
                ).fetchall(),
                [(10, 20)],
            )
            self.assertEqual(
                connection.execute("SELECT COUNT_BIG(*) FROM pivot_t").fetchone(),
                (2,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM (SELECT id, v FROM pivot_t) src "
                    "PIVOT (COUNT_BIG(v) FOR id IN ([1], [2])) p"
                ).fetchall(),
                [(1, 1)],
            )

    def test_oracle_unpivot_with_data(self) -> None:
        with NativeDatabase("oracle") as database, database.session() as connection:
            connection.execute("CREATE TABLE unpivot_t (id INT, v INT)")
            connection.execute(
                "INSERT INTO unpivot_t VALUES (1, 10), (2, 20)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM unpivot_t UNPIVOT (value FOR label IN (id, v))"
                ).fetchall(),
                [
                    ("id", 1),
                    ("v", 10),
                    ("id", 2),
                    ("v", 20),
                ],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT one, two FROM (SELECT id, v FROM unpivot_t) "
                    "PIVOT (SUM(v) FOR id IN (1 AS one, 2 AS two)) p"
                ).fetchall(),
                [(10, 20)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT one_s, one_c, two_s, two_c FROM "
                    "(SELECT id, v FROM unpivot_t) PIVOT ("
                    "SUM(v) AS s, COUNT(*) AS c "
                    "FOR id IN (1 AS one, 2 AS two)) p"
                ).fetchall(),
                [(10, 1, 20, 1)],
            )
            connection.execute("CREATE TABLE unpivot_null (id INT, a INT, b INT)")
            connection.execute(
                "INSERT INTO unpivot_null VALUES (1, NULL, 2)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM unpivot_null "
                    "UNPIVOT INCLUDE NULLS (value FOR label IN (a, b)) u"
                ).fetchall(),
                [(1, "a", None), (1, "b", 2)],
            )

    def test_firebird_and_db2_first_rows(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT FIRST 1 1 FROM RDB$DATABASE"
                ).fetchall(),
                [(1,)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT FIRST 1 SKIP 1 1 FROM RDB$DATABASE"
                ).fetchall(),
                [],
            )
        with NativeDatabase("db2") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT 1 FROM SYSIBM.SYSDUMMY1 FETCH FIRST 1 ROW ONLY"
                ).fetchall(),
                [(1,)],
            )

    def test_postgresql_distinct_on(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE distinct_t (id INT, name TEXT)")
            connection.execute(
                "INSERT INTO distinct_t VALUES (2, 'a'), (1, 'a'), (3, 'b')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DISTINCT ON (name) id, name FROM distinct_t "
                    "ORDER BY name, id"
                ).fetchall(),
                [(1, "a"), (3, "b")],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DISTINCT ON (name) id, name FROM distinct_t "
                    "ORDER BY name, id DESC"
                ).fetchall(),
                [(2, "a"), (3, "b")],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DISTINCT ON (name) id, name FROM distinct_t "
                    "ORDER BY name, id LIMIT 1"
                ).fetchall(),
                [(1, "a")],
            )
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE distinct_t (id INT, name TEXT)")
            with self.assertRaises(ProgrammingError):
                connection.execute(
                    "SELECT DISTINCT ON (name) id, name FROM distinct_t"
                )

    def test_mysql_json_extract(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE json_doc (id INT, doc JSON)")
            connection.execute(
                "INSERT INTO json_doc VALUES (1, '{\"a\":1,\"b\":[2,3]}')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_EXTRACT(doc, '$.a'), "
                    "JSON_UNQUOTE(JSON_EXTRACT(doc, '$.b[0]')) FROM json_doc"
                ).fetchone(),
                (1, "2"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM JSON_TABLE("
                    "'{\"a\":1,\"b\":2}', '$' "
                    "COLUMNS (a INT PATH '$.a', b INT PATH '$.b')) AS jt"
                ).fetchall(),
                [(1, 2)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT t.id, jt.a FROM json_doc t, JSON_TABLE("
                    "t.doc, '$' COLUMNS (a INT PATH '$.a')) jt "
                    "ORDER BY t.id"
                ).fetchall(),
                [(1, 1)],
            )

    def test_mysql_select_locking_clauses(self) -> None:
        for provider in ("mysql", "mariadb"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE lock_t (id INT, sequence INT)"
                    )
                    connection.execute(
                        "INSERT INTO lock_t VALUES (1, 1), (2, 2)"
                    )
                    for tail in (
                        "FOR UPDATE",
                        "FOR SHARE",
                        "LOCK IN SHARE MODE",
                        "FOR UPDATE NOWAIT",
                        "FOR UPDATE SKIP LOCKED",
                    ):
                        with self.subTest(tail=tail):
                            self.assertEqual(
                                connection.execute(
                                    f"SELECT id FROM lock_t WHERE id = 1 {tail}"
                                ).fetchall(),
                                [(1,)],
                            )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM lock_t ORDER BY sequence DESC "
                            "LIMIT 1 FOR UPDATE"
                        ).fetchall(),
                        [(2,)],
                    )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE lock_t (id INT, sequence INT)")
            connection.execute("INSERT INTO lock_t VALUES (1, 1), (2, 2)")
            for tail in ("FOR UPDATE", "FOR SHARE", "FOR UPDATE NOWAIT", "FOR UPDATE SKIP LOCKED"):
                with self.subTest(provider="postgresql", tail=tail):
                    self.assertEqual(
                        connection.execute(
                            f"SELECT id FROM lock_t WHERE id = 1 {tail}"
                        ).fetchall(),
                        [(1,)],
                    )
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute("CREATE TABLE lock_t (id INT)")
            with self.assertRaises(ProgrammingError):
                connection.execute("SELECT * FROM lock_t FOR UPDATE")

    def test_row_count_and_found_rows_capabilities(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE row_count_t (id INT)")
            connection.execute(
                "INSERT INTO row_count_t VALUES (1), (2), (3)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT SQL_CALC_FOUND_ROWS id FROM row_count_t LIMIT 1"
                ).fetchall(),
                [(1,)],
            )
            self.assertEqual(
                connection.execute("SELECT FOUND_ROWS()").fetchone(),
                (3,),
            )
            connection.execute("SELECT id FROM row_count_t LIMIT 2").fetchall()
            self.assertEqual(
                connection.execute("SELECT FOUND_ROWS()").fetchone(),
                (2,),
            )
            connection.execute("UPDATE row_count_t SET id = id + 10")
            self.assertEqual(
                connection.execute("SELECT ROW_COUNT()").fetchone(),
                (3,),
            )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE row_count_t (id INT)")
            self.assertEqual(
                connection.execute("SELECT ROW_COUNT()").fetchone(),
                (0,),
            )
            with self.assertRaises(ProgrammingError):
                connection.execute("SELECT FOUND_ROWS()")
            with self.assertRaises(ProgrammingError):
                connection.execute(
                    "SELECT SQL_CALC_FOUND_ROWS id FROM row_count_t"
                )
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute("CREATE TABLE row_count_t (id INT)")
            for sql in (
                "SELECT FOUND_ROWS()",
                "SELECT ROW_COUNT()",
                "SELECT SQL_CALC_FOUND_ROWS id FROM row_count_t",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(ProgrammingError):
                        connection.execute(sql)

    def test_mysql_index_hints(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE hint_t (id INT, v INT)")
            connection.execute("CREATE INDEX ix_hint_v ON hint_t (v)")
            connection.execute("INSERT INTO hint_t VALUES (1, 10), (2, 20)")
            for hint in (
                "USE INDEX (ix_hint_v)",
                "FORCE INDEX (ix_hint_v)",
                "IGNORE INDEX (ix_hint_v)",
                "USE INDEX FOR ORDER BY (ix_hint_v)",
            ):
                with self.subTest(hint=hint):
                    self.assertEqual(
                        connection.execute(
                            f"SELECT id FROM hint_t {hint} "
                            "WHERE v = 10"
                        ).fetchall(),
                        [(1,)],
                    )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE hint_t (id INT)")
            with self.assertRaises(ProgrammingError):
                connection.execute(
                    "SELECT * FROM hint_t USE INDEX (ix_hint)"
                )

    def test_oracle_time_and_metadata_functions(self) -> None:
        from datetime import date, datetime, timedelta, timezone

        with NativeDatabase("oracle") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT FROM_TZ(TO_DATE('2024-01-02','YYYY-MM-DD'),'-03:00') "
                    "FROM DUAL"
                ).fetchone(),
                (
                    datetime(
                        2024, 1, 2, tzinfo=timezone(timedelta(hours=-3))
                    ),
                ),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT NEXT_DAY(TO_DATE('2024-01-01','YYYY-MM-DD'),"
                    "'FRIDAY'), NEXT_DAY(TO_DATE('2024-01-01','YYYY-MM-DD'),"
                    "'MON') FROM DUAL"
                ).fetchone(),
                (datetime(2024, 1, 5), datetime(2024, 1, 8)),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT NEW_TIME(TO_DATE('2024-01-01','YYYY-MM-DD'),"
                    "'00:00','02:00') FROM DUAL"
                ).fetchone(),
                (datetime(2024, 1, 1, 2),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT SYS_EXTRACT_UTC("
                    "TO_TIMESTAMP_TZ('2024-01-01 10:00:00 +02:00')) FROM DUAL"
                ).fetchone(),
                (datetime(2024, 1, 1, 8),),
            )
            self.assertIsInstance(
                connection.execute(
                    "SELECT LOCALTIMESTAMP FROM DUAL"
                ).fetchone()[0],
                datetime,
            )
            self.assertIsInstance(
                connection.execute(
                    "SELECT SESSIONTIMEZONE() FROM DUAL"
                ).fetchone()[0],
                str,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT CON_UID_TO_ID(42), CON_DBID_TO_ID(7), "
                    "CON_GUID_TO_ID(8), CON_NAME_TO_ID(9) FROM DUAL"
                ).fetchone(),
                (42, 7, 8, 9),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ROWIDTOCHAR('AA'), ROWTONCHAR('BB') FROM DUAL"
                ).fetchone(),
                ("AA", "BB"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT USERENV('CURRENT_SCHEMA'), ORA_INVOKING_USER(), "
                    "VALIDATE_CONVERSION('123','NUMBER'), "
                    "JSON_TRANSFORM('{\"a\":1}') FROM DUAL"
                ).fetchone(),
                ("SYS", "SYS", 1, '{"a":1}'),
            )

    def test_oracle_conversion_raw_and_user_functions(self) -> None:
        from datetime import date, datetime, timedelta, timezone
        from decimal import Decimal

        with NativeDatabase("oracle") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT TO_DATE('2024-01-02','YYYY-MM-DD') FROM DUAL"
                ).fetchone(),
                (date(2024, 1, 2),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_TIMESTAMP('2024-01-02 03:04:05',"
                    "'YYYY-MM-DD HH24:MI:SS') FROM DUAL"
                ).fetchone(),
                (datetime(2024, 1, 2, 3, 4, 5),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_TIMESTAMP_TZ('2024-01-02 03:04:05 +02:00',"
                    "'YYYY-MM-DD HH24:MI:SS TZH:TZM') FROM DUAL"
                ).fetchone(),
                (
                    datetime(
                        2024, 1, 2, 3, 4, 5,
                        tzinfo=timezone(timedelta(hours=2)),
                    ),
                ),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(TO_DATE('2024-01-02','YYYY-MM-DD'),"
                    "'YYYY-MM-DD') FROM DUAL"
                ).fetchone(),
                ("2024-01-02",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(1234.5,'9999D00') FROM DUAL"
                ).fetchone(),
                ("1234.50",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_NUMBER('1,234.50','9G999D99'), "
                    "TO_NUMBER('(1,234.50)','9G999D99') FROM DUAL"
                ).fetchone(),
                (Decimal("1234.50"), Decimal("-1234.50")),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_DATE('02-JAN-2024','DD-MON-YYYY') FROM DUAL"
                ).fetchone(),
                (date(2024, 1, 2),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ADD_MONTHS(TO_DATE('2024-01-31','YYYY-MM-DD'),1) "
                    "FROM DUAL"
                ).fetchone(),
                (datetime(2024, 2, 29),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT HEXTORAW('0A0B'), RAWTOHEX('ABC'), REF('ABC') "
                    "FROM DUAL"
                ).fetchone(),
                (b"\x0a\x0b", "414243", "ABC"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT REGEXP_COUNT('abc123abc','abc'), "
                    "REGEXP_REPLACE('abc123abc','[0-9]+','-') FROM DUAL"
                ).fetchone(),
                (2, "abc-abc"),
            )
            self.assertEqual(
                connection.execute("SELECT USER FROM DUAL").fetchone(),
                ("SYS",),
            )

    def test_mysql_try_cast_signed_and_json_parameter(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT TRY_CAST('abc' AS SIGNED)"
                ).fetchone(),
                (None,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TRY_CAST('42' AS SIGNED), "
                    "CAST('42' AS UNSIGNED)"
                ).fetchone(),
                (42, 42),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_EXTRACT(CAST(? AS JSON), '$.a')",
                    ('{"a": 5}',),
                ).fetchone(),
                (5,),
            )

    def test_mysql_random_bytes_and_compress(self) -> None:
        from dbsqllikemem.engine import UnsupportedFeatureError

        with NativeDatabase("mysql", version="5.5") as database, database.session() as connection:
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute("SELECT RANDOM_BYTES(4)")
            self.assertEqual(
                connection.execute(
                    "SELECT UNCOMPRESS(COMPRESS('hello'))"
                ).fetchone(),
                (b"hello",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT UNCOMPRESSED_LENGTH(COMPRESS('hello'))"
                ).fetchone(),
                (5,),
            )
        for version in ("5.7", "8.4"):
            with self.subTest(version=version):
                with NativeDatabase("mysql", version=version) as database, database.session() as connection:
                    value = connection.execute(
                        "SELECT RANDOM_BYTES(4)"
                    ).fetchone()[0]
                    self.assertIsInstance(value, bytes)
                    self.assertEqual(len(value), 4)

    def test_mysql_format_bytes_pico_and_grouping_gates(self) -> None:
        from dbsqllikemem.engine import UnsupportedFeatureError

        with NativeDatabase("mysql", version="5.5") as database, database.session() as connection:
            for sql in (
                "SELECT FORMAT_BYTES(1024)",
                "SELECT FORMAT_PICO_TIME(1000)",
                "SELECT GROUPING(1)",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(UnsupportedFeatureError):
                        connection.execute(sql)
        with NativeDatabase("mysql", version="8.4") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT FORMAT_BYTES(512)").fetchone(),
                ("512 bytes",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT_BYTES(1024)").fetchone(),
                ("1.00 KiB",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT_PICO_TIME(1000)").fetchone(),
                ("1.00 ns",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT FORMAT_PICO_TIME(1000000000000)"
                ).fetchone(),
                ("1.00 s",),
            )
            self.assertEqual(
                connection.execute("SELECT GROUPING(1)").fetchone(),
                (0,),
            )

    def test_sqlserver_aggregate_and_math_catalog(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE aggregate_users (id INT, name VARCHAR(20))"
            )
            connection.execute(
                "INSERT INTO aggregate_users VALUES (1, 'Ana'), (2, 'Bob')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT PERCENTILE_CONT(id, 0.5), "
                    "PERCENTILE_DISC(id, 0.5) FROM aggregate_users"
                ).fetchone(),
                (1.5, 1.0),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT STRING_AGG(name, ',') FROM aggregate_users"
                ).fetchone(),
                ("Ana,Bob",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT STRING_AGG(name, ',') "
                    "WITHIN GROUP (ORDER BY name DESC) FROM aggregate_users"
                ).fetchone(),
                ("Bob,Ana",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT APPROX_COUNT_DISTINCT(name), "
                    "STDEV(id), STDEVP(id), VAR(id), VARP(id) "
                    "FROM aggregate_users"
                ).fetchone(),
                (2, 0.7071067811865476, 0.5, 0.5, 0.25),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DIFFERENCE('Robert', 'Rupert'), SQUARE(3)"
                ).fetchone(),
                (4, 9.0),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ERROR_LINE(), ERROR_MESSAGE(), ERROR_NUMBER(), "
                    "ERROR_PROCEDURE(), ERROR_SEVERITY(), ERROR_STATE()"
                ).fetchone(),
                (0, "", 0, "", 0, 0),
            )

    def test_sqlserver_json_strict_and_modify_semantics(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE json_users (id INT, email VARCHAR(4000))"
            )
            connection.execute(
                "INSERT INTO json_users VALUES "
                "(1, '{\"profile\":{\"active\":true,\"name\":\"Ana\"}}'), "
                "(2, '{\"profile\":{\"active\":true,\"name\":\"Ana\","
                "\"tags\":[\"db\",\"sql\"]}}')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_QUERY(email, '$.profile') "
                    "FROM json_users WHERE id = 1"
                ).fetchone(),
                ('{"active":true,"name":"Ana"}',),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_QUERY(email) FROM json_users WHERE id = 1"
                ).fetchone(),
                ('{"profile":{"active":true,"name":"Ana"}}',),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_VALUE(email, '$.profile.name') "
                    "FROM json_users WHERE id = 1"
                ).fetchone(),
                ("Ana",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_VALUE('{\"enabled\":true}', '$.enabled')"
                ).fetchone(),
                ("true",),
            )
            with self.assertRaises(ProgrammingError) as strict_value:
                connection.execute(
                    "SELECT JSON_VALUE(email, 'strict $.profile') "
                    "FROM json_users WHERE id = 1"
                )
            self.assertIn("strict", str(strict_value.exception))
            with self.assertRaises(ProgrammingError) as strict_query:
                connection.execute(
                    "SELECT JSON_QUERY(email, 'strict $.profile.name') "
                    "FROM json_users WHERE id = 1"
                )
            self.assertIn("strict", str(strict_query.exception))
            with self.assertRaises(ProgrammingError) as strict_modify:
                connection.execute(
                    "SELECT JSON_MODIFY(email, 'strict $.profile.missing', NULL) "
                    "FROM json_users WHERE id = 1"
                )
            self.assertIn("strict", str(strict_modify.exception))
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_MODIFY('{\"profile\":{\"active\":true,"
                    "\"name\":\"Ana\"}}', '$.profile.name', 'Bia')"
                ).fetchone(),
                ('{"profile":{"active":true,"name":"Bia"}}',),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_MODIFY('{\"profile\":{\"active\":true,"
                    "\"name\":\"Ana\"}}', '$.profile.name', NULL)"
                ).fetchone(),
                ('{"profile":{"active":true}}',),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_MODIFY(email, 'append $.profile.tags', 'azure') "
                    "FROM json_users WHERE id = 2"
                ).fetchone(),
                (
                    '{"profile":{"active":true,"name":"Ana",'
                    '"tags":["db","sql","azure"]}}',
                ),
            )
            long_json = '{"profile":{"name":"%s"}}' % ("x" * 4001)
            self.assertIsNone(
                connection.execute(
                    "SELECT JSON_VALUE(?, '$.profile.name')", (long_json,)
                ).fetchone()[0]
            )
            with self.assertRaises(ProgrammingError) as long_value:
                connection.execute(
                    "SELECT JSON_VALUE(?, 'strict $.profile.name')", (long_json,)
                )
            self.assertIn("4000", str(long_value.exception))
            exact_json = '{"profile":{"name":"%s"}}' % ("y" * 4000)
            self.assertEqual(
                len(
                    connection.execute(
                        "SELECT JSON_VALUE(?, 'strict $.profile.name')",
                        (exact_json,),
                    ).fetchone()[0]
                ),
                4000,
            )

        with NativeDatabase("sqlserver", version="2012") as legacy:
            with legacy.session() as connection:
                for sql in (
                    "SELECT JSON_QUERY('{\"a\":1}', '$.a')",
                    "SELECT JSON_VALUE('{\"a\":1}', '$.a')",
                    "SELECT JSON_MODIFY('{\"a\":1}', '$.a', 2)",
                    "SELECT ISJSON('{\"a\":1}')",
                ):
                    with self.assertRaises(UnsupportedFeatureError):
                        connection.execute(sql)

    def test_mysql_scalar_and_text_normalization(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE scalar_users ("
                "id INT, name VARCHAR(20), email VARCHAR(30))"
            )
            connection.execute(
                "INSERT INTO scalar_users VALUES "
                "(20, 'Maria Clara', NULL), "
                "(21, 'Joao Pedro', 'jp@example.com'), "
                "(22, '  MiXeD  ', 'text@example.com')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COALESCE(email, 'none'), "
                    "IFNULL(email, 'fallback'), "
                    "IF(email IS NULL, 1, 0) "
                    "FROM scalar_users WHERE id = 20"
                ).fetchone(),
                ("none", "fallback", 1),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT LOWER(name), UPPER(name), TRIM(name), "
                    "CHAR_LENGTH(TRIM(name)) "
                    "FROM scalar_users WHERE id = 22"
                ).fetchone(),
                ("  mixed  ", "  MIXED  ", "MiXeD", 5),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT SUBSTRING(name, 6, 5), LENGTH(name), "
                    "REPLACE(name, ' ', '-') "
                    "FROM scalar_users WHERE id = 21"
                ).fetchone(),
                ("Pedro", 10, "Joao-Pedro"),
            )

    def test_mysql_time_and_substring_catalog(self) -> None:
        from datetime import datetime, timedelta

        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT SUBDATE('2020-01-10',2), "
                    "SUBTIME('10:00:00','01:30:00')"
                ).fetchone(),
                (datetime(2020, 1, 8), timedelta(hours=8, minutes=30)),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT SUBSTRING_INDEX('a,b,c',',',2), "
                    "SUBSTRING_INDEX('a,b,c',',',-1), "
                    "TIME_FORMAT('10:05:06','%H:%i:%s')"
                ).fetchone(),
                ("a,b", "c", "10:05:06"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TIME_TO_SEC('01:02:03'), "
                    "TIMEDIFF('10:10:10','09:00:00'), TAN(0), "
                    "SYSTEM_USER()"
                ).fetchone(),
                (3723, timedelta(hours=1, minutes=10, seconds=10), 0.0, "root@localhost"),
            )

    def test_mysql_insert_select_alias_and_json_upsert(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE source_t (id INT, name VARCHAR(20))"
            )
            connection.execute(
                "INSERT INTO source_t VALUES (1, 'a'), (2, 'b')"
            )
            connection.execute(
                "CREATE TABLE target_t (id INT, name VARCHAR(20))"
            )
            self.assertEqual(
                connection.execute(
                    "INSERT INTO target_t SELECT id, name FROM source_t"
                ).rowcount,
                2,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT name `label` FROM target_t ORDER BY `label`"
                ).fetchall(),
                [("a",), ("b",)],
            )
            connection.execute(
                "CREATE TABLE json_upsert (id INT PRIMARY KEY, doc JSON)"
            )
            upsert = (
                "INSERT INTO json_upsert VALUES (1, CAST(? AS JSON)) "
                "ON DUPLICATE KEY UPDATE doc = CAST(? AS JSON)"
            )
            self.assertEqual(
                connection.execute(upsert, ('{"x":1}', '{"x":2}')).rowcount,
                1,
            )
            self.assertEqual(
                connection.execute(upsert, ('{"x":3}', '{"x":4}')).rowcount,
                2,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT doc FROM json_upsert"
                ).fetchone(),
                ('{"x":4}',),
            )

    def test_mysql_common_utility_catalog(self) -> None:
        from datetime import date, datetime, timedelta
        from decimal import Decimal

        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT LAST_INSERT_ID()").fetchone(),
                (0,),
            )
            self.assertEqual(
                connection.execute("SELECT LAST_INSERT_ID(15)").fetchone(),
                (15,),
            )
            self.assertEqual(
                connection.execute("SELECT LAST_INSERT_ID()").fetchone(),
                (15,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT LAST_DAY('2020-02-10'), LEAST(5,2,9)"
                ).fetchone(),
                (datetime(2020, 2, 29), 2),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT LOCATE('bar','foobar'), "
                    "LOCATE('bar','foobar',5), LN(1), LOG(10,100), "
                    "LOG10(1000), LOG2(8), LPAD('abc',5,'0')"
                ).fetchone(),
                (4, 0, 0.0, 2.0, 3.0, 3.0, "00abc"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT MAKEDATE(2020,60), MAKETIME(12,30,15), "
                    "MICROSECOND('2020-01-01 10:00:00.123456'), "
                    "MD5('abc')"
                ).fetchone(),
                (
                    date(2020, 2, 29),
                    timedelta(hours=12, minutes=30, seconds=15),
                    123456,
                    "900150983cd24fb0d6963f7d28e17f72",
                ),
            )

    def test_mysql_string_hash_and_time_catalog(self) -> None:
        from datetime import timedelta
        from decimal import Decimal

        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT QUARTER('2020-05-01'), REVERSE('abc'), "
                    "RIGHT('abcdef',2), REPEAT('ab',3)"
                ).fetchone(),
                (2, "cba", "ef", "ababab"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ROUND(1.234,2), RPAD('abc',5,'0'), "
                    "SEC_TO_TIME(3661)"
                ).fetchone(),
                (Decimal("1.23"), "abc00", timedelta(seconds=3661)),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT SHA('abc'), SHA1('abc'), SHA2('abc',256)"
                ).fetchone(),
                (
                    "a9993e364706816aba3e25717850c26c9cd0d89d",
                    "a9993e364706816aba3e25717850c26c9cd0d89d",
                    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                ),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT SIN(0), SOUNDEX('Robert'), SPACE(3), SQRT(9)"
                ).fetchone(),
                (0.0, "R163", "   ", 3.0),
            )

    def test_mysql_string_and_math_catalog(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE catalog_users ("
                "id INT, name VARCHAR(50), email VARCHAR(50))"
            )
            connection.execute(
                "INSERT INTO catalog_users VALUES "
                "(21, 'Joao Pedro', 'jp@example.com')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT SUBSTRING(name, 6, 5), LENGTH(name), "
                    "REPLACE(name, ' ', '-') FROM catalog_users WHERE id = 21"
                ).fetchone(),
                ("Pedro", 10, "Joao-Pedro"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT LOWER(name), UPPER(name), TRIM(name), "
                    "CHAR_LENGTH(name) FROM catalog_users WHERE id = 21"
                ).fetchone(),
                ("joao pedro", "JOAO PEDRO", "Joao Pedro", 10),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT FIND_IN_SET('b','a,b,c'), MID('abcdef',2,3), "
                    "MOD(10,3), MONTHNAME('2020-03-15')"
                ).fetchone(),
                (2, "bcd", 1, "March"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT OCT(8), OCTET_LENGTH('é'), NAME_CONST('a',10), "
                    "ORD('A'), POSITION('bar','foobar')"
                ).fetchone(),
                ("10", 2, 10, 65, 4),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT PI(), POWER(2,3), POW(2,3), "
                    "PERIOD_ADD(202001,2), PERIOD_DIFF(202003,202001)"
                ).fetchone(),
                (3.141592653589793, 8.0, 8.0, 202003, 2),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT QUARTER('2020-05-01'), QUOTE(\"O'Reilly\"), "
                    "RADIANS(180), REPEAT('ab',3)"
                ).fetchone(),
                (2, "'O\\'Reilly'", 3.141592653589793, "ababab"),
            )

    def test_mysql_date_conversion_week_and_variance_helpers(self) -> None:
        from datetime import date, datetime, time
        from decimal import Decimal

        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT TIMESTAMPDIFF(DAY, '2020-01-01', '2020-01-03')"
                ).fetchone(),
                (2,),
            )
            self.assertGreater(
                connection.execute("SELECT TO_DAYS('2020-01-01')").fetchone()[0],
                0,
            )
            self.assertGreater(
                connection.execute(
                    "SELECT TO_SECONDS('2020-01-01 00:00:01')"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute("SELECT TRUNCATE(12.3456, 2)").fetchone(),
                (Decimal("12.34"),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT UNIX_TIMESTAMP('1970-01-01 00:00:00'), USER(), "
                    "UTC_DATE(), UTC_TIME(), UTC_TIMESTAMP()"
                ).fetchone()[0:2],
                (0, "root@localhost"),
            )
            utc_date, utc_time, utc_timestamp = connection.execute(
                "SELECT UTC_DATE(), UTC_TIME(), UTC_TIMESTAMP()"
            ).fetchone()
            self.assertIsInstance(utc_date, date)
            self.assertIsInstance(utc_time, time)
            self.assertIsInstance(utc_timestamp, datetime)
            uuid_values = [
                connection.execute("SELECT UUID_SHORT()").fetchone()[0]
                for _ in range(3)
            ]
            self.assertTrue(all(isinstance(value, int) for value in uuid_values))
            self.assertTrue(all(0 < value <= 2**63 - 1 for value in uuid_values))
            self.assertLess(uuid_values[0], uuid_values[1])
            self.assertLess(uuid_values[1], uuid_values[2])
            with self.assertRaises(ProgrammingError):
                connection.execute("SELECT UUID_SHORT(1)")
            self.assertEqual(
                connection.execute(
                    "SELECT WEEKDAY('2020-01-01'), WEEKOFYEAR('2020-01-01'), "
                    "YEARWEEK('2020-01-01')"
                ).fetchone(),
                (2, 1, 202001),
            )
            week = connection.execute("SELECT WEEK('2020-01-01')").fetchone()[0]
            self.assertGreaterEqual(week, 0)
            connection.execute(
                "CREATE TABLE variance_orders (order_id INT, amount INT)"
            )
            connection.execute(
                "INSERT INTO variance_orders VALUES (10, 10), (11, 20), (12, 30)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT VAR_POP(amount), VAR_SAMP(amount), VARIANCE(amount) "
                    "FROM variance_orders"
                ).fetchone(),
                (66.66666666666667, 100.0, 66.66666666666667),
            )

    def test_firebird_extract_conditional_and_text_syntax(self) -> None:
        from datetime import datetime, timedelta

        with NativeDatabase("firebird") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT EXTRACT(WEEK FROM "
                    "CAST('2024-01-03 12:34:56.789' AS TIMESTAMP)), "
                    "EXTRACT(WEEKDAY FROM "
                    "CAST('2024-01-03 12:34:56.789' AS TIMESTAMP)), "
                    "EXTRACT(YEARDAY FROM "
                    "CAST('2024-01-03 12:34:56.789' AS TIMESTAMP)), "
                    "EXTRACT(MILLISECOND FROM "
                    "CAST('2024-01-03 12:34:56.789' AS TIMESTAMP)) "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                (1, 3, 2, 789),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT IIF(1 = 1, 'yes', 'no'), "
                    "DECODE('b', 'a', 1, 'b', 2, 0), "
                    "NULLIF(1, 1), NULLIF(1, 2), COALESCE(NULL, 'fallback'), "
                    "MAXVALUE(1, 9, 4), MINVALUE(1, 9, 4) FROM RDB$DATABASE"
                ).fetchone(),
                ("yes", 2, None, 1, "fallback", 9, 1),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ASCII_CHAR(65), ASCII_VAL('A'), "
                    "UNICODE_CHAR(65), UNICODE_VAL('A') FROM RDB$DATABASE"
                ).fetchone(),
                ("A", 65, "A", 65),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT OVERLAY('abcdef' PLACING 'XYZ' FROM 3 FOR 2), "
                    "OVERLAY('abcdef' PLACING 'XYZ' FROM 3), "
                    "SUBSTRING('abcdef' FROM 2 FOR 3) FROM RDB$DATABASE"
                ).fetchone(),
                ("abXYZef", "abXYZf", "bcd"),
            )
            current, next_day = connection.execute(
                "SELECT CURRENT_TIMESTAMP, "
                "DATEADD(1 DAY TO CURRENT_TIMESTAMP) FROM RDB$DATABASE"
            ).fetchone()
            self.assertIsInstance(current, datetime)
            self.assertEqual(current.date() + timedelta(days=1), next_day.date())
            self.assertGreaterEqual(next_day, current)

    def test_firebird_binary_hash_and_context_functions(self) -> None:
        from datetime import date, datetime, timedelta
        from hashlib import md5, sha256
        import os
        import socket
        import zlib

        with NativeDatabase("firebird") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT MD5('Firebird'), HEX('Firebird'), "
                    "HEX_ENCODE('Firebird'), BASE64_ENCODE('Firebird') "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                (
                    "859e00b3f78bddd5452dd5f4b5c869ba",
                    "4669726562697264",
                    "4669726562697264",
                    "RmlyZWJpcmQ=",
                ),
            )
            decoded = connection.execute(
                "SELECT UNHEX('4669726562697264'), "
                "HEX_DECODE('4669726562697264'), "
                "BASE64_DECODE('RmlyZWJpcmQ='), "
                "CRYPT_HASH('Firebird' USING MD5), "
                "CRYPT_HASH('Firebird' USING SHA256) FROM RDB$DATABASE"
            ).fetchone()
            self.assertEqual(decoded[0:3], (b"Firebird", b"Firebird", b"Firebird"))
            self.assertEqual(decoded[3], md5(b"Firebird", usedforsecurity=False).digest())
            self.assertEqual(decoded[4], sha256(b"Firebird").digest())
            hash_value, crc = connection.execute(
                "SELECT HASH('Firebird'), HASH('Firebird' USING CRC32) "
                "FROM RDB$DATABASE"
            ).fetchone()
            self.assertEqual(
                hash_value,
                connection.execute("SELECT HASH('Firebird') FROM RDB$DATABASE")
                .fetchone()[0],
            )
            self.assertNotEqual(hash_value, 0)
            expected_crc = zlib.crc32(b"Firebird") & 0xFFFFFFFF
            if expected_crc >= 2**31:
                expected_crc -= 2**32
            self.assertEqual(crc, expected_crc)
            self.assertEqual(
                connection.execute(
                    "SELECT BIN_AND(6, 5), BIN_OR(6, 5), BIN_XOR(6, 5), "
                    "BIN_NOT(6), BIN_SHL(3, 2), BIN_SHR(2, 1) "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                (4, 7, 3, -7, 12, 1),
            )
            connection.execute(
                "CREATE TABLE context_users (id INT, name VARCHAR(10))"
            )
            self.assertEqual(
                connection.execute(
                    "UPDATE context_users SET name = 'x' WHERE id = 999"
                ).rowcount,
                0,
            )
            context = connection.execute(
                "SELECT RDB$GET_CONTEXT('SYSTEM', 'NETWORK_PROTOCOL'), "
                "RDB$GET_CONTEXT('SYSTEM', 'CLIENT_HOST'), "
                "RDB$GET_CONTEXT('SYSTEM', 'CLIENT_PID'), "
                "RDB$GET_CONTEXT('SYSTEM', 'ENGINE_VERSION'), "
                "RDB$GET_CONTEXT('SYSTEM', 'ISOLATION_LEVEL'), "
                "RDB$GET_CONTEXT('SYSTEM', 'ROW_COUNT'), "
                "RDB$GET_CONTEXT('SYSTEM', 'WIRE_COMPRESSED') "
                "FROM RDB$DATABASE"
            ).fetchone()
            self.assertEqual(context[0], "XNET")
            self.assertEqual(context[1], socket.gethostname())
            self.assertEqual(context[2], str(os.getpid()))
            self.assertTrue(context[3].startswith("Firebird "))
            self.assertEqual(context[4], "SNAPSHOT TABLE STABILITY")
            self.assertEqual(context[5], 0)
            self.assertIsNone(context[6])
            self.assertEqual(
                connection.execute(
                    "SELECT CURRENT_USER, USER, CURRENT_ROLE, "
                    "CURRENT_DATABASE, CURRENT_CATALOG, CURRENT_CONNECTION, "
                    "CURRENT_TRANSACTION, SESSION_ID, TRANSACTION_ID "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                (
                    "SYSDBA",
                    "SYSDBA",
                    "NONE",
                    "DefaultSchema",
                    "DefaultSchema",
                    1,
                    1,
                    1,
                    1,
                ),
            )
            today, tomorrow, yesterday, now, quoted_today, quoted_tomorrow = (
                connection.execute(
                    "SELECT TODAY, TOMORROW, YESTERDAY, NOW, "
                    "'TODAY', 'TOMORROW' FROM RDB$DATABASE"
                ).fetchone()
            )
            self.assertIsInstance(today, date)
            self.assertIsInstance(now, datetime)
            self.assertEqual(tomorrow, today + timedelta(days=1))
            self.assertEqual(yesterday, today - timedelta(days=1))
            self.assertEqual(quoted_today, today)
            self.assertEqual(quoted_tomorrow, tomorrow)

    def test_firebird_execute_statement_dynamic_sql(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE exec_users (id INT, name VARCHAR(30))"
            )
            cursor = connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "EXECUTE STATEMENT 'INSERT INTO exec_users (id, name) "
                "VALUES (6, ''Frank'')'; END"
            )
            self.assertEqual(cursor.rowcount, 1)
            cursor = connection.execute(
                "EXECUTE BLOCK RETURNS (out_value INT) AS BEGIN "
                "EXECUTE STATEMENT 'SELECT 42 FROM RDB$DATABASE' "
                "INTO :out_value; "
                "INSERT INTO exec_users (id, name) "
                "VALUES (:out_value, 'Into'); END"
            )
            self.assertEqual(cursor.rowcount, 1)
            cursor = connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "EXECUTE STATEMENT ('INSERT INTO exec_users (id, name) "
                "VALUES (:user_id, :user_name)') "
                "(user_id := 10, user_name := 'Param') "
                "WITH AUTONOMOUS TRANSACTION; END"
            )
            self.assertEqual(cursor.rowcount, 1)
            cursor = connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "EXECUTE STATEMENT 'INSERT INTO missing_exec_users "
                "(id, name) VALUES (1, ''Fail'')'; "
                "WHEN ANY DO BEGIN "
                "INSERT INTO exec_users (id, name) VALUES (15, 'Handled'); "
                "END; END"
            )
            self.assertEqual(cursor.rowcount, 1)
            self.assertEqual(
                connection.execute(
                    "SELECT id, name FROM exec_users ORDER BY id"
                ).fetchall(),
                [
                    (6, "Frank"),
                    (10, "Param"),
                    (15, "Handled"),
                    (42, "Into"),
                ],
            )

    def test_firebird_execute_statement_cursor_loops_and_transactions(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE loop_numbers (id INT)")
            connection.execute("INSERT INTO loop_numbers VALUES (1), (2), (3)")
            connection.execute(
                "CREATE TABLE loop_users (id INT, name VARCHAR(30))"
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK RETURNS (counter INT) AS BEGIN "
                    "FOR SELECT id FROM loop_numbers ORDER BY id "
                    "INTO counter AS CURSOR cur DO BEGIN "
                    "INSERT INTO loop_users (id, name) "
                    "VALUES (:counter, 'Cursor'); END END"
                ).rowcount,
                3,
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK RETURNS (counter INT) AS BEGIN "
                    "FOR EXECUTE STATEMENT "
                    "('SELECT id FROM loop_numbers WHERE id >= :min_id "
                    "ORDER BY id') (min_id := 2) "
                    "WITH AUTONOMOUS TRANSACTION "
                    "INTO counter AS CURSOR cur DO BEGIN "
                    "INSERT INTO loop_users (id, name) "
                    "VALUES (:counter, 'ForExec'); END END"
                ).rowcount,
                2,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, name FROM loop_users ORDER BY id, name"
                ).fetchall(),
                [
                    (1, "Cursor"),
                    (2, "Cursor"),
                    (2, "ForExec"),
                    (3, "Cursor"),
                    (3, "ForExec"),
                ],
            )

        with NativeDatabase("firebird") as database:
            connection = database.connect()
            try:
                connection.execute(
                    "CREATE TABLE txn_users (id INT, name VARCHAR(30))"
                )
                connection.commit()
                connection.begin()
                connection.execute(
                    "EXECUTE BLOCK AS BEGIN "
                    "EXECUTE STATEMENT 'INSERT INTO txn_users (id, name) "
                    "VALUES (13, ''Autonomous'')' "
                    "WITH AUTONOMOUS TRANSACTION; END"
                )
                connection.rollback()
                self.assertEqual(
                    connection.execute("SELECT id FROM txn_users").fetchall(),
                    [(13,)],
                )
                connection.begin()
                connection.execute(
                    "EXECUTE BLOCK AS BEGIN "
                    "EXECUTE STATEMENT 'INSERT INTO txn_users (id, name) "
                    "VALUES (14, ''Common'')' "
                    "ON EXTERNAL DATA SOURCE 'ignored' "
                    "WITH COMMON TRANSACTION; END"
                )
                connection.rollback()
                self.assertEqual(
                    connection.execute("SELECT id FROM txn_users").fetchall(),
                    [(13,)],
                )
            finally:
                connection.close()

    def test_firebird_execute_block_exception_handlers(self) -> None:
        from dbsqllikemem.engine import DuplicateKeyError

        handlers = (
            ("WHEN SQLCODE DO", 16, "SqlCode"),
            ("WHEN SQLCODE -803 DO", 19, "SqlCodeNeg"),
            ("WHEN SQLCODE -999, -803 DO", 20, "SqlCodeList"),
            ("WHEN SQLCODE 1062 DO", 21, "SqlCodeRaw"),
            ("WHEN GDSCODE DO", 17, "GdsCode"),
            ("WHEN GDSCODE no_dup DO", 22, "GdsNoDup"),
            ("WHEN GDSCODE primary_key DO", 23, "GdsPrimaryKey"),
            ("WHEN SQLSTATE '23000' DO", 24, "SqlState"),
            ("WHEN EXCEPTION E_FAIL DO", 25, "Exception"),
        )
        for handler, expected_id, expected_name in handlers:
            with self.subTest(handler=handler):
                with NativeDatabase("firebird") as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE handler_users "
                        "(id INT PRIMARY KEY, name VARCHAR(30))"
                    )
                    connection.execute(
                        "INSERT INTO handler_users VALUES (1, 'Seed')"
                    )
                    cursor = connection.execute(
                        "EXECUTE BLOCK AS BEGIN "
                        "EXECUTE STATEMENT 'INSERT INTO handler_users "
                        "VALUES (1, ''Fail'')'; "
                        f"{handler} BEGIN INSERT INTO handler_users "
                        f"VALUES ({expected_id}, '{expected_name}'); END "
                        "END"
                    )
                    self.assertEqual(cursor.rowcount, 1)
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, name FROM handler_users ORDER BY id"
                        ).fetchall(),
                        [(1, "Seed"), (expected_id, expected_name)],
                    )

        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE handler_users "
                "(id INT PRIMARY KEY, name VARCHAR(30))"
            )
            connection.execute("INSERT INTO handler_users VALUES (1, 'Seed')")
            with self.assertRaises(DuplicateKeyError):
                connection.execute(
                    "EXECUTE BLOCK AS BEGIN "
                    "EXECUTE STATEMENT 'INSERT INTO handler_users "
                    "VALUES (1, ''Fail'')'; "
                    "WHEN EXCEPTION E_OTHER DO BEGIN "
                    "INSERT INTO handler_users VALUES (31, 'Wrong'); END "
                    "END"
                )
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM handler_users ORDER BY id"
                ).fetchall(),
                [(1,)],
            )

        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE handler_users "
                "(id INT PRIMARY KEY, name VARCHAR(30))"
            )
            connection.execute("INSERT INTO handler_users VALUES (1, 'Seed')")
            cursor = connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "EXECUTE STATEMENT 'INSERT INTO handler_users "
                "VALUES (1, ''Fail'')'; "
                "WHEN SQLCODE 1062 DO BEGIN "
                "INSERT INTO handler_users VALUES (21, 'FirstHandler'); END; "
                "WHEN ANY DO BEGIN "
                "INSERT INTO handler_users VALUES (22, 'SecondHandler'); END; "
                "END"
            )
            self.assertEqual(cursor.rowcount, 1)
            self.assertEqual(
                connection.execute(
                    "SELECT id, name FROM handler_users ORDER BY id"
                ).fetchall(),
                [(1, "Seed"), (21, "FirstHandler")],
            )

        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE fk_parents (id INT PRIMARY KEY)"
            )
            connection.execute(
                "CREATE TABLE fk_children (parent_id INT, "
                "FOREIGN KEY (parent_id) REFERENCES fk_parents(id))"
            )
            connection.execute("INSERT INTO fk_parents VALUES (1)")
            connection.execute(
                "CREATE TABLE handler_users "
                "(id INT PRIMARY KEY, name VARCHAR(30))"
            )
            cursor = connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "EXECUTE STATEMENT 'INSERT INTO fk_children "
                "VALUES (999)'; "
                "WHEN SQLSTATE '23000' DO BEGIN "
                "INSERT INTO handler_users VALUES (35, 'ForeignKey'); END; "
                "END"
            )
            self.assertEqual(cursor.rowcount, 1)
            self.assertEqual(
                connection.execute(
                    "SELECT id, name FROM handler_users"
                ).fetchall(),
                [(35, "ForeignKey")],
            )

    def test_firebird_execute_statement_external_identity_and_clause_order(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE identity_users (id INT, name VARCHAR(80))"
            )
            connection.execute(
                "EXECUTE BLOCK RETURNS (ctx VARCHAR(80)) AS BEGIN "
                "EXECUTE STATEMENT 'SELECT CURRENT_USER || ''|'' || "
                "CURRENT_ROLE FROM RDB$DATABASE' "
                "AS USER 'ALTUSER' ROLE 'RDB$ADMIN' "
                "ON EXTERNAL DATA SOURCE 'ignored' INTO :ctx; "
                "INSERT INTO identity_users VALUES (12, :ctx); END"
            )
            connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "EXECUTE STATEMENT 'INSERT INTO identity_users "
                "VALUES (12, ''Ordered'')' "
                "PASSWORD 'masterkey' "
                "ON EXTERNAL DATA SOURCE 'ignored' "
                "ROLE 'RDB$ADMIN' AS USER 'SYSDBA' "
                "WITH COMMON TRANSACTION; END"
            )
            connection.execute(
                "EXECUTE BLOCK RETURNS (ctx VARCHAR(80)) AS BEGIN "
                "EXECUTE STATEMENT 'SELECT CURRENT_USER FROM RDB$DATABASE' "
                "INTO :ctx; "
                "INSERT INTO identity_users VALUES (13, :ctx); END"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, name FROM identity_users ORDER BY id, name"
                ).fetchall(),
                [
                    (12, "ALTUSER|RDB$ADMIN"),
                    (12, "Ordered"),
                    (13, "SYSDBA"),
                ],
            )

    def test_firebird_execute_block_loop_control_and_nested_blocks(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE control_users (id INT, name VARCHAR(30))")
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK AS BEGIN "
                    "INSERT INTO control_users VALUES (5, 'Eve'); "
                    "EXIT; "
                    "INSERT INTO control_users VALUES (6, 'Frank'); "
                    "END"
                ).rowcount,
                1,
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK RETURNS (counter INT) AS BEGIN "
                    "counter = 0; "
                    "WHILE (counter < 5) DO BEGIN "
                    "counter = counter + 1; "
                    "IF (counter = 3) THEN BREAK; "
                    "INSERT INTO control_users VALUES (:counter + 100, 'Break'); "
                    "END END"
                ).rowcount,
                2,
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK AS BEGIN "
                    "BEGIN "
                    "INSERT INTO control_users VALUES (7, 'Ivy'); "
                    "INSERT INTO control_users VALUES (8, 'Jon'); "
                    "END; "
                    "INSERT INTO control_users VALUES (9, 'Kate'); "
                    "END"
                ).rowcount,
                3,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, name FROM control_users ORDER BY id"
                ).fetchall(),
                [
                    (5, "Eve"),
                    (7, "Ivy"),
                    (8, "Jon"),
                    (9, "Kate"),
                    (101, "Break"),
                    (102, "Break"),
                ],
            )

    def test_firebird_generator_aliases_and_sequence_rollback(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE GENERATOR gen_alias")
            connection.execute("ALTER GENERATOR gen_alias RESTART WITH 7")
            self.assertEqual(
                connection.execute(
                    "SELECT NEXT VALUE FOR gen_alias FROM RDB$DATABASE"
                ).fetchone(),
                (7,),
            )
            connection.execute("DROP GENERATOR gen_alias")
            self.assertIsNone(database.database.try_get_sequence("gen_alias"))

            connection.execute("CREATE GENERATOR gen_set")
            connection.execute("SET GENERATOR gen_set TO 4")
            self.assertEqual(
                connection.execute(
                    "SELECT GEN_ID(gen_set, 1) FROM RDB$DATABASE"
                ).fetchone(),
                (5,),
            )
            self.assertEqual(
                database.database.get_sequence("gen_set").current,
                5,
            )

            connection.execute(
                "CREATE SEQUENCE seq_gen START WITH 10 INCREMENT BY 10"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT GEN_ID(seq_gen, 1) FROM RDB$DATABASE"
                ).fetchone(),
                (1,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT GEN_ID(seq_gen, 0) FROM RDB$DATABASE"
                ).fetchone(),
                (1,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT NEXT VALUE FOR seq_gen FROM RDB$DATABASE"
                ).fetchone(),
                (11,),
            )

        with NativeDatabase("firebird") as database:
            connection = database.connect()
            try:
                connection.execute(
                    "CREATE SEQUENCE seq_users START WITH 1 INCREMENT BY 1"
                )
                connection.execute(
                    "CREATE TABLE sequence_users (id INT, name VARCHAR(20))"
                )
                connection.execute(
                    "INSERT INTO sequence_users "
                    "VALUES (NEXT VALUE FOR seq_users, 'Alice')"
                )
                connection.commit()
                connection.begin()
                connection.execute(
                    "ALTER SEQUENCE seq_users RESTART WITH 10"
                )
                connection.execute(
                    "INSERT INTO sequence_users "
                    "VALUES (NEXT VALUE FOR seq_users, 'Bob')"
                )
                connection.rollback()
                connection.execute(
                    "INSERT INTO sequence_users "
                    "VALUES (NEXT VALUE FOR seq_users, 'Carol')"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT id, name FROM sequence_users ORDER BY id"
                    ).fetchall(),
                    [(1, "Alice"), (2, "Carol")],
                )
            finally:
                connection.close()

    def test_mysql_match_against_boolean_and_scoring(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE match_users "
                "(id INT, name VARCHAR(50), email VARCHAR(60))"
            )
            connection.execute(
                "INSERT INTO match_users VALUES "
                "(1, 'John Doe', 'john@example.com'), "
                "(2, 'Maria Silva', 'maria@example.com'), "
                "(3, 'John Maria', 'john-maria@example.com')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM match_users "
                    "WHERE MATCH(name, email) "
                    "AGAINST ('+john -maria' IN BOOLEAN MODE) > 0"
                ).fetchone(),
                (1,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM match_users "
                    "ORDER BY MATCH(name, email) "
                    "AGAINST ('john doe' IN BOOLEAN MODE) DESC, id ASC "
                    "LIMIT 1"
                ).fetchone(),
                (1,),
            )
            connection.execute(
                "CREATE TABLE semantic_chunks "
                "(chunk_id INT PRIMARY KEY, text VARCHAR(255))"
            )
            connection.execute(
                "INSERT INTO semantic_chunks VALUES "
                "(1, 'john doe article'), "
                "(2, 'john article'), "
                "(3, 'maria note')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT chunk_id, "
                    "MATCH(text) AGAINST (@QueryText IN BOOLEAN MODE) "
                    "AS lexical_score, 'lexical' AS candidate_source "
                    "FROM semantic_chunks "
                    "ORDER BY lexical_score DESC, chunk_id ASC "
                    "LIMIT @CandidateLimit",
                    {"QueryText": "john doe", "CandidateLimit": 2},
                ).fetchall(),
                [(1, 2, "lexical"), (2, 1, "lexical")],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT chunk_id, "
                    "MATCH(text) AGAINST ('john') AS score "
                    "FROM semantic_chunks ORDER BY score DESC, chunk_id ASC"
                ).fetchall(),
                [(1, 1), (2, 1), (3, 0)],
            )

    def test_mysql_convert_and_session_identity_functions(self) -> None:
        from datetime import datetime, time

        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT CONVERT('abc', CHAR), "
                    "CHARACTER_LENGTH('abc')"
                ).fetchone(),
                ("abc", 3),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DATABASE(), SCHEMA(), CONNECTION_ID(), "
                    "SESSION_USER(), CURRENT_USER(), USER()"
                ).fetchone(),
                (
                    "DefaultSchema",
                    "DefaultSchema",
                    1,
                    "root@localhost",
                    "root@localhost",
                    "root@localhost",
                ),
            )
            local_time, local_timestamp = connection.execute(
                "SELECT LOCALTIME(), LOCALTIMESTAMP()"
            ).fetchone()
            self.assertIsInstance(local_time, time)
            self.assertIsInstance(local_timestamp, datetime)
            self.assertEqual(
                connection.execute(
                    "SELECT CHARSET('abc'), COERCIBILITY('abc'), "
                    "COLLATION('abc')"
                ).fetchone(),
                ("utf8mb4", 0, "utf8mb4_general_ci"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT CONVERT_TZ('2020-01-01 00:00:00', "
                    "'+00:00', '+02:00')"
                ).fetchone(),
                (datetime(2020, 1, 1, 2),),
            )

    def test_mysql_binary_network_and_uuid_version_gates(self) -> None:
        from datetime import date

        with NativeDatabase("mysql", version="8.0") as database:
            with database.session() as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT HEX('abc'), UNHEX('414243'), CRC32('MySQL')"
                    ).fetchone(),
                    ("616263", b"ABC", 3259397556),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT INET_ATON('127.0.0.1'), "
                        "INET_NTOA(2130706433), "
                        "INET6_NTOA(INET6_ATON('::1'))"
                    ).fetchone(),
                    (2130706433, "127.0.0.1", "::1"),
                )
                uuid = "00112233-4455-6677-8899-aabbccddeeff"
                self.assertEqual(
                    connection.execute(
                        "SELECT BIN_TO_UUID(UUID_TO_BIN(?, 1), 1)",
                        (uuid,),
                    ).fetchone(),
                    (uuid,),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT FROM_BASE64('QQ=='), TO_BASE64('A'), "
                        "FROM_DAYS(1), GET_FORMAT(TIME, 'ISO')"
                    ).fetchone(),
                    (b"A", "QQ==", date(1, 1, 1), "%H:%i:%s"),
                )

        gates = {
            "5.5": {
                "SELECT FROM_BASE64('QQ==')",
                "SELECT TO_BASE64('A')",
                "SELECT INET6_ATON('::1')",
                "SELECT UUID_TO_BIN('00112233-4455-6677-8899-aabbccddeeff')",
            },
            "5.6": {
                "SELECT UUID_TO_BIN('00112233-4455-6677-8899-aabbccddeeff')",
            },
            "8.4": {
                "SELECT INET6_ATON('::1')",
            },
        }
        for version, rejected in gates.items():
            with self.subTest(version=version):
                with NativeDatabase("mysql", version=version) as database:
                    with database.session() as connection:
                        for sql in rejected:
                            with self.assertRaises(UnsupportedFeatureError):
                                connection.execute(sql)
                        for sql in (
                            "SELECT FROM_BASE64('QQ==')",
                            "SELECT TO_BASE64('A')",
                            "SELECT INET6_ATON('::1')",
                            "SELECT UUID_TO_BIN('00112233-4455-6677-8899-aabbccddeeff')",
                        ):
                            if sql in rejected:
                                continue
                            connection.execute(sql).fetchone()

    def test_firebird_user_context_and_sqlstate_columns(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT RDB$SET_CONTEXT('USER_SESSION', 'MyVar', 'hello') "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                (0,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT RDB$GET_CONTEXT('USER_SESSION', 'MyVar') "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                ("hello",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT RDB$SET_CONTEXT('USER_SESSION', 'MyVar', 'world') "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                (1,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT RDB$GET_CONTEXT('USER_SESSION', 'MyVar') "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                ("world",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT RDB$SET_CONTEXT('USER_TRANSACTION', 'TxnVar', 'abc') "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                (0,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT RDB$GET_CONTEXT('USER_TRANSACTION', 'TxnVar') "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                ("abc",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT SQLSTATE, SQLCODE, GDSCODE, RESETTING "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                ("00000", 0, 0, False),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT RDB$GET_CONTEXT('SYSTEM', 'CURRENT_USER'), "
                    "RDB$GET_CONTEXT('SYSTEM', 'CURRENT_ROLE'), "
                    "RDB$GET_CONTEXT('SYSTEM', 'CURRENT_DATABASE'), "
                    "RDB$GET_CONTEXT('SYSTEM', 'CURRENT_CONNECTION'), "
                    "RDB$GET_CONTEXT('SYSTEM', 'CURRENT_TRANSACTION'), "
                    "RDB$GET_CONTEXT('SYSTEM', 'SQLSTATE'), "
                    "RDB$GET_CONTEXT('SYSTEM', 'SQLCODE'), "
                    "RDB$GET_CONTEXT('SYSTEM', 'GDSCODE'), "
                    "RDB$GET_CONTEXT('SYSTEM', 'RESETTING') "
                    "FROM RDB$DATABASE"
                ).fetchone(),
                (
                    "SYSDBA",
                    "NONE",
                    "DefaultSchema",
                    1,
                    1,
                    "00000",
                    0,
                    0,
                    False,
                ),
            )

    def test_firebird_trigger_context_variables(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE trigger_items (id INT, name VARCHAR(20))"
            )
            connection.execute(
                "CREATE TABLE trigger_audit (i INT, u INT, d INT)"
            )
            body = (
                "INSERT INTO trigger_audit VALUES ("
                "CASE WHEN INSERTING THEN 1 ELSE 0 END, "
                "CASE WHEN UPDATING THEN 1 ELSE 0 END, "
                "CASE WHEN DELETING THEN 1 ELSE 0 END)"
            )
            for event, name in (
                ("INSERT", "trg_context_ins"),
                ("UPDATE", "trg_context_upd"),
                ("DELETE", "trg_context_del"),
            ):
                connection.execute(
                    f"CREATE TRIGGER {name} AFTER {event} ON trigger_items "
                    f"BEGIN {body}; END"
                )
            connection.execute(
                "INSERT INTO trigger_items VALUES (1, 'A')"
            )
            connection.execute(
                "UPDATE trigger_items SET name = 'B' WHERE id = 1"
            )
            connection.execute("DELETE FROM trigger_items WHERE id = 1")
            self.assertEqual(
                connection.execute(
                    "SELECT i, u, d FROM trigger_audit "
                    "ORDER BY i DESC, u DESC, d DESC"
                ).fetchall(),
                [(1, 0, 0), (0, 1, 0), (0, 0, 1)],
            )

    def test_firebird_execute_block_basic_scenarios(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE block_users (id INT, name VARCHAR(20))"
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK AS BEGIN "
                    "INSERT INTO block_users VALUES (1, 'Alice'); "
                    "INSERT INTO block_users VALUES (2, 'Bob'); "
                    "END"
                ).rowcount,
                2,
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK (tenant_id INT = 1) "
                    "RETURNS (out_value INT) AS BEGIN "
                    "out_value = tenant_id + 2; "
                    "INSERT INTO block_users VALUES (:out_value, 'Hank'); "
                    "END"
                ).rowcount,
                1,
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK AS BEGIN "
                    "SUSPEND; "
                    "INSERT INTO block_users VALUES (4, 'Dave'); "
                    "END"
                ).rowcount,
                1,
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK (tenant_id INT = 0) "
                    "RETURNS (out_value INT) AS BEGIN "
                    "IF (tenant_id = 1) THEN "
                    "BEGIN out_value = tenant_id + 1; END "
                    "ELSE BEGIN out_value = 5; END; "
                    "INSERT INTO block_users VALUES (:out_value, 'Lia'); "
                    "END"
                ).rowcount,
                1,
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK RETURNS (counter INT) AS BEGIN "
                    "counter = 0; "
                    "WHILE (counter < 3) DO BEGIN "
                    "counter = counter + 1; "
                    "INSERT INTO block_users VALUES (:counter + 10, 'Loop'); "
                    "END END"
                ).rowcount,
                3,
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK AS BEGIN "
                    "CREATE OR ALTER PROCEDURE sp_block(IN tenant_id INT) "
                    "BEGIN END; END"
                ).rowcount,
                0,
            )
            self.assertIsNotNone(
                database.database.get_procedure("sp_block")
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, name FROM block_users ORDER BY id, name"
                ).fetchall(),
                [
                    (1, "Alice"),
                    (2, "Bob"),
                    (3, "Hank"),
                    (4, "Dave"),
                    (5, "Lia"),
                    (11, "Loop"),
                    (12, "Loop"),
                    (13, "Loop"),
                ],
            )

    def test_firebird_execute_block_for_loops(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE loop_numbers (id INT)")
            connection.execute("INSERT INTO loop_numbers VALUES (1), (2), (3)")
            connection.execute(
                "CREATE TABLE loop_users (id INT, name VARCHAR(20))"
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK RETURNS (counter INT) AS BEGIN "
                    "FOR SELECT id FROM loop_numbers ORDER BY id "
                    "INTO counter DO BEGIN "
                    "INSERT INTO loop_users VALUES "
                    "(:counter + 100, 'ForSelect'); END END"
                ).rowcount,
                3,
            )
            self.assertEqual(
                connection.execute(
                    "EXECUTE BLOCK RETURNS (counter INT) AS BEGIN "
                    "FOR EXECUTE STATEMENT "
                    "('SELECT id FROM loop_numbers WHERE id >= :min_id "
                    "ORDER BY id') (min_id := 2) INTO counter DO BEGIN "
                    "INSERT INTO loop_users VALUES "
                    "(:counter + 200, 'ForExec'); END END"
                ).rowcount,
                2,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, name FROM loop_users ORDER BY id"
                ).fetchall(),
                [
                    (101, "ForSelect"),
                    (102, "ForSelect"),
                    (103, "ForSelect"),
                    (202, "ForExec"),
                    (203, "ForExec"),
                ],
            )

    def test_firebird_gdscode_alias_handlers(self) -> None:
        duplicate_aliases = (
            "no_dup",
            "duplicate_key",
            "unique_key_violation",
            "primary_key_violation",
            "primary_key",
            "primary_key_exists",
            "no_dup, primary_key",
        )
        for alias in duplicate_aliases:
            with self.subTest(kind="duplicate", selector=alias):
                with NativeDatabase("firebird") as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE gds_users "
                        "(id INT PRIMARY KEY, name VARCHAR(20))"
                    )
                    connection.execute(
                        "INSERT INTO gds_users VALUES (1, 'Seed')"
                    )
                    connection.execute("CREATE TABLE gds_audit (id INT)")
                    cursor = connection.execute(
                        "EXECUTE BLOCK AS BEGIN "
                        "EXECUTE STATEMENT 'INSERT INTO gds_users "
                        "VALUES (1, ''Fail'')'; "
                        f"WHEN GDSCODE {alias} DO BEGIN "
                        "INSERT INTO gds_audit VALUES (21); END END"
                    )
                    self.assertEqual(cursor.rowcount, 1)
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM gds_audit"
                        ).fetchall(),
                        [(21,)],
                    )

        null_aliases = (
            "not_null_violation",
            "primary_key_notnull",
            "not_valid",
            "column_cannot_be_null",
        )
        for alias in null_aliases:
            with self.subTest(kind="null", selector=alias):
                with NativeDatabase("firebird") as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE gds_users "
                        "(id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)"
                    )
                    connection.execute("CREATE TABLE gds_audit (id INT)")
                    cursor = connection.execute(
                        "EXECUTE BLOCK AS BEGIN "
                        "EXECUTE STATEMENT 'INSERT INTO gds_users "
                        "VALUES (2, NULL)'; "
                        f"WHEN GDSCODE {alias} DO BEGIN "
                        "INSERT INTO gds_audit VALUES (22); END END"
                    )
                    self.assertEqual(cursor.rowcount, 1)
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM gds_audit"
                        ).fetchall(),
                        [(22,)],
                    )

        with NativeDatabase("firebird") as database:
            for alias, audit_id, operation in (
                ("foreign_key", 23, "INSERT INTO gds_children VALUES (999)"),
                ("foreign_key_violation", 23, "INSERT INTO gds_children VALUES (999)"),
                ("referenced_row", 24, "DELETE FROM gds_parents WHERE id = 1"),
                ("row_is_referenced", 24, "DELETE FROM gds_parents WHERE id = 1"),
            ):
                with self.subTest(kind="fk", selector=alias):
                    with database.session() as connection:
                        connection.execute(
                            "CREATE TABLE gds_parents (id INT PRIMARY KEY)"
                        )
                        connection.execute(
                            "CREATE TABLE gds_children (pid INT, "
                            "FOREIGN KEY (pid) REFERENCES gds_parents(id))"
                        )
                        connection.execute(
                            "INSERT INTO gds_parents VALUES (1)"
                        )
                        connection.execute(
                            "INSERT INTO gds_children VALUES (1)"
                        )
                        connection.execute("CREATE TABLE gds_audit (id INT)")
                        cursor = connection.execute(
                            "EXECUTE BLOCK AS BEGIN "
                            f"EXECUTE STATEMENT '{operation}'; "
                            f"WHEN GDSCODE {alias} DO BEGIN "
                            f"INSERT INTO gds_audit VALUES ({audit_id}); "
                            "END END"
                        )
                        self.assertEqual(cursor.rowcount, 1)
                        self.assertEqual(
                            connection.execute(
                                "SELECT id FROM gds_audit"
                            ).fetchall(),
                            [(audit_id,)],
                        )
                        connection.execute("DROP TABLE gds_children")
                        connection.execute("DROP TABLE gds_parents")
                        connection.execute("DROP TABLE gds_audit")

    def test_postgresql_regex_decode_and_to_hex_helpers(self) -> None:
        with NativeDatabase("postgresql") as database:
            with database.session() as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT TO_HEX(255), TO_HEX(-1)"
                    ).fetchone(),
                    ("ff", "ffffffffffffffff"),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT REGEXP_MATCH("
                        "'abc123', '([a-z]+)([0-9]+)')"
                    ).fetchone(),
                    (["abc", "123"],),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT REGEXP_MATCH('abc', 'b')"
                    ).fetchone(),
                    (["b"],),
                )
                self.assertIsNone(
                    connection.execute(
                        "SELECT REGEXP_MATCH('abc', 'z')"
                    ).fetchone()[0]
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT DECODE('4142', 'hex'), "
                        "DECODE('QUI=', 'base64')"
                    ).fetchone(),
                    (b"AB", b"AB"),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT TO_CHAR(1234.5, '9999D00')"
                    ).fetchone(),
                    (" 1234.50",),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT FORMAT('hello %s, %I, %L, %%', "
                        "'Ana', 'User Name', 'O''Reilly')"
                    ).fetchone(),
                    ('hello Ana, "User Name", \'O\'\'Reilly\', %',),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT TO_ASCII('José'), "
                        "NORMALIZE('e\u0301', 'NFC')"
                    ).fetchone(),
                    ("Jose", "\u00e9"),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT INET_SAME_FAMILY("
                        "'192.168.10.5/24', '10.0.0.1/8')"
                    ).fetchone(),
                    (True,),
                )

    def test_postgresql_array_catalog(self) -> None:
        with NativeDatabase("postgresql") as database:
            with database.session() as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT ARRAY_TO_STRING("
                        "STRING_TO_ARRAY('a,b', ','), ';'), "
                        "ARRAY_LENGTH(STRING_TO_ARRAY('a,b', ','), 1), "
                        "ARRAY_LOWER(STRING_TO_ARRAY('a,b', ','), 1), "
                        "ARRAY_UPPER(STRING_TO_ARRAY('a,b', ','), 1), "
                        "ARRAY_POSITION(STRING_TO_ARRAY('a,b', ','), 'b')"
                    ).fetchone(),
                    ("a;b", 2, 1, 2, 2),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT ARRAY_DIMS(STRING_TO_ARRAY('a,b', ',')), "
                        "ARRAY_NDIMS(STRING_TO_ARRAY('a,b', ','))"
                    ).fetchone(),
                    ("[1:2]", 1),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT ARRAY_APPEND(STRING_TO_ARRAY('a,b', ','), 'c'), "
                        "ARRAY_PREPEND('z', STRING_TO_ARRAY('a,b', ',')), "
                        "ARRAY_CAT(STRING_TO_ARRAY('a,b', ','), "
                        "STRING_TO_ARRAY('c,d', ',')), "
                        "ARRAY_REMOVE(STRING_TO_ARRAY('a,b,a', ','), 'a'), "
                        "ARRAY_REPLACE(STRING_TO_ARRAY('a,b,a', ','), 'a', 'x'), "
                        "ARRAY_POSITIONS(STRING_TO_ARRAY('a,b,a', ','), 'a')"
                    ).fetchone(),
                    (
                        ["a", "b", "c"],
                        ["z", "a", "b"],
                        ["a", "b", "c", "d"],
                        ["b"],
                        ["x", "b", "x"],
                        [1, 3],
                    ),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT ARRAY_TO_JSON(STRING_TO_ARRAY('a,b', ','))"
                    ).fetchone(),
                    ('["a","b"]',),
                )

    def test_postgresql_json_and_object_aggregates(self) -> None:
        from decimal import Decimal

        with NativeDatabase("postgresql") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE json_users (id INT, name VARCHAR(20))"
                )
                connection.execute(
                    "INSERT INTO json_users VALUES (1, 'Ana'), (2, 'Bob')"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT TO_JSON(1), TO_JSONB('Ana'), "
                        "ROW_TO_JSON('Ana'), JSON_SCALAR(123), "
                        "JSON_SERIALIZE('Ana')"
                    ).fetchone(),
                    ("1", '"Ana"', '"Ana"', "123", '"Ana"'),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT JSONB_PATH_EXISTS("
                        "'{\"user\":{\"name\":\"Ana\"}}', "
                        "'$.user.name'), "
                        "JSONB_PATH_QUERY_ARRAY("
                        "'{\"user\":{\"name\":\"Ana\"}}', "
                        "'$.user.name')"
                    ).fetchone(),
                    (True, '["Ana"]'),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT JSON_TYPEOF('{\"a\":1}'), "
                        "JSONB_TYPEOF('[1,2]'), "
                        "JSON_ARRAY_LENGTH('[1,2,3]'), "
                        "JSONB_ARRAY_LENGTH('[1,2]')"
                    ).fetchone(),
                    ("object", "array", 3, 2),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT JSON_EXTRACT_PATH("
                        "'{\"a\":{\"b\":[1,2,3]}}', 'a', 'b', '0'), "
                        "JSONB_EXTRACT_PATH("
                        "'{\"a\":{\"b\":[1,2,3]}}', 'a', 'b', '1'), "
                        "JSON_EXTRACT_PATH_TEXT("
                        "'{\"user\":{\"name\":\"Ana\"}}', 'user', 'name')"
                    ).fetchone(),
                    ("1", "2", "Ana"),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT JSON_STRIP_NULLS("
                        "'{\"user\":{\"name\":\"Ana\",\"nickname\":null},"
                        "\"status\":null}'), "
                        "JSONB_STRIP_NULLS("
                        "'{\"user\":{\"name\":\"Bob\",\"nickname\":null},"
                        "\"status\":null}')"
                    ).fetchone(),
                    (
                        '{"user":{"name":"Ana"}}',
                        '{"user":{"name":"Bob"}}',
                    ),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT JSONB_SET("
                        "'{\"user\":{\"name\":\"Ana\"}}', "
                        "STRING_TO_ARRAY('user,name', ','), 'Bob'), "
                        "JSONB_SET_LAX("
                        "'{\"user\":{\"name\":\"Ana\"}}', "
                        "STRING_TO_ARRAY('user,name', ','), "
                        "NULL, true, 'delete_key'), "
                        "JSONB_INSERT("
                        "'{\"tags\":[\"a\",\"c\"]}', "
                        "STRING_TO_ARRAY('tags,1', ','), 'b')"
                    ).fetchone(),
                    (
                        '{"user":{"name":"Bob"}}',
                        '{"user":{}}',
                        '{"tags":["a","b","c"]}',
                    ),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT ARRAY_AGG(name), JSON_AGG(name), "
                        "JSONB_AGG(name), JSON_ARRAYAGG(name) "
                        "FROM json_users"
                    ).fetchone(),
                    (
                        ["Ana", "Bob"],
                        '["Ana","Bob"]',
                        '["Ana","Bob"]',
                        '["Ana","Bob"]',
                    ),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT JSON_OBJECT_AGG(id, name), "
                        "JSON_OBJECT_AGG_STRICT(id, name), "
                        "JSON_OBJECT_AGG_UNIQUE(id, name), "
                        "JSON_OBJECT_AGG_UNIQUE_STRICT(id, name), "
                        "JSONB_OBJECT_AGG(id, name), "
                        "JSONB_OBJECT_AGG_STRICT(id, name), "
                        "JSONB_OBJECT_AGG_UNIQUE(id, name), "
                        "JSONB_OBJECT_AGG_UNIQUE_STRICT(id, name), "
                        "JSON_OBJECTAGG(id, name) FROM json_users"
                    ).fetchone(),
                    ('{"1":"Ana","2":"Bob"}',) * 9,
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT BOOL_AND(id > 0), BOOL_OR(name = 'Ana'), "
                        "EVERY(id > 0), SIGN(-10), TO_NUMBER('123.45') "
                        "FROM json_users GROUP BY id ORDER BY id LIMIT 1"
                    ).fetchone(),
                    (True, True, True, -1, Decimal("123.45")),
                )
                pretty = connection.execute(
                    "SELECT JSONB_PRETTY("
                    "'{\"a\":1,\"b\":{\"c\":2}}')"
                ).fetchone()[0]
                self.assertIn("\n", pretty)
                self.assertIn('"a": 1', pretty)
                self.assertIn('"c": 2', pretty)

    def test_mariadb_network_uuid_and_json_append_catalog(self) -> None:
        import uuid

        with NativeDatabase("mariadb") as database:
            with database.session() as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT INET_ATON('127.0.0.1'), "
                        "INET_NTOA(2130706433), "
                        "INET6_NTOA(INET6_ATON('::1'))"
                    ).fetchone(),
                    (2130706433, "127.0.0.1", "::1"),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT IS_IPV4('192.168.0.1'), "
                        "IS_IPV6('::1'), "
                        "IS_IPV4_COMPAT('::192.168.0.1'), "
                        "IS_IPV4_MAPPED('::ffff:192.168.0.1'), "
                        "IS_UUID('550e8400-e29b-41d4-a716-446655440000')"
                    ).fetchone(),
                    (1, 1, 1, 1, 1),
                )
                generated = connection.execute("SELECT UUID()").fetchone()[0]
                self.assertIsInstance(uuid.UUID(generated), uuid.UUID)
                self.assertEqual(
                    connection.execute(
                        "SELECT JSON_APPEND('[1,2]', '$', 3), "
                        "DATEDIFF_BIG('2024-01-02', '2024-01-01')"
                    ).fetchone(),
                    ("[1,2,3]", 1),
                )

    def test_sqlserver_date_metadata_sequence_and_split(self) -> None:
        from datetime import datetime
        import os
        import socket

        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT DATEPART(millisecond, "
                        "'2020-02-10T10:11:12.124'), "
                        "DATEPART(dayofyear, '2020-02-14'), "
                        "DATENAME(dayofyear, '2020-02-14'), "
                        "DATEPART(dy, '2020-02-14'), "
                        "DATENAME(y, '2020-02-14')"
                    ).fetchone(),
                    (124, 45, "45", 45, "45"),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT DATEADD(millisecond, 1, "
                        "'2020-02-10T10:11:12.123'), "
                        "DATEADD(dayofyear, 1, '2020-02-14'), "
                        "DATEADD(y, 1, '2020-02-14'), "
                        "DATEADD(weekday, 1, '2020-02-16')"
                    ).fetchone(),
                    (
                        datetime(2020, 2, 10, 10, 11, 12, 124000),
                        datetime(2020, 2, 15),
                        datetime(2020, 2, 15),
                        datetime(2020, 2, 17),
                    ),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT DATENAME(weekday, '2020-02-16'), "
                        "DATEPART(weekday, '2020-02-16'), "
                        "DATENAME(dw, '2020-02-16'), "
                        "DATEPART(w, '2020-02-16'), "
                        "DATEPART(week, '2007-04-21'), "
                        "DATEPART(iso_week, '2021-01-01'), "
                        "DATENAME(iso_week, '2021-01-01')"
                    ).fetchone(),
                    ("Sunday", 1, "Sunday", 1, 16, 53, "53"),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT DATEDIFF(week, "
                        "'2005-12-31T23:59:59.9999999', "
                        "'2006-01-01T00:00:00.0000000'), "
                        "DATEDIFF(dw, '2020-02-16', '2020-02-17')"
                    ).fetchone(),
                    (1, 1),
                )
                for sql in (
                    "SELECT DATEADD(iso_week, 1, '2021-01-01')",
                    "SELECT DATEDIFF(iso_week, '2021-01-01', '2021-01-08')",
                ):
                    with self.assertRaises(UnsupportedFeatureError):
                        connection.execute(sql)

                self.assertEqual(
                    connection.execute(
                        "SELECT DATALENGTH('AB'), GROUPING(1), "
                        "GROUPING_ID(1, 2), HOST_ID(), HOST_NAME(), "
                        "IS_MEMBER('db_owner'), "
                        "IS_ROLEMEMBER('db_datareader'), "
                        "IS_SRVROLEMEMBER('sysadmin'), "
                        "ISDATE('2020-01-01'), ISDATE('invalid'), "
                        "PATINDEX('%Bob%', 'Ana Bob'), "
                        "PATINDEX('%Z%', 'Ana Bob'), "
                        "SESSION_CONTEXT(N'missing')"
                    ).fetchone(),
                    (
                        2,
                        0,
                        0,
                        os.getpid(),
                        socket.gethostname(),
                        1,
                        1,
                        1,
                        1,
                        0,
                        5,
                        0,
                        None,
                    ),
                )

                connection.execute(
                    "CREATE SEQUENCE seq_sqlserver START WITH 1 INCREMENT BY 1"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT NEXT VALUE FOR seq_sqlserver"
                    ).fetchone(),
                    (1,),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT NEXT VALUE FOR seq_sqlserver"
                    ).fetchone(),
                    (2,),
                )

                connection.execute(
                    "CREATE TABLE split_users (id INT, email VARCHAR(50))"
                )
                connection.execute(
                    "INSERT INTO split_users VALUES (3, 'red,blue')"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT part.value FROM split_users u "
                        "CROSS APPLY STRING_SPLIT(u.email, ',') part "
                        "WHERE u.id = 3"
                    ).fetchall(),
                    [("red",), ("blue",)],
                )

    def test_postgresql_ilike_window_and_sequence_catalog(self) -> None:
        with NativeDatabase("postgresql") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE window_users (id INT, name VARCHAR(20))"
                )
                connection.execute(
                    "INSERT INTO window_users VALUES (1, 'Ana'), (2, 'Bob')"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT name ILIKE 'a%', name NOT ILIKE 'a%', "
                        "name LIKE 'a%' FROM window_users WHERE id = 1"
                    ).fetchone(),
                    (True, False, False),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT ROW_NUMBER() OVER (ORDER BY id), "
                        "RANK() OVER (ORDER BY LENGTH(name)), "
                        "DENSE_RANK() OVER (ORDER BY LENGTH(name)) "
                        "FROM window_users ORDER BY id"
                    ).fetchall(),
                    [(1, 1, 1), (2, 1, 1)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT LAG(name) OVER (ORDER BY id), "
                        "LEAD(name) OVER (ORDER BY id) "
                        "FROM window_users ORDER BY id"
                    ).fetchall(),
                    [(None, "Bob"), ("Ana", None)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT FIRST_VALUE(name) OVER (ORDER BY id "
                        "ROWS BETWEEN UNBOUNDED PRECEDING "
                        "AND UNBOUNDED FOLLOWING), "
                        "LAST_VALUE(name) OVER (ORDER BY id "
                        "ROWS BETWEEN UNBOUNDED PRECEDING "
                        "AND UNBOUNDED FOLLOWING), "
                        "NTH_VALUE(name, 2) OVER (ORDER BY id "
                        "ROWS BETWEEN UNBOUNDED PRECEDING "
                        "AND UNBOUNDED FOLLOWING) "
                        "FROM window_users ORDER BY id"
                    ).fetchall(),
                    [("Ana", "Bob", "Bob"), ("Ana", "Bob", "Bob")],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT NTILE(2) OVER (ORDER BY id), "
                        "PERCENT_RANK() OVER (ORDER BY id), "
                        "CUME_DIST() OVER (ORDER BY id) "
                        "FROM window_users ORDER BY id"
                    ).fetchall(),
                    [(1, 0.0, 0.5), (2, 1.0, 1.0)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT CASE WHEN id = 1 THEN 'first' "
                        "ELSE 'other' END, "
                        "2 = ANY (SELECT id FROM window_users), "
                        "1 = SOME (SELECT id FROM window_users) "
                        "FROM window_users WHERE id = 1"
                    ).fetchone(),
                    ("first", True, True),
                )

                connection.execute("CREATE SEQUENCE seq_users START WITH 1")
                self.assertEqual(
                    connection.execute(
                        "SELECT NEXTVAL('seq_users'), CURRVAL('seq_users'), "
                        "SETVAL('seq_users', 5, true), LASTVAL(), "
                        "NEXTVAL('seq_users')"
                    ).fetchone(),
                    (1, 1, 5, 5, 6),
                )

    def test_sqlserver_identity_transaction_and_textsize_helpers(self) -> None:
        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                self.assertEqual(
                    connection.execute("SELECT @@TEXTSIZE, TEXTSIZE").fetchone(),
                    (-1, -1),
                )
                sequential = connection.execute(
                    "SELECT NEWSEQUENTIALID()"
                ).fetchone()[0]
                self.assertEqual(str(sequential).split("-")[2][0], "1")
                connection.execute(
                    "CREATE TABLE sequential_guid_users "
                    "(id UNIQUEIDENTIFIER NOT NULL DEFAULT NEWSEQUENTIALID())"
                )
                connection.execute(
                    "INSERT INTO sequential_guid_users (id) VALUES (DEFAULT)"
                )
                generated = connection.execute(
                    "SELECT id FROM sequential_guid_users"
                ).fetchone()[0]
                self.assertEqual(str(generated).split("-")[2][0], "1")
                connection.execute(
                    "CREATE TABLE identity_users "
                    "(id INT IDENTITY PRIMARY KEY, name VARCHAR(20))"
                )
                connection.execute(
                    "INSERT INTO identity_users (name) VALUES ('Auto')"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT SCOPE_IDENTITY(), @@IDENTITY, "
                        "IDENT_CURRENT('identity_users')"
                    ).fetchone(),
                    (1, 1, 1),
                )
                connection.execute(
                    "UPDATE identity_users SET name = 'Ana Updated' "
                    "WHERE id = 1"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT @@ROWCOUNT, ROWCOUNT_BIG()"
                    ).fetchone(),
                    (1, 1),
                )

        with NativeDatabase("sqlserver") as database:
            connection = database.connect()
            try:
                connection.begin()
                self.assertEqual(
                    connection.execute(
                        "SELECT XACT_STATE(), CURRENT_TRANSACTION_ID()"
                    ).fetchone(),
                    (1, 1),
                )
                connection.rollback()
            finally:
                connection.close()

    def test_sqlserver_and_postgresql_scalar_function_ddl(self) -> None:
        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE FUNCTION fn_sql_users("
                    "@base_value INT, @increment_value INT) RETURNS INT "
                    "AS BEGIN RETURN @base_value + @increment_value END"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT fn_sql_users(40, 2)"
                    ).fetchone(),
                    (42,),
                )
                connection.execute("DROP FUNCTION fn_sql_users")
                with self.assertRaises(ProgrammingError):
                    connection.execute("SELECT fn_sql_users(40, 2)")

        with NativeDatabase("postgresql") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE FUNCTION fn_pg_users("
                    "base_value integer, increment_value integer) "
                    "RETURNS integer AS "
                    "'SELECT base_value + increment_value' LANGUAGE SQL"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT fn_pg_users(40, 2)"
                    ).fetchone(),
                    (42,),
                )
                connection.execute(
                    "CREATE OR REPLACE FUNCTION fn_pg_users("
                    "base_value integer, increment_value integer) "
                    "RETURNS integer AS "
                    "'SELECT base_value + increment_value + 1' LANGUAGE SQL"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT fn_pg_users(40, 2)"
                    ).fetchone(),
                    (43,),
                )
                connection.execute(
                    "DROP FUNCTION IF EXISTS fn_pg_users(integer, integer)"
                )
                with self.assertRaises(ProgrammingError):
                    connection.execute("SELECT fn_pg_users(40, 2)")

    def test_sqlserver_system_and_metadata_identifiers(self) -> None:
        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE system_users "
                    "(id INT, name VARCHAR(20), email VARCHAR(50))"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT @@DATEFIRST, @@SPID, @@MAX_PRECISION, "
                        "APP_NAME()"
                    ).fetchone(),
                    (7, 1, 38, "DbSqlLikeMem"),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT CONNECTIONPROPERTY('local_net_address'), "
                        "CONNECTIONPROPERTY('net_transport'), "
                        "DATABASEPROPERTYEX('DefaultSchema', 'Status'), "
                        "DATABASEPROPERTYEX('DefaultSchema', 'Updateability'), "
                        "DATABASE_PRINCIPAL_ID('dbo'), CURRENT_USER"
                    ).fetchone(),
                    ("127.0.0.1", "TCP", "ONLINE", "READ_WRITE", 1, "dbo"),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT "
                        "COLUMNPROPERTY(OBJECT_ID('system_users'), "
                        "'name', 'ColumnId'), "
                        "COLUMNPROPERTY(OBJECT_ID('system_users'), "
                        "'email', 'AllowsNull'), "
                        "COL_LENGTH('system_users', 'id'), "
                        "COL_NAME(OBJECT_ID('system_users'), 2), "
                        "DB_ID(), DB_NAME(), OBJECT_ID('system_users'), "
                        "OBJECTPROPERTY(OBJECT_ID('system_users'), 'IsTable'), "
                        "OBJECT_NAME(OBJECT_ID('system_users')), "
                        "OBJECT_SCHEMA_NAME(OBJECT_ID('system_users'))"
                    ).fetchone(),
                    (
                        2,
                        1,
                        4,
                        "name",
                        1,
                        "DefaultSchema",
                        1,
                        1,
                        "system_users",
                        "DefaultSchema",
                    ),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT ORIGINAL_DB_NAME(), SCHEMA_ID(), "
                        "SCHEMA_NAME(), SERVERPROPERTY('ProductVersion'), "
                        "ORIGINAL_LOGIN(), CURRENT_REQUEST_ID()"
                    ).fetchone(),
                    ("DefaultSchema", 1, "dbo", "2022", "sa", 1),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT TYPE_ID('int'), TYPE_NAME(56), "
                        "TYPEPROPERTY('int', 'OwnerId'), "
                        "SESSIONPROPERTY('ANSI_NULLS'), SUSER_SNAME(), "
                        "SUSER_ID('sa'), USER_NAME(), USER_ID('dbo')"
                    ).fetchone(),
                    (56, "int", 1, 1, "sa", 1, "dbo", 1),
                )

    def test_sqlserver_string_split_ordinal_and_outer_apply(self) -> None:
        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE split_users "
                    "(id INT, email VARCHAR(50))"
                )
                connection.execute(
                    "INSERT INTO split_users VALUES "
                    "(1, 'red,blue,green'), (2, NULL)"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT part.value, part.ordinal "
                        "FROM split_users u "
                        "CROSS APPLY STRING_SPLIT(u.email, ',', 1) part "
                        "WHERE u.id = 1 ORDER BY part.ordinal"
                    ).fetchall(),
                    [("red", 1), ("blue", 2), ("green", 3)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT part.value, part.ordinal "
                        "FROM split_users u "
                        "CROSS APPLY STRING_SPLIT("
                        "u.email, ',', CAST(1 AS DECIMAL(10,2))) part "
                        "WHERE u.id = 1 ORDER BY part.ordinal"
                    ).fetchall(),
                    [("red", 1), ("blue", 2), ("green", 3)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT u.id, part.value "
                        "FROM split_users u "
                        "OUTER APPLY STRING_SPLIT(u.email, ',') part "
                        "ORDER BY u.id, part.value"
                    ).fetchall(),
                    [(1, "blue"), (1, "green"), (1, "red"), (2, None)],
                )
                for flag in ("'1.0'", "'0.0'", "2"):
                    with self.assertRaises(ProgrammingError) as error:
                        connection.execute(
                            "SELECT part.value "
                            "FROM split_users u "
                            f"CROSS APPLY STRING_SPLIT(u.email, ',', {flag}) part"
                        )
                    self.assertIn(
                        "enable_ordinal",
                        str(error.exception).casefold(),
                    )

    def test_sqlserver_table_hints(self) -> None:
        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE hint_users (id INT, name VARCHAR(20))"
                )
                connection.execute(
                    "INSERT INTO hint_users VALUES (10, 'Hint User')"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT name FROM hint_users "
                        "WITH (NOLOCK, INDEX([IX_Hint_Users_Name])) "
                        "WHERE id = 10"
                    ).fetchone(),
                    ("Hint User",),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT name FROM hint_users u "
                        "WITH (NOLOCK) WHERE u.id = 10"
                    ).fetchone(),
                    ("Hint User",),
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT name FROM hint_users "
                        "WITH (READPAST) WHERE id = 10"
                    ).fetchone(),
                    ("Hint User",),
                )

    def test_sqlserver_default_window_frames_and_peers(self) -> None:
        from decimal import Decimal

        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE frame_users (id INT, name VARCHAR(20))"
                )
                connection.execute(
                    "INSERT INTO frame_users VALUES (1, 'Ana'), (2, 'Bob')"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) OVER (ORDER BY LEN(name)), "
                        "SUM(id) OVER (ORDER BY LEN(name)), "
                        "AVG(id) OVER (ORDER BY LEN(name)), "
                        "MAX(id) OVER (ORDER BY LEN(name)) "
                        "FROM frame_users ORDER BY id"
                    ).fetchall(),
                    [(2, 3, Decimal("1.5"), 2), (2, 3, Decimal("1.5"), 2)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT LAST_VALUE(name) OVER (ORDER BY id), "
                        "NTH_VALUE(name, 2) OVER (ORDER BY id) "
                        "FROM frame_users ORDER BY id"
                    ).fetchall(),
                    [("Ana", None), ("Bob", "Bob")],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT "
                        "COUNT(*) OVER (ORDER BY LEN(name) ROWS BETWEEN "
                        "UNBOUNDED PRECEDING AND CURRENT ROW), "
                        "COUNT(*) OVER (ORDER BY LEN(name) RANGE BETWEEN "
                        "UNBOUNDED PRECEDING AND CURRENT ROW), "
                        "SUM(id) OVER (ORDER BY LEN(name) ROWS BETWEEN "
                        "UNBOUNDED PRECEDING AND CURRENT ROW), "
                        "SUM(id) OVER (ORDER BY LEN(name) RANGE BETWEEN "
                        "UNBOUNDED PRECEDING AND CURRENT ROW) "
                        "FROM frame_users ORDER BY id"
                    ).fetchall(),
                    [(1, 2, 1, 3), (2, 2, 3, 3)],
                )

    def test_sqlserver_schema_qualified_openjson_and_strict_paths(
        self,
    ) -> None:
        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE openjson_users "
                    "(id INT, email VARCHAR(300))"
                )
                connection.execute(
                    "INSERT INTO openjson_users VALUES "
                    "(898, '[{\"Name\":\"red\","
                    "\"Payload\":{\"kind\":\"primary\"}}]'), "
                    "(861, '{\"items\":[{\"Name.With.Dot\":\"red\"},"
                    "{\"Name.With.Dot\":\"blue\"}]}'), "
                    "(862, '[{\"Name\":\"red\"}]')"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT data.Name, data.PayloadJson "
                        "FROM openjson_users u "
                        "CROSS APPLY dbo.OPENJSON(u.email) WITH ("
                        "Name NVARCHAR(20) '$.Name', "
                        "PayloadJson NVARCHAR(MAX) '$.Payload' AS JSON"
                        ") data WHERE u.id = 898"
                    ).fetchall(),
                    [("red", '{"kind":"primary"}')],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT data.Color "
                        "FROM openjson_users u "
                        "CROSS APPLY OPENJSON("
                        "u.email, 'lax $.items[1]') WITH ("
                        "Color NVARCHAR(20) '$.\"Name.With.Dot\"'"
                        ") data WHERE u.id = 861"
                    ).fetchall(),
                    [("blue",)],
                )
                with self.assertRaises(ProgrammingError) as strict_error:
                    connection.execute(
                        "SELECT data.Qty "
                        "FROM openjson_users u "
                        "CROSS APPLY OPENJSON(u.email) WITH ("
                        "Qty INT 'strict $.Qty') data "
                        "WHERE u.id = 862"
                    )
                self.assertIn("strict", str(strict_error.exception).casefold())
                self.assertIn("Qty", str(strict_error.exception))
                connection.execute(
                    "CREATE TABLE split_tokens (tokens VARCHAR(50))"
                )
                connection.execute(
                    "INSERT INTO split_tokens VALUES ('red,blue,green')"
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT part.value, part.ordinal "
                        "FROM split_tokens u "
                        "CROSS APPLY dbo.STRING_SPLIT(u.tokens, ',', 1) part "
                        "ORDER BY part.ordinal"
                    ).fetchall(),
                    [("red", 1), ("blue", 2), ("green", 3)],
                )

    def test_sqlserver_for_json_nested_auto_and_fragments(self) -> None:
        import json

        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE forjson_users "
                    "(id INT, name VARCHAR(20), email VARCHAR(200))"
                )
                connection.execute(
                    "CREATE TABLE forjson_orders "
                    "(orderid INT, userid INT, amount DECIMAL(10,2))"
                )
                connection.execute(
                    "INSERT INTO forjson_users VALUES "
                    "(881, 'Ana', 'ana@example.com'), "
                    "(882, 'Bia', NULL), "
                    "(891, 'Ana', NULL), (892, 'Bia', NULL), "
                    "(895, 'Bia', NULL), "
                    "(893, 'Ana', '{\"profile\":{\"active\":true,"
                    "\"roles\":[\"admin\",\"ops\"]}}')"
                )
                connection.execute(
                    "INSERT INTO forjson_orders VALUES "
                    "(9901, 891, 10.50), (9902, 891, 19.75), "
                    "(9903, 892, 7.00)"
                )
                path_json = connection.execute(
                    "SELECT u.Id AS [User.Id], "
                    "u.Name AS [User.Name], "
                    "u.Email AS [User.Email] "
                    "FROM forjson_users u WHERE u.Id IN (881, 882) "
                    "ORDER BY u.Id FOR JSON PATH, ROOT('users')"
                ).fetchone()[0]
                self.assertEqual(
                    json.loads(path_json),
                    {
                        "users": [
                            {
                                "User": {
                                    "Id": 881,
                                    "Name": "Ana",
                                    "Email": "ana@example.com",
                                }
                            },
                            {"User": {"Id": 882, "Name": "Bia"}},
                        ]
                    },
                )
                auto_json = connection.execute(
                    "SELECT u.Id, u.Name, o.OrderId, o.Amount "
                    "FROM forjson_users u JOIN forjson_orders o "
                    "ON o.UserId = u.Id WHERE u.Id IN (891, 892) "
                    "ORDER BY u.Id, o.OrderId FOR JSON AUTO"
                ).fetchone()[0]
                self.assertEqual(
                    json.loads(auto_json),
                    [
                        {
                            "Id": 891,
                            "Name": "Ana",
                            "o": [
                                {"OrderId": 9901, "Amount": "10.50"},
                                {"OrderId": 9902, "Amount": "19.75"},
                            ],
                        },
                        {
                            "Id": 892,
                            "Name": "Bia",
                            "o": [{"OrderId": 9903, "Amount": "7.00"}],
                        },
                    ],
                )
                left_json = connection.execute(
                    "SELECT u.Id, u.Name, o.OrderId, o.Amount "
                    "FROM forjson_users u LEFT JOIN forjson_orders o "
                    "ON o.UserId = u.Id WHERE u.Id IN (891, 895) "
                    "ORDER BY u.Id, o.OrderId "
                    "FOR JSON AUTO, INCLUDE_NULL_VALUES"
                ).fetchone()[0]
                documents = json.loads(left_json)
                self.assertEqual(len(documents), 2)
                self.assertIn("o", documents[0])
                self.assertNotIn("o", documents[1])
                json_query = connection.execute(
                    "SELECT JSON_QUERY(u.Email, '$.profile') "
                    "AS [User.Profile] FROM forjson_users u "
                    "WHERE u.Id = 893 FOR JSON PATH, WITHOUT_ARRAY_WRAPPER"
                ).fetchone()[0]
                self.assertEqual(
                    json.loads(json_query)["User"]["Profile"]["roles"],
                    ["admin", "ops"],
                )
                openjson_fragment = connection.execute(
                    "SELECT profile.Profile AS [User.Profile] "
                    "FROM forjson_users u CROSS APPLY OPENJSON(u.Email) "
                    "WITH (Profile nvarchar(max) '$.profile' AS JSON) profile "
                    "WHERE u.Id = 893 FOR JSON PATH, WITHOUT_ARRAY_WRAPPER"
                ).fetchone()[0]
                self.assertEqual(
                    json.loads(openjson_fragment)["User"]["Profile"]["active"],
                    True,
                )
                with self.assertRaises(ProgrammingError) as conflict:
                    connection.execute(
                        "SELECT 1 AS [Movement.Something.LocationName], "
                        "2 AS [Movement.Transporter.Id], "
                        "3 AS [Movement.Something.Destination] "
                        "FOR JSON PATH, WITHOUT_ARRAY_WRAPPER"
                    )
                self.assertIn(
                    "FOR JSON PATH",
                    str(conflict.exception),
                )

    def test_sqlserver_pivot_variance_and_metadata(self) -> None:
        with NativeDatabase("sqlserver") as database:
            with database.session() as connection:
                for aggregate, expected in (
                    ("STDEV", (2 ** 0.5, 8 ** 0.5)),
                    ("STDEVP", (1.0, 2.0)),
                    ("VAR", (2.0, 8.0)),
                    ("VARP", (1.0, 4.0)),
                ):
                    with self.subTest(aggregate=aggregate):
                        sql = (
                            "SELECT p.T10, p.T20 FROM ("
                            "SELECT 10 AS TenantId, "
                            "CAST(2.0 AS DECIMAL(10,2)) AS Amount "
                            "UNION ALL SELECT 10, CAST(4.0 AS DECIMAL(10,2)) "
                            "UNION ALL SELECT 20, CAST(1.0 AS DECIMAL(10,2)) "
                            "UNION ALL SELECT 20, CAST(5.0 AS DECIMAL(10,2))"
                            f") src PIVOT ({aggregate}(Amount) "
                            "FOR TenantId IN (10 AS T10, 20 AS T20)) p"
                        )
                        self.assertEqual(
                            connection.execute(sql).fetchone(),
                            expected,
                        )
                for aggregate, cast, expected_type in (
                    ("COUNT_BIG", "CAST(2.0 AS FLOAT)", int),
                    ("COUNT", "CAST(2.0 AS FLOAT)", int),
                    ("STDEV", "CAST(2.0 AS FLOAT)", float),
                    ("MAX", "CAST(2.0 AS FLOAT)", float),
                    ("SUM", "CAST(2.0 AS FLOAT)", float),
                    ("SUM", "CAST(2 AS INT)", int),
                ):
                    with self.subTest(metadata=aggregate, cast=cast):
                        cursor = connection.execute(
                            "SELECT p.T10 FROM ("
                            f"SELECT 10 AS TenantId, {cast} AS Amount "
                            f"UNION ALL SELECT 10, {cast}"
                            f") src PIVOT ({aggregate}(Amount) "
                            "FOR TenantId IN (10 AS T10)) p"
                        )
                        self.assertIs(
                            cursor.description[0][1],
                            expected_type,
                        )

    def test_sqlserver_function_version_gates(self) -> None:
        from dbsqllikemem.engine import UnsupportedFeatureError

        with NativeDatabase("sqlserver", version="2008") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute("INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')")
            for sql in (
                "SELECT ROW_NUMBER() OVER (ORDER BY id) FROM users",
                "SELECT APPROX_COUNT_DISTINCT(name) FROM users",
                "SELECT STRING_AGG(name, ',') FROM users",
                "SELECT TRANSLATE(name, 'A', 'B') FROM users",
                "SELECT STRING_ESCAPE(name, 'json') FROM users",
                "SELECT DATEDIFF_BIG(day, '2024-01-01', '2024-01-02')",
                "SELECT DATETRUNC(day, '2024-01-02')",
            ):
                with self.subTest(version=2008, sql=sql):
                    with self.assertRaises(UnsupportedFeatureError):
                        connection.execute(sql)
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*), COUNT_BIG(*), SUM(id), MIN(id), "
                    "MAX(id), AVG(id) FROM users"
                ).fetchone(),
                (2, 2, 3, 1, 2, Decimal("1.5")),
            )
            self.assertNotEqual(
                connection.execute(
                    "SELECT CHECKSUM('Ana'), CHECKSUM_AGG(name) FROM users"
                ).fetchone()[0],
                connection.execute(
                    "SELECT CHECKSUM_AGG(name) FROM users"
                ).fetchone()[0],
            )

        with NativeDatabase("sqlserver", version="2012") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute("INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')")
            self.assertEqual(
                connection.execute(
                    "SELECT ROW_NUMBER() OVER (ORDER BY id), "
                    "LAG(name) OVER (ORDER BY id), "
                    "LEAD(name) OVER (ORDER BY id) FROM users ORDER BY id"
                ).fetchall(),
                [(1, None, "Bob"), (2, "Ana", None)],
            )
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute("SELECT APPROX_COUNT_DISTINCT(name) FROM users")
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute("SELECT STRING_AGG(name, ',') FROM users")

        with NativeDatabase("sqlserver", version="2017") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute("INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')")
            self.assertEqual(
                connection.execute(
                    "SELECT STRING_AGG(name, ',') FROM users"
                ).fetchone(),
                ("Ana,Bob",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT STRING_AGG(name, ',') WITHIN GROUP (ORDER BY name DESC) "
                    "FROM users"
                ).fetchone(),
                ("Bob,Ana",),
            )
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute("SELECT APPROX_COUNT_DISTINCT(name) FROM users")
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute("SELECT DATETRUNC(day, '2024-01-02')")

        with NativeDatabase("sqlserver", version="2019") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute("INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')")
            self.assertEqual(
                connection.execute(
                    "SELECT APPROX_COUNT_DISTINCT(name) FROM users"
                ).fetchone(),
                (2,),
            )
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute("SELECT DATETRUNC(day, '2024-01-02')")

        with NativeDatabase("sqlserver", version="2022") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute("INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')")
            self.assertEqual(
                connection.execute(
                    "SELECT DATETRUNC(day, '2024-01-02 03:04:05')"
                ).fetchone(),
                (datetime(2024, 1, 2, 0, 0),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM STRING_SPLIT('a,b', ',', 1)"
                ).fetchall(),
                [("a", 1), ("b", 2)],
            )
            with self.assertRaises(ProgrammingError):
                connection.execute(
                    "SELECT * FROM STRING_SPLIT('a,b', ',', 2)"
                )

        azure_cases = (
            ("100", "ROW_NUMBER() OVER (ORDER BY 1)"),
            ("100", "ISJSON('{}')"),
            ("110", "APPROX_COUNT_DISTINCT(1)"),
            ("130", "STRING_AGG('a', ',')"),
            ("130", "DATETRUNC(day, '2024-01-02')"),
            ("160", "STRING_SPLIT('a,b', ',', 1)"),
        )
        for version, sql in azure_cases:
            with self.subTest(version=version, sql=sql):
                with NativeDatabase("sqlazure", version=version) as database, database.session() as connection:
                    if sql.startswith("STRING_SPLIT"):
                        with self.assertRaises(ProgrammingError):
                            connection.execute(
                                "SELECT * FROM STRING_SPLIT('a,b', ',', 2)"
                            )
                    else:
                        with self.assertRaises(UnsupportedFeatureError):
                            connection.execute(f"SELECT {sql}")
        with NativeDatabase("sqlazure", version="110") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute("INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')")
            self.assertEqual(
                connection.execute(
                    "SELECT ROW_NUMBER() OVER (ORDER BY id) FROM users ORDER BY id"
                ).fetchall(),
                [(1,), (2,)],
            )
        with NativeDatabase("sqlazure", version="160") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT DATETRUNC(day, '2024-01-02 03:04:05')"
                ).fetchone(),
                (datetime(2024, 1, 2, 0, 0),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM STRING_SPLIT('a,b', ',', 1)"
                ).fetchall(),
                [("a", 1), ("b", 2)],
            )

    def test_mysql_member_of_sleep_and_crypto(self) -> None:
        from dbsqllikemem.engine import NotSupportedError

        with NativeDatabase("mysql", version="8.4") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT 'a' MEMBER OF ('[\"a\",\"b\"]'), "
                    "'z' MEMBER OF ('[\"a\",\"b\"]')"
                ).fetchone(),
                (1, 0),
            )
            self.assertEqual(
                connection.execute("SELECT SLEEP(NULL)").fetchone(),
                (None,),
            )
            self.assertEqual(
                connection.execute("SELECT SLEEP(0.01)").fetchone(),
                (0,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT AES_DECRYPT(AES_ENCRYPT('x', 'k'), 'k')"
                ).fetchone(),
                ("x",),
            )
        with NativeDatabase("mysql", version="5.7") as database, database.session() as connection:
            with self.assertRaises(NotSupportedError):
                connection.execute("SELECT 'a' MEMBER OF ('[\"a\"]')")
            self.assertEqual(
                connection.execute(
                    "SELECT DES_DECRYPT(DES_ENCRYPT('x', 'k'), 'k')"
                ).fetchone(),
                ("x",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DECODE(ENCODE('x', 'k'), 'k')"
                ).fetchone(),
                ("x",),
            )
            encrypted = connection.execute(
                "SELECT ENCRYPT('x', 'k')"
            ).fetchone()[0]
            self.assertTrue(encrypted)
        with NativeDatabase("mysql", version="8.4") as database, database.session() as connection:
            for sql in (
                "SELECT DES_ENCRYPT('x', 'k')",
                "SELECT ENCODE('x', 'k')",
                "SELECT ENCRYPT('x', 'k')",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(NotSupportedError):
                        connection.execute(sql)

    def test_mysql_json_version_gates(self) -> None:
        from dbsqllikemem.engine import UnsupportedFeatureError

        with NativeDatabase("mysql", version="5.7") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_APPEND('[1]', '$', 2)"
                ).fetchone(),
                ("[1,2]",),
            )
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute("SELECT JSON_OVERLAPS('[1,2]', '[2]')")
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute("SELECT JSON_STORAGE_SIZE('{\"a\":1}')")
        with NativeDatabase("mysql", version="5.5") as database, database.session() as connection:
            for sql in (
                "SELECT JSON_ARRAY_APPEND('[1]', '$', 2)",
                "SELECT JSON_MERGE('{\"a\":1}', '{\"b\":2}')",
                "SELECT JSON_STORAGE_SIZE('{\"a\":1}')",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(UnsupportedFeatureError):
                        connection.execute(sql)
        with NativeDatabase("mysql", version="8.4") as database, database.session() as connection:
            with self.assertRaises(UnsupportedFeatureError):
                connection.execute("SELECT JSON_APPEND('[1]', '$', 2)")
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_OVERLAPS('[1,2,3]', '2')"
                ).fetchone(),
                (1,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_STORAGE_SIZE('{\"a\":1}')"
                ).fetchone(),
                (7,),
            )

    def test_mysql_regex_version_gates(self) -> None:
        from dbsqllikemem.engine import UnsupportedFeatureError

        with NativeDatabase("mysql", version="5.7") as database, database.session() as connection:
            for sql in (
                "SELECT REGEXP_INSTR('abc123', '[0-9]+')",
                "SELECT REGEXP_REPLACE('abc123', '[0-9]+', 'X')",
                "SELECT REGEXP_LIKE('abc123', '[0-9]+')",
                "SELECT REGEXP_SUBSTR('abc123', '[0-9]+')",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(UnsupportedFeatureError):
                        connection.execute(sql)
        with NativeDatabase("mysql", version="8.4") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT REGEXP_INSTR('abc123', '[0-9]+'), "
                    "REGEXP_REPLACE('abc123', '[0-9]+', 'X')"
                ).fetchone(),
                (4, "abcX"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT REGEXP_LIKE('abc123', '[0-9]+'), "
                    "REGEXP_SUBSTR('abc123', '[0-9]+')"
                ).fetchone(),
                (1, "123"),
            )

    def test_mysql_temporal_regression_functions(self) -> None:
        from datetime import date, datetime, time

        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE temporal_t (id INT, name VARCHAR(20))"
            )
            connection.execute("INSERT INTO temporal_t VALUES (1, 'a')")
            self.assertEqual(
                connection.execute(
                    "SELECT DATE('2024-05-06 12:34:56'), "
                    "DATETIME('2024-05-06 12:34:56', '+1 day')"
                ).fetchall(),
                [
                    (
                        date(2024, 5, 6),
                        datetime(2024, 5, 7, 12, 34, 56),
                    )
                ],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DATETIME('2024-05-06 12:34:56', '-2 hours')"
                ).fetchone(),
                (datetime(2024, 5, 6, 10, 34, 56),),
            )
            row = connection.execute(
                "SELECT NOW(), CURRENT_DATE, CURRENT_TIME, "
                "CURRENT_TIMESTAMP, SYSTEMDATE FROM temporal_t "
                "WHERE NOW() IS NOT NULL LIMIT 1"
            ).fetchone()
            self.assertIsInstance(row[0], datetime)
            self.assertIsInstance(row[1], date)
            self.assertIsInstance(row[2], time)
            self.assertIsInstance(row[3], datetime)
            self.assertIsInstance(row[4], datetime)

    def test_mysql_default_function(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE default_t ("
                "id INT, v INT DEFAULT 7, "
                "s VARCHAR(20) DEFAULT 'x', n INT)"
            )
            connection.execute("INSERT INTO default_t (id) VALUES (1)")
            self.assertEqual(
                connection.execute(
                    "SELECT DEFAULT(v), DEFAULT(s), DEFAULT(n) FROM default_t"
                ).fetchall(),
                [(7, "x", None)],
            )

    def test_mysql_regression_scenarios(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT _utf8mb4'abc'").fetchall(),
                [("abc",)],
            )
            connection.execute(
                "CREATE TABLE regression_docs (id INT, entities VARCHAR(100))"
            )
            connection.execute(
                "CREATE INDEX ix_docs_entities ON regression_docs "
                "((CONCAT(_utf8mb4'x', entities)))"
            )
            connection.execute(
                "INSERT INTO regression_docs VALUES (1, 'A'), (2, 'B')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM regression_docs ORDER BY id"
                ).fetchall(),
                [(1,), (2,)],
            )

            connection.execute(
                "CREATE TABLE regression_jobs "
                "(id INT PRIMARY KEY, state VARCHAR(1), processed BOOLEAN)"
            )
            connection.execute(
                "INSERT INTO regression_jobs VALUES "
                "(1, 'A', FALSE), (2, 'B', FALSE), (3, 'C', FALSE)"
            )
            connection.execute(
                "UPDATE regression_jobs SET processed = TRUE "
                "WHERE id = 1 AND (state = 'A' OR state = 'B')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM regression_jobs WHERE processed = TRUE"
                ).fetchall(),
                [(1,)],
            )

            connection.execute(
                "CREATE TABLE regression_store ("
                "memory_id INT PRIMARY KEY, episode_json VARCHAR(100), "
                "is_deleted TINYINT, version INT)"
            )
            connection.execute(
                "INSERT INTO regression_store VALUES "
                "(1, '{\"episode\":\"first\"}', 0, 1)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT episode_json FROM regression_store "
                    "WHERE memory_id = 1 AND is_deleted = 0"
                ).fetchall(),
                [('{"episode":"first"}',)],
            )
            connection.execute(
                "UPDATE regression_store "
                "SET is_deleted = 1, version = version + 1 "
                "WHERE memory_id = 1"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT episode_json FROM regression_store "
                    "WHERE memory_id = 1 AND is_deleted = 0"
                ).fetchall(),
                [],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT is_deleted, version FROM regression_store"
                ).fetchall(),
                [(1, 2)],
            )

    def test_postgresql_arrays_and_jsonb(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT ARRAY[1, 2, 3]").fetchone(),
                ([1, 2, 3],),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ARRAY_LENGTH(ARRAY[1, 2, 3])"
                ).fetchone(),
                (3,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSONB_EXTRACT('{\"a\":{\"b\":2}}', '$.a.b')"
                ).fetchone(),
                ("2",),
            )
            connection.execute("CREATE TABLE any_t (id INT, name TEXT)")
            connection.execute(
                "INSERT INTO any_t VALUES (1, 'a'), (2, 'b')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM any_t WHERE name = ANY(ARRAY['a'])"
                ).fetchall(),
                [(1,)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM any_t WHERE name <> ALL(ARRAY['a'])"
                ).fetchall(),
                [(2,)],
            )
            connection.execute("CREATE TABLE lateral_t (id INT, v INT)")
            connection.execute(
                "INSERT INTO lateral_t VALUES (1, 10), (2, 20)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT t.id, x.v FROM lateral_t t, "
                    "LATERAL (SELECT v FROM lateral_t t2 "
                    "WHERE t2.id = t.id) x ORDER BY t.id"
                ).fetchall(),
                [(1, 10), (2, 20)],
            )


if __name__ == "__main__":
    unittest.main()
