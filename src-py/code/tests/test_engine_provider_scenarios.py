"""Cross-provider parser/execution scenarios ported from the C# suites."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ProgrammingError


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
