"""Conformance scenarios for the native engine.

The cases mirror the C# test categories (DDL, DML, queries, schema, providers,
transactions and parser) without depending on SQLite or SQLGlot.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import math
import unittest

from dbsqllikemem.engine import (
    Column,
    DataTooLongError,
    DuplicateKeyError,
    ForeignKeyViolationError,
    NativeDatabase,
    NotSupportedError,
    NullViolationError,
    OperationalError,
    ParameterError,
    ProcedureError,
    ProcedureResult,
    ProfiledConnection,
    Profiler,
    ProgrammingError,
    TableNotFoundError,
    UnknownColumnError,
    UnsupportedFeatureError,
)
from dbsqllikemem.engine.routines import ProcedureDef, ProcedureParameter


class ProviderConformanceTests(unittest.TestCase):
    def test_supported_versions(self) -> None:
        expected = {
            "sqlite": "3.51",
            "mysql": "8.4",
            "mariadb": "11.0",
            "postgresql": "17",
            "sqlserver": "2022",
            "sqlazure": "170",
            "oracle": "23",
            "firebird": "5.0",
            "db2": "11",
        }
        for provider, version in expected.items():
            with self.subTest(provider=provider):
                self.assertEqual(NativeDatabase(provider).version, version)

    def test_provider_type_mapping(self) -> None:
        cases = [
            ("mysql", "CREATE TABLE t (id INT UNSIGNED, name VARCHAR(10))"),
            ("postgresql", "CREATE TABLE t (id SERIAL, name TEXT)"),
            ("sqlserver", "CREATE TABLE t (id INT IDENTITY(1, 1), name NVARCHAR(20))"),
            ("oracle", "CREATE TABLE t (id NUMBER(10), name VARCHAR2(20))"),
        ]
        for provider, ddl in cases:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(ddl)
                    connection.execute("INSERT INTO t (id, name) VALUES (1, 'x')")
                    self.assertEqual(
                        connection.execute("SELECT name FROM t").fetchall(), [("x",)]
                    )

    def test_collation_rules(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (name VARCHAR(20))")
            connection.execute("INSERT INTO t VALUES ('Alice')")
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM t WHERE name = 'alice'").fetchone(),
                (0,),
            )
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (name VARCHAR(20))")
            connection.execute("INSERT INTO t VALUES ('Alice')")
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM t WHERE name = 'alice'").fetchone(),
                (1,),
            )


class DdlConformanceTests(unittest.TestCase):
    def test_identity_and_defaults(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, "
                "status VARCHAR(10) DEFAULT 'new', created DATETIME DEFAULT CURRENT_TIMESTAMP)"
            )
            cursor = connection.execute("INSERT INTO t DEFAULT VALUES")
            self.assertEqual(cursor.lastrowid, 1)
            row = connection.execute("SELECT id, status, created FROM t").fetchone()
            self.assertEqual(row[0], 1)
            self.assertEqual(row[1], "new")
            self.assertIsNotNone(row[2])

    def test_views_indexes_and_sequences(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(20))")
            connection.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
            connection.execute("CREATE VIEW v AS SELECT id, name FROM t WHERE id > 1")
            connection.execute("CREATE UNIQUE INDEX ux_t_name ON t (name)")
            connection.execute("CREATE SEQUENCE public.seq START WITH 5 INCREMENT BY 2")
            self.assertEqual(connection.execute("SELECT * FROM v").fetchall(), [(2, "b")])
            self.assertEqual(
                connection.execute("SELECT nextval('public.seq')").fetchall(), [(5,)]
            )
            connection.execute("DROP INDEX ux_t_name")
            connection.execute("DROP VIEW v")
            connection.execute("DROP SEQUENCE public.seq")

    def test_alter_table(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY)")
            connection.execute("ALTER TABLE t ADD COLUMN label VARCHAR(20) DEFAULT 'x'")
            connection.execute("INSERT INTO t (id) VALUES (1)")
            connection.execute("ALTER TABLE t RENAME COLUMN label TO name")
            connection.execute("ALTER TABLE t RENAME TO renamed")
            self.assertEqual(
                connection.execute("SELECT id, name FROM renamed").fetchall(), [(1, "x")]
            )

    def test_alter_table_add_constraint(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT, name VARCHAR(10))")
            connection.execute("ALTER TABLE t ADD PRIMARY KEY (id)")
            connection.execute("ALTER TABLE t ADD UNIQUE (name)")
            connection.execute("INSERT INTO t VALUES (1, 'a')")
            with self.assertRaises(DuplicateKeyError):
                connection.execute("INSERT INTO t VALUES (2, 'a')")

    def test_partition_metadata_and_insert_partition(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE t (id INT, year INT) PARTITION BY RANGE (year) ("
                "PARTITION p2024 VALUES LESS THAN (2025), "
                "PARTITION p2025 VALUES LESS THAN (2026))"
            )
            table = database.database.get_table("t")
            self.assertEqual(table.partition_names, ("p2024", "p2025"))
            connection.execute("INSERT INTO t PARTITION (p2024) VALUES (1, 2024)")
            self.assertEqual(connection.execute("SELECT * FROM t").fetchall(), [(1, 2024)])
            with self.assertRaises(ProgrammingError):
                connection.execute("INSERT INTO t PARTITION (missing) VALUES (2, 2024)")

    def test_partition_routing_pruning_and_mutations(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE t (id INT, year INT) PARTITION BY RANGE (year) ("
                "PARTITION p2024 VALUES LESS THAN (2025), "
                "PARTITION p2025 VALUES LESS THAN (2026))"
            )
            connection.execute("INSERT INTO t VALUES (1, 2024), (2, 2025)")
            table = database.database.get_table("t")
            self.assertEqual([table.row_partition(0), table.row_partition(1)], ["p2024", "p2025"])
            self.assertEqual(
                connection.execute("SELECT * FROM t PARTITION (p2024)").fetchall(),
                [(1, 2024)],
            )
            connection.execute("UPDATE t PARTITION (p2025) SET id = 3")
            self.assertEqual(
                connection.execute("SELECT * FROM t ORDER BY id").fetchall(),
                [(1, 2024), (3, 2025)],
            )
            connection.execute("DELETE FROM t PARTITION (p2024)")
            self.assertEqual(connection.execute("SELECT * FROM t").fetchall(), [(3, 2025)])
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE t (id INT, region INT) PARTITION BY LIST (region) ("
                "PARTITION p1 VALUES IN (1, 2), PARTITION p2 VALUES IN (3))"
            )
            connection.execute("INSERT INTO t VALUES (1, 1), (2, 3)")
            self.assertEqual(
                connection.execute("SELECT * FROM t PARTITION (p1)").fetchall(), [(1, 1)]
            )
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT) PARTITION BY HASH (id) PARTITIONS 4")
            connection.execute("INSERT INTO t VALUES (1), (2), (3), (4)")
            table = database.database.get_table("t")
            self.assertEqual(table.partition_count, 4)
            self.assertTrue(
                all(table.row_partition(index) in {"p0", "p1", "p2", "p3"} for index in range(4))
            )


class DmlConformanceTests(unittest.TestCase):
    def test_insert_select_returning(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE source (id INT PRIMARY KEY, name VARCHAR(10))")
            connection.execute("CREATE TABLE target (id INT PRIMARY KEY, name VARCHAR(10))")
            connection.execute("INSERT INTO source VALUES (1, 'a'), (2, 'b')")
            cursor = connection.execute(
                "INSERT INTO target SELECT id, name FROM source RETURNING id"
            )
            self.assertEqual(cursor.fetchall(), [(1,), (2,)])

    def test_on_conflict_and_merge(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)")
            connection.execute("INSERT INTO t VALUES (1, 1)")
            connection.execute("INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO NOTHING")
            connection.execute(
                "INSERT INTO t VALUES (1, 3) ON CONFLICT (id) DO UPDATE SET n = excluded.n"
            )
            self.assertEqual(connection.execute("SELECT n FROM t").fetchall(), [(3,)])
            connection.execute("CREATE TABLE source (id INT PRIMARY KEY, n INT)")
            connection.execute("INSERT INTO source VALUES (2, 20)")
            connection.execute(
                "MERGE INTO t USING source s ON t.id = s.id "
                "WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.n)"
            )
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM t").fetchone(), (2,))

    def test_merge_advanced_clauses_and_subquery_source(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE inventory (id INT PRIMARY KEY, qty INT)"
            )
            connection.execute(
                "INSERT INTO inventory VALUES (1, 5), (2, 0), (3, 9), (4, 1), (6, 0)"
            )
            connection.execute(
                "CREATE TABLE changes (id INT PRIMARY KEY, qty INT, change_type VARCHAR(10))"
            )
            connection.execute(
                "INSERT INTO changes VALUES "
                "(1, 10, 'set'), (2, 0, 'delete'), (3, 99, 'set'), "
                "(4, 4, 'other'), (5, 50, 'new')"
            )
            cursor = connection.execute(
                "MERGE INTO inventory t "
                "USING (SELECT id, qty, change_type FROM changes) s "
                "ON t.id = s.id "
                "WHEN MATCHED AND s.change_type = 'delete' THEN DELETE "
                "WHEN MATCHED AND s.change_type = 'set' THEN UPDATE SET qty = s.qty "
                "WHEN MATCHED THEN UPDATE SET qty = t.qty + s.qty "
                "WHEN NOT MATCHED BY TARGET AND s.change_type = 'new' "
                "THEN INSERT (id, qty) VALUES (s.id, s.qty) "
                "WHEN NOT MATCHED BY SOURCE AND t.qty = 0 THEN DELETE"
            )
            self.assertEqual(cursor.rowcount, 6)
            self.assertEqual(
                connection.execute("SELECT * FROM inventory ORDER BY id").fetchall(),
                [(1, 10), (3, 99), (4, 5), (5, 50)],
            )

    def test_merge_do_nothing_clauses(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE kept (id INT PRIMARY KEY, n INT)")
            connection.execute("INSERT INTO kept VALUES (1, 1)")
            connection.execute("CREATE TABLE incoming (id INT PRIMARY KEY, n INT)")
            connection.execute("INSERT INTO incoming VALUES (1, 9), (2, 2)")
            connection.execute(
                "MERGE INTO kept t USING incoming s ON t.id = s.id "
                "WHEN MATCHED THEN DO NOTHING "
                "WHEN NOT MATCHED BY TARGET THEN INSERT (id, n) VALUES (s.id, s.n)"
            )
            self.assertEqual(
                connection.execute("SELECT * FROM kept ORDER BY id").fetchall(),
                [(1, 1), (2, 2)],
            )

    def test_merge_not_matched_by_source_update(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE archive_candidates (id INT PRIMARY KEY, status VARCHAR(10))"
            )
            connection.execute(
                "INSERT INTO archive_candidates VALUES (1, 'open'), (2, 'closed'), (3, 'closed')"
            )
            connection.execute("CREATE TABLE live_ids (id INT PRIMARY KEY)")
            connection.execute("INSERT INTO live_ids VALUES (1), (2)")
            connection.execute(
                "MERGE INTO archive_candidates t USING live_ids s ON t.id = s.id "
                "WHEN NOT MATCHED BY SOURCE AND t.status = 'closed' "
                "THEN UPDATE SET status = 'archived'"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM archive_candidates ORDER BY id"
                ).fetchall(),
                [(1, "open"), (2, "closed"), (3, "archived")],
            )

    def test_constraint_error_codes(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(4) NOT NULL)")
            connection.execute("INSERT INTO t VALUES (1, 'a')")
            with self.assertRaises(DuplicateKeyError) as duplicate:
                connection.execute("INSERT INTO t VALUES (1, 'b')")
            self.assertEqual(duplicate.exception.code, 1062)
            with self.assertRaises(NullViolationError) as null_error:
                connection.execute("INSERT INTO t VALUES (2, NULL)")
            self.assertEqual(null_error.exception.code, 1048)
            with self.assertRaises(DataTooLongError) as too_long:
                connection.execute("INSERT INTO t VALUES (3, 'abcde')")
            self.assertEqual(too_long.exception.code, 1406)
            with self.assertRaises(UnknownColumnError) as unknown:
                connection.execute("SELECT missing FROM t").fetchall()
            self.assertEqual(unknown.exception.code, 1054)


class QueryConformanceTests(unittest.TestCase):
    def make_tables(self) -> NativeDatabase:
        database = NativeDatabase()
        database.add_table(
            "a",
            Column("id", int),
            Column("name", str),
            primary_key=("id",),
        )
        database.add_table(
            "b",
            Column("id", int),
            Column("aid", int),
            Column("value", int),
            primary_key=("id",),
        )
        database.seed("a", ("id", "name"), [(1, "x"), (2, "y")])
        database.seed("b", ("id", "aid", "value"), [(10, 1, 5), (11, 1, 7)])
        return database

    def test_join_matrix(self) -> None:
        with self.make_tables() as database, database.session() as connection:
            inner = connection.execute(
                "SELECT a.id, SUM(b.value) FROM a JOIN b ON a.id = b.aid GROUP BY a.id"
            ).fetchall()
            self.assertEqual(inner, [(1, 12)])
            left = connection.execute(
                "SELECT a.id, b.value FROM a LEFT JOIN b ON a.id = b.aid ORDER BY a.id, b.id"
            ).fetchall()
            self.assertEqual(left, [(1, 5), (1, 7), (2, None)])
            right = connection.execute(
                "SELECT a.id, b.id FROM a RIGHT JOIN b ON a.id = b.aid ORDER BY b.id"
            ).fetchall()
            self.assertEqual(right, [(1, 10), (1, 11)])
            cross = connection.execute("SELECT COUNT(*) FROM a CROSS JOIN b").fetchone()
            self.assertEqual(cross, (4,))

    def test_group_by_having_and_distinct(self) -> None:
        with self.make_tables() as database, database.session() as connection:
            rows = connection.execute(
                "SELECT name, COUNT(*) FROM a GROUP BY name HAVING COUNT(*) = 1 ORDER BY name"
            ).fetchall()
            self.assertEqual(rows, [("x", 1), ("y", 1)])
            self.assertEqual(
                connection.execute("SELECT DISTINCT name FROM a ORDER BY name").fetchall(),
                [("x",), ("y",)],
            )

    def test_cte_subquery_union(self) -> None:
        with self.make_tables() as database, database.session() as connection:
            rows = connection.execute(
                "WITH filtered AS (SELECT id FROM a WHERE id > 1) "
                "SELECT id FROM filtered UNION ALL SELECT 9 ORDER BY id"
            ).fetchall()
            self.assertEqual(rows, [(2,), (9,)])
            scalar = connection.execute(
                "SELECT (SELECT MAX(value) FROM b) AS maximum"
            ).fetchone()
            self.assertEqual(scalar, (7,))
            membership = connection.execute(
                "SELECT id FROM a WHERE id IN (SELECT aid FROM b) ORDER BY id"
            ).fetchall()
            self.assertEqual(membership, [(1,)])

    def test_window_functions(self) -> None:
        with self.make_tables() as database, database.session() as connection:
            rows = connection.execute(
                "SELECT id, ROW_NUMBER() OVER (ORDER BY value DESC) AS position, "
                "SUM(value) OVER () AS total FROM b ORDER BY id"
            ).fetchall()
            self.assertEqual(rows, [(10, 2, 12), (11, 1, 12)])

    def test_window_function_edge_cases(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE win (id INT, grp INT, v INT)")
            connection.execute(
                "INSERT INTO win VALUES (1,1,10),(2,1,20),(3,1,20),(4,2,5),(5,2,15)"
            )
            ranking = connection.execute(
                "SELECT id, "
                "ROW_NUMBER() OVER (PARTITION BY grp ORDER BY v, id), "
                "RANK() OVER (PARTITION BY grp ORDER BY v), "
                "DENSE_RANK() OVER (PARTITION BY grp ORDER BY v), "
                "NTILE(2) OVER (PARTITION BY grp ORDER BY v, id) "
                "FROM win ORDER BY id"
            ).fetchall()
            self.assertEqual(
                ranking,
                [
                    (1, 1, 1, 1, 1),
                    (2, 2, 2, 2, 1),
                    (3, 3, 2, 2, 2),
                    (4, 1, 1, 1, 1),
                    (5, 2, 2, 2, 2),
                ],
            )
            lag_lead = connection.execute(
                "SELECT id, LAG(v) OVER (PARTITION BY grp ORDER BY v, id), "
                "LEAD(v, 2, -1) OVER (PARTITION BY grp ORDER BY v, id) "
                "FROM win ORDER BY id"
            ).fetchall()
            self.assertEqual(
                lag_lead,
                [(1, None, 20), (2, 10, -1), (3, 20, -1), (4, None, -1), (5, 5, -1)],
            )
            values = connection.execute(
                "SELECT id, "
                "FIRST_VALUE(v) OVER (PARTITION BY grp ORDER BY v, id "
                "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
                "LAST_VALUE(v) OVER (PARTITION BY grp ORDER BY v, id "
                "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
                "NTH_VALUE(v, 2) OVER (PARTITION BY grp ORDER BY v, id "
                "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
                "FROM win ORDER BY id"
            ).fetchall()
            self.assertEqual(
                values,
                [
                    (1, 10, 20, 20),
                    (2, 10, 20, 20),
                    (3, 10, 20, 20),
                    (4, 5, 15, 15),
                    (5, 5, 15, 15),
                ],
            )
            running_last = connection.execute(
                "SELECT id, LAST_VALUE(v) OVER (PARTITION BY grp ORDER BY v, id) "
                "FROM win ORDER BY id"
            ).fetchall()
            self.assertEqual(
                running_last, [(1, 10), (2, 20), (3, 20), (4, 5), (5, 15)]
            )
            running_sum = connection.execute(
                "SELECT id, SUM(v) OVER (PARTITION BY grp ORDER BY v, id "
                "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM win ORDER BY id"
            ).fetchall()
            self.assertEqual(
                running_sum, [(1, 10), (2, 30), (3, 40), (4, 5), (5, 20)]
            )
            distribution = connection.execute(
                "SELECT id, PERCENT_RANK() OVER (PARTITION BY grp ORDER BY v), "
                "CUME_DIST() OVER (PARTITION BY grp ORDER BY v) "
                "FROM win ORDER BY id"
            ).fetchall()
            self.assertAlmostEqual(distribution[0][1], 0.0)
            self.assertAlmostEqual(distribution[0][2], 1 / 3)
            self.assertAlmostEqual(distribution[1][1], 0.5)
            self.assertAlmostEqual(distribution[1][2], 1.0)
            self.assertAlmostEqual(distribution[2][1], 0.5)
            self.assertAlmostEqual(distribution[2][2], 1.0)
            self.assertAlmostEqual(distribution[3][1], 0.0)
            self.assertAlmostEqual(distribution[3][2], 0.5)
            self.assertAlmostEqual(distribution[4][1], 1.0)
            self.assertAlmostEqual(distribution[4][2], 1.0)
            for expression in (
                "LAG(v, -1) OVER (ORDER BY id)",
                "NTILE(0) OVER (ORDER BY id)",
                "NTH_VALUE(v, 0) OVER (ORDER BY id)",
            ):
                with self.subTest(expression=expression):
                    with self.assertRaises(ProgrammingError):
                        connection.execute(f"SELECT {expression} FROM win")

    def test_set_operations_and_cte_edges(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute("CREATE TABLE setops (v INT)")
            connection.execute("INSERT INTO setops VALUES (1), (1), (2)")
            cases = {
                "SELECT 1 UNION ALL SELECT 1 UNION SELECT 2": [(1,), (2,)],
                "SELECT 1 UNION SELECT 2 INTERSECT SELECT 2": [(1,), (2,)],
                "SELECT 1 UNION ALL SELECT 1 INTERSECT SELECT 1": [(1,), (1,)],
                "SELECT 1 UNION SELECT 1": [(1,)],
                "SELECT v FROM setops INTERSECT ALL SELECT 1": [(1,)],
                "SELECT v FROM setops EXCEPT ALL SELECT 1": [(1,), (2,)],
                "SELECT v FROM setops INTERSECT SELECT 1": [(1,)],
                "SELECT v FROM setops EXCEPT SELECT 1": [(2,)],
                "SELECT v FROM setops UNION SELECT 1": [(1,), (2,)],
                "SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3 "
                "ORDER BY n DESC LIMIT 2": [(3,), (2,)],
            }
            for query, expected in cases.items():
                with self.subTest(query=query):
                    self.assertEqual(connection.execute(query).fetchall(), expected)
            with self.assertRaises(ProgrammingError):
                connection.execute("SELECT 1 UNION SELECT 1, 2").fetchall()
            recursive = connection.execute(
                "WITH RECURSIVE numbers(n) AS ("
                "SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 5"
                ") SELECT n FROM numbers ORDER BY n"
            ).fetchall()
            self.assertEqual(recursive, [(1,), (2,), (3,), (4,), (5,)])
            self.assertEqual(
                connection.execute(
                    "WITH c AS (SELECT 1 AS n) "
                    "SELECT a.n, b.n FROM c a CROSS JOIN c b"
                ).fetchall(),
                [(1, 1)],
            )
            self.assertEqual(
                connection.execute(
                    "WITH a AS (SELECT 1 AS n), "
                    "b AS (SELECT n + 1 AS n FROM a) SELECT n FROM b"
                ).fetchall(),
                [(2,)],
            )
            self.assertEqual(
                connection.execute(
                    "WITH c AS (SELECT 1 AS n UNION SELECT 2) "
                    "SELECT n FROM c ORDER BY n"
                ).fetchall(),
                [(1,), (2,)],
            )
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT 'A' UNION SELECT 'a'").fetchall(),
                [("A",)],
            )

    def test_json_functions(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (doc VARCHAR(200))")
            connection.execute("INSERT INTO t VALUES ('{\"a\": [1, 2]}')")
            self.assertEqual(
                connection.execute("SELECT JSON_VALUE(doc, '$.a[0]') FROM t").fetchall(),
                [("1",)],
            )
            self.assertEqual(
                connection.execute("SELECT JSON_LENGTH(doc) FROM t").fetchall(), [(1,)]
            )

    def test_openjson_json_table_and_string_split(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            rows = connection.execute(
                "SELECT id, name FROM OPENJSON("
                "'[{\"id\": 1, \"name\": \"a\"}, {\"id\": 2, \"name\": \"b\"}]'"
                ") WITH (id INT '$.id', name NVARCHAR(20) '$.name') AS j ORDER BY id"
            ).fetchall()
            self.assertEqual(rows, [(1, "a"), (2, "b")])
            values = connection.execute(
                "SELECT value FROM STRING_SPLIT('a,b,c', ',')"
            ).fetchall()
            self.assertEqual(values, [("a",), ("b",), ("c",)])
        with NativeDatabase("mysql") as database, database.session() as connection:
            rows = connection.execute(
                "SELECT id FROM JSON_TABLE("
                "'[{\"id\": 1}, {\"id\": 2}]', '$[*]' COLUMNS (id INT PATH '$.id')"
                ") AS j ORDER BY id"
            ).fetchall()
            self.assertEqual(rows, [(1,), (2,)])
        with NativeDatabase("sqlite") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT key, value FROM JSON_EACH('[10, 20]')").fetchall(),
                [(0, 10), (1, 20)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT key, value FROM JSON_EACH('{\"a\": 1, \"b\": 2}') ORDER BY key"
                ).fetchall(),
                [("a", 1), ("b", 2)],
            )
            tree = connection.execute(
                "SELECT key, value, type, id, parent, path "
                "FROM JSON_TREE('{\"a\": [1, 2]}') ORDER BY id"
            ).fetchall()
            self.assertEqual(
                tree,
                [
                    (None, {"a": [1, 2]}, "object", 0, None, "$"),
                    ("a", [1, 2], "array", 2, 0, "$.a"),
                    (0, 1, "integer", 4, 2, "$.a[0]"),
                    (1, 2, "integer", 6, 2, "$.a[1]"),
                ],
            )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT key, value FROM JSON_EACH('[1, \"x\"]')"
                ).fetchall(),
                [(0, "1"), (1, '"x"')],
            )

    def test_apply_and_regexp(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            rows = connection.execute(
                "SELECT s.value, t.value FROM STRING_SPLIT('a,b', ',') s "
                "CROSS APPLY STRING_SPLIT('x,y', ',') t ORDER BY s.value, t.value"
            ).fetchall()
            self.assertEqual(rows, [("a", "x"), ("a", "y"), ("b", "x"), ("b", "y")])
        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT 'abc' REGEXP 'b'").fetchone(), (True,)
            )
            connection.execute("CREATE TABLE t (name VARCHAR(20))")
            connection.execute("INSERT INTO t VALUES ('hello world'), ('other')")
            self.assertEqual(
                connection.execute(
                    "SELECT name FROM t WHERE MATCH (name) AGAINST ('world')"
                ).fetchall(),
                [("hello world",)],
            )


class ScalarFunctionConformanceTests(unittest.TestCase):
    def test_shared_text_function_catalog(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            cases = {
                "ASCII('A')": 65,
                "CHAR(66)": "B",
                "UNICODE('A')": 65,
                "LEFT('abcdef', 3)": "abc",
                "RIGHT('abcdef', 3)": "def",
                "INSTR('abcdef', 'cd')": 3,
                "LOCATE('cd', 'abcdef')": 3,
                "LOCATE('cd', 'abcdef', 4)": 0,
                "POSITION('bar', 'foobar')": 4,
                "LPAD('abc', 5, '0')": "00abc",
                "RPAD('abc', 5, '0')": "abc00",
                "REVERSE('abc')": "cba",
                "REPEAT('ab', 3)": "ababab",
                "SPACE(3)": "   ",
                "TRANSLATE('abc', 'ac', 'xz')": "xbz",
                "BIT_LENGTH('ab')": 16,
                "OCTET_LENGTH('ab')": 2,
                "INITCAP('hello world')": "Hello World",
                "STARTS_WITH('foobar', 'foo')": True,
                "CONCAT_WS('-', 'a', NULL, 'b')": "a-b",
                "MD5('abc')": "900150983cd24fb0d6963f7d28e17f72",
                "SOUNDEX('Robert')": "R163",
                "MID('abcdef', 2, 3)": "bcd",
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )

    def test_provider_specific_text_function_catalog(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT SPLIT_PART('a,b,c', ',', 2)").fetchone(),
                ("b",),
            )
        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT SUBSTRING_INDEX('a,b,c', ',', 2)"
                ).fetchone(),
                ("a,b",),
            )
            self.assertEqual(
                connection.execute("SELECT SHA1('abc')").fetchone(),
                ("a9993e364706816aba3e25717850c26c9cd0d89d",),
            )
            regex_cases = {
                "REGEXP_LIKE('abc', 'b')": 1,
                "REGEXP_REPLACE('abc', 'b', 'X')": "aXc",
                "REGEXP_SUBSTR('abc123', '[0-9]+')": "123",
                "REGEXP_INSTR('abc', 'b')": 2,
                "REGEXP_COUNT('abab', 'a')": 2,
                "QUOTE(\"O'Reilly\")": "'O\\'Reilly'",
                "NAME_CONST('x', 5)": 5,
                "SLEEP(0)": 0,
            }
            for expression, expected in regex_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                len(connection.execute("SELECT RANDOM_BYTES(4)").fetchone()[0]), 4
            )
            mysql_utilities = {
                "CHR(65)": "A",
                "ELT(2, 'a', 'b', 'c')": "b",
                "MAKE_SET(5, 'a', 'b', 'c')": "a,c",
                "EXPORT_SET(1, 'Y', 'N', '|', 3)": "Y|N|N",
                "CONV(10, 10, 2)": "1010",
            }
            for expression, expected in mysql_utilities.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT REGEXP_MATCH('abc', 'b')").fetchone(),
                (["b"],),
            )
            self.assertEqual(
                connection.execute("SELECT MAKE_DATE(2024, 1, 2)").fetchone(),
                (date(2024, 1, 2),),
            )
            self.assertEqual(
                connection.execute("SELECT MAKE_TIME(10, 20, 30)").fetchone(),
                (time(10, 20, 30),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT MAKE_TIMESTAMP(2024, 1, 2, 3, 4, 5)"
                ).fetchone(),
                (datetime(2024, 1, 2, 3, 4, 5),),
            )
        with NativeDatabase("sqlite") as database, database.session() as connection:
            self.assertIsNotNone(
                connection.execute("SELECT JULIANDAY('2024-01-02')").fetchone()[0]
            )
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT STUFF('abcdef', 2, 3, 'XY')").fetchone(),
                ("aXYef",),
            )
            self.assertEqual(
                connection.execute("SELECT CHARINDEX('cd', 'abcdef')").fetchone(),
                (3,),
            )
            self.assertEqual(
                connection.execute("SELECT PATINDEX('%bc%', 'abcd')").fetchone(),
                (2,),
            )
            self.assertEqual(
                connection.execute("SELECT QUOTENAME('a]b')").fetchone(),
                ("[a]]b]",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DIFFERENCE('Robert', 'Rupert')"
                ).fetchone(),
                (4,),
            )
            sqlserver_utilities = {
                "DATALENGTH('abc')": 3,
                "ISNUMERIC('123')": 1,
                "ISNUMERIC('x')": 0,
                "ISDATE('2024-01-01')": 1,
                "FORMATMESSAGE('hello %s', 'Ana')": "hello Ana",
            }
            for expression, expected in sqlserver_utilities.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                connection.execute("SELECT EOMONTH('2024-02-10')").fetchone(),
                (datetime(2024, 2, 29),),
            )

    def test_json_binary_and_hash_function_catalog(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            cases = {
                "ISJSON('{\"a\": 1}')": 1,
                "ISJSON('not json')": 0,
                "JSON_QUOTE('abc')": '"abc"',
                "JSON_UNQUOTE('\"abc\"')": "abc",
                "JSON_KEYS('{\"a\": 1, \"b\": 2}')": '["a","b"]',
                "JSON_CONTAINS('{\"a\": [1, 2]}', '2', '$.a')": 0,
                "JSON_CONTAINS_PATH('{\"a\": 1}', 'one', '$.a', '$.b')": 1,
                "JSON_SET('{\"a\": 1}', '$.a', 2, '$.b', 'x')": '{"a":2,"b":"x"}',
                "JSON_SET('{\"a\": {}}', '$.a.b', 2)": '{"a":{"b":2}}',
                "JSON_SET('[1]', '$[1]', 2)": "[1,2]",
                "JSON_REMOVE('{\"a\": 1, \"b\": 2}', '$.a')": '{"b":2}',
                "JSON_REMOVE('{\"a\": {\"b\": 1, \"c\": 2}}', '$.a.b')": '{"a":{"c":2}}',
                "JSON_SEARCH('{\"a\": \"Hello\", \"b\": [\"hello\", \"bye\"]}', 'all', 'hello')": '["$.a","$.b[0]"]',
                "JSON_SEARCH('{\"a\": \"Hello\", \"b\": [\"hello\", \"bye\"]}', 'one', 'hello')": "$.a",
                "HEX('abc')": "616263",
                "BIT_COUNT(7)": 3,
                "CRC32('abc')": 891568578,
                "UNCOMPRESSED_LENGTH(COMPRESS('abc'))": 3,
                "JSON_ARRAY(1, 'a', NULL)": '[1,"a",null]',
                "JSON_OBJECT('a', 1)": '{"a":1}',
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                connection.execute("SELECT UNHEX('616263')").fetchone(),
                (b"abc",),
            )
            self.assertEqual(
                connection.execute("SELECT UNCOMPRESS(COMPRESS('abc'))").fetchone(),
                (b"abc",),
            )
            self.assertIn(
                "\n",
                connection.execute(
                    "SELECT JSON_PRETTY('{\"a\": 1}')"
                ).fetchone()[0],
            )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT TO_HEX('abc')").fetchone(),
                ("616263",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSONB_EXTRACT('{\"a\": 1}', '$.a')"
                ).fetchone(),
                ("1",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT REGEXP_SPLIT_TO_ARRAY('a1b2c', '[0-9]')"
                ).fetchone(),
                (["a", "b", "c"],),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT STRING_TO_ARRAY('a,b,c', ',')"
                ).fetchone(),
                (["a", "b", "c"],),
            )

    def test_array_and_xml_function_catalog(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            cases = {
                "ARRAY_LENGTH(ARRAY(1, 2, 3))": 3,
                "ARRAY_LENGTH(ARRAY[1, 2, 3])": 3,
                "ARRAY_UPPER(ARRAY(1, 2, 3))": 3,
                "ARRAY_LOWER(ARRAY(1, 2, 3))": 1,
                "ARRAY_NDIMS(ARRAY(1, 2, 3))": 1,
                "ARRAY_DIMS(ARRAY(1, 2, 3))": "[1:3]",
                "ARRAY_POSITION(ARRAY('a', 'b'), 'b')": 2,
                "ARRAY_TO_STRING(ARRAY('a', 'b'), '-')": "a-b",
                "ARRAY_TO_JSON(ARRAY(1, 2))": "[1,2]",
                "CARDINALITY(ARRAY(1, 2, 3))": 3,
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                connection.execute("SELECT ARRAY[1, 2]").fetchone(),
                ([1, 2],),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ARRAY_POSITIONS(ARRAY('a', 'b', 'a'), 'a')"
                ).fetchone(),
                ([1, 3],),
            )
            self.assertEqual(
                connection.execute("SELECT ARRAY_APPEND(ARRAY(1), 2)").fetchone(),
                ([1, 2],),
            )
            self.assertEqual(
                connection.execute("SELECT ARRAY_PREPEND(2, ARRAY(1))").fetchone(),
                ([2, 1],),
            )
            self.assertEqual(
                connection.execute("SELECT ARRAY_PREPEND(NULL, ARRAY(2))").fetchone(),
                ([None, 2],),
            )
            self.assertEqual(
                connection.execute("SELECT ARRAY_APPEND(ARRAY(1), NULL)").fetchone(),
                ([1, None],),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ARRAY_REMOVE(ARRAY(1, NULL, 2), NULL)"
                ).fetchone(),
                ([1, 2],),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ARRAY_REPLACE(ARRAY(1, NULL, 2), NULL, 9)"
                ).fetchone(),
                ([1, 9, 2],),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ARRAY_POSITION(ARRAY(1, NULL, 2), NULL)"
                ).fetchone(),
                (2,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ARRAY_POSITIONS(ARRAY(NULL, 1, NULL), NULL)"
                ).fetchone(),
                ([1, 3],),
            )
            self.assertIsNone(
                connection.execute("SELECT ARRAY_CAT(ARRAY(1), NULL)").fetchone()[0]
            )
            self.assertEqual(
                connection.execute("SELECT ARRAY_CAT(ARRAY(1), ARRAY(2))").fetchone(),
                ([1, 2],),
            )
            self.assertEqual(
                connection.execute("SELECT ARRAY_REMOVE(ARRAY(1, 2, 1), 1)").fetchone(),
                ([2],),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ARRAY_REPLACE(ARRAY(1, 2, 1), 1, 9)"
                ).fetchone(),
                ([9, 2, 9],),
            )
            connection.execute("CREATE TABLE array_columns (id INT, tags INT[])")
            connection.execute(
                "INSERT INTO array_columns VALUES (1, ARRAY[10, 20])"
            )
            self.assertEqual(
                connection.execute("SELECT tags FROM array_columns").fetchall(),
                [([10, 20],)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ARRAY_LENGTH(tags) FROM array_columns"
                ).fetchone(),
                (2,),
            )
            self.assertEqual(
                connection.execute("SELECT ARRAY[[1, 2], [3, 4]]").fetchone(),
                ([[1, 2], [3, 4]],),
            )
            nested_cases = {
                "ARRAY_NDIMS(ARRAY[[1, 2], [3, 4]])": 2,
                "ARRAY_DIMS(ARRAY[[1, 2], [3, 4]])": "[1:2][1:2]",
                "ARRAY_LENGTH(ARRAY[[1, 2], [3, 4]], 2)": 2,
                "ARRAY_UPPER(ARRAY[[1, 2], [3, 4]], 2)": 2,
                "CARDINALITY(ARRAY[[1, 2], [3, 4]])": 4,
            }
            for expression, expected in nested_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                connection.execute("SELECT CAST('{1,2,NULL}' AS INT[])").fetchone(),
                ([1, 2, None],),
            )
            self.assertEqual(
                connection.execute("SELECT '{a,b}'::TEXT[]").fetchone(),
                (["a", "b"],),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ARRAY_LENGTH('{a,b}'::TEXT[])"
                ).fetchone(),
                (2,),
            )
        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT EXTRACTVALUE('<root/>', '/root')"
                ).fetchone(),
                (None,),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT UPDATEXML('<root/>', '/root', '<x/>')"
                ).fetchone(),
                (None,),
            )
        with NativeDatabase("oracle") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT XMLSERIALIZE('<root/>', 'VARCHAR(20)')"
                ).fetchone(),
                (None,),
            )

    def test_uuid_network_and_firebird_uuid_catalog(self) -> None:
        with NativeDatabase("mysql", version="8.0") as database, database.session() as connection:
            cases = {
                "IS_IPV4('192.168.0.1')": 1,
                "IS_IPV4('::1')": 0,
                "IS_IPV6('::1')": 1,
                "IS_IPV6('192.168.0.1')": 0,
                "IS_IPV4_COMPAT('::192.168.0.1')": 1,
                "IS_IPV4_MAPPED('::ffff:192.168.0.1')": 1,
                "IS_IPV4_MAPPED('::192.168.0.1')": 0,
                "IS_UUID('550e8400-e29b-41d4-a716-446655440000')": 1,
                "IS_UUID('invalid')": 0,
                "INET_ATON('127.0.0.1')": 2130706433,
                "INET_NTOA(2130706433)": "127.0.0.1",
                "HEX(INET6_ATON('::1'))": "00000000000000000000000000000001",
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            generated = connection.execute("SELECT UUID()").fetchone()[0]
            self.assertEqual(4, generated.count("-"))
            self.assertRegex(generated, r"^[0-9a-f-]{36}$")
        with NativeDatabase("firebird") as database, database.session() as connection:
            uuid_text = "A0BF4E45-3029-2A44-D493-4998C9B439A3"
            self.assertEqual(
                connection.execute(
                    f"SELECT UUID_TO_CHAR(CHAR_TO_UUID('{uuid_text}'))"
                ).fetchone(),
                (uuid_text,),
            )

    def test_alias_and_math_catalog(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            cases = {
                "ABSVAL(-2)": 2,
                "ACOSH(1)": 0.0,
                "ACOSH(0.5)": None,
                "ASINH(0)": 0.0,
                "COSH(0)": 1.0,
                "LOG2(8)": 3.0,
                "SINH(0)": 0.0,
                "TAN(0)": 0.0,
                "TANH(0)": 0.0,
                "LCM(4, 6)": 12,
                "LCM(0, 5)": 0,
                "SIGN(-3)": -1,
                "POW(2, 3)": 8.0,
                "CEIL(1.2)": Decimal("2"),
                "CEILING(-1.2)": Decimal("-1"),
                "FLOOR(-1.2)": Decimal("-2"),
                "RAWTOHEX('AB')": "4142",
                "REPLICATE('x', 3)": "xxx",
                "SUBSTR('abcdef', 2, 3)": "bcd",
                "SUBSTRING('abcdef', 2, 3)": "bcd",
                "TRIM('  x  ')": "x",
                "LTRIM('  x  ')": "x  ",
                "RTRIM('  x  ')": "  x",
                "NULLIF(1, 1)": None,
                "NULLIF(1, 2)": 1,
                "IIF(1 = 1, 'a', 'b')": "a",
                "CONCAT('a', 'b')": "ab",
                "SQLITE3_RESULT_ZEROBLOB(3)": b"\x00\x00\x00",
                "SQLITE3_MPRINTF('%d', 5)": "5",
                "GROUP_ID()": 0,
                "NUM_NULLS(1, NULL)": 1,
                "NUM_NONNULLS(1, NULL)": 1,
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertAlmostEqual(
                connection.execute("SELECT COT(1)").fetchone()[0],
                0.6420926159343306,
            )
            self.assertAlmostEqual(
                connection.execute("SELECT ATANH(0.5)").fetchone()[0],
                0.5493061443340549,
            )
            self.assertIsNone(
                connection.execute("SELECT ATANH(1)").fetchone()[0]
            )
            self.assertEqual(
                connection.execute(
                    "SELECT LENGTH(RANDOMBLOB(4)), LENGTH(X'616263'), "
                    "TYPEOF(RANDOMBLOB(4))"
                ).fetchone(),
                (4, 3, "blob"),
            )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT BTRIM('  x  '), DATE_PART('year', '2024-05-06'), "
                    "DATE_PART('day', '2024-05-06'), TO_TIMESTAMP('2024-05-06 01:02:03')"
                ).fetchone(),
                ("x", 2024, 6, datetime(2024, 5, 6, 1, 2, 3)),
            )
            connection.execute("CREATE TABLE agg_json (k VARCHAR(10), v INT)")
            connection.execute("INSERT INTO agg_json VALUES ('a', 1)")
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_AGG(v), JSONB_AGG(v), "
                    "JSON_OBJECT_AGG(k, v), JSONB_OBJECT_AGG(k, v) FROM agg_json"
                ).fetchone(),
                ("[1]", "[1]", '{"a":1}', '{"a":1}'),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM JSONB_EACH('{\"a\":1}')"
                ).fetchall(),
                [("a", "1")],
            )
            tree = connection.execute(
                "SELECT * FROM JSONB_TREE('{\"a\":1}')"
            ).fetchall()
            self.assertEqual(len(tree), 2)
            self.assertEqual(tree[1][0], "a")
            self.assertEqual(tree[1][2], "integer")
        with NativeDatabase("oracle") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT DEC('1.5'), TO_TIMESTAMP('2024-05-06 01:02:03'), "
                    "TO_BLOB('x'), TO_CLOB('x'), TO_LOB('x'), TO_MULTI_BYTE('x'), "
                    "TO_NCHAR('x'), TO_NCLOB('x'), TO_SINGLE_BYTE('x'), "
                    "RAWTOHEX('AB')"
                ).fetchone(),
                (
                    Decimal("1.5"),
                    datetime(2024, 5, 6, 1, 2, 3),
                    "x",
                    "x",
                    "x",
                    "x",
                    "x",
                    "x",
                    "x",
                    "4142",
                ),
            )
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE meta_alias (id INT)")
            self.assertAlmostEqual(
                connection.execute("SELECT ATN2(1, 1)").fetchone()[0],
                math.pi / 4,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DATETIME2FROMPARTS(2024, 1, 2, 3, 4, 5, 6000000, 7), "
                    "SMALLDATETIMEFROMPARTS(2024, 1, 2, 3, 4), "
                    "TRY_CONVERT(INT, '5'), TRY_CONVERT(INT, 'x'), "
                    "TRY_CAST('5' AS INT), CONVERT(INT, '5', 1), "
                    "OBJECTPROPERTYEX(OBJECT_ID('meta_alias'), 'IsTable')"
                ).fetchone(),
                (
                    datetime(2024, 1, 2, 3, 4, 5, 600000),
                    datetime(2024, 1, 2, 3, 4),
                    5,
                    None,                    5,
                    5,
                    1,
                ),
            )
        with NativeDatabase("firebird") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT CURRENT_USER, CURRENT_ROLE, CURRENT_CATALOG, "
                    "CURRENT_DATABASE, CURRENT_SCHEMA"
                ).fetchone(),
                ("SYSDBA", "NONE", "DefaultSchema", "DefaultSchema", "DefaultSchema"),
            )
            self.assertEqual(
                len(connection.execute("SELECT GEN_UUID()").fetchone()[0]), 16
            )
        with NativeDatabase("mysql", version="8.0") as database, database.session() as connection:
            row = connection.execute(
                "SELECT CURDATE(), CURTIME(), UTC_DATE(), UTC_TIME(), "
                "SYSDATETIME(), SYSTEMDATE(), SYSTIMESTAMP(), "
                "STATEMENT_TIMESTAMP(), TRANSACTION_TIMESTAMP(), CLOCK_TIMESTAMP()"
            ).fetchone()
            self.assertIsInstance(row[0], date)
            self.assertIsInstance(row[1], time)
            self.assertIsInstance(row[4], datetime)
            for index in range(4, 10):
                self.assertLessEqual(abs((row[4] - row[index]).total_seconds()), 3)
            self.assertEqual(
                connection.execute(
                    "SELECT DATEDIFF_BIG('2024-05-02', '2024-05-01')"
                ).fetchone(),
                (1,),
            )
            self.assertGreater(
                connection.execute("SELECT UUID_SHORT()").fetchone()[0], 0
            )
            self.assertEqual(
                connection.execute(
                    "SELECT SHA('abc'), SUBDATE('2024-05-02', 1), "
                    "TRUNCATE(1.987, 2), INET6_NTOA(INET6_ATON('::1'))"
                ).fetchone(),
                (
                    "a9993e364706816aba3e25717850c26c9cd0d89d",
                    datetime(2024, 5, 1),
                    Decimal("1.98"),
                    "::1",
                ),
            )
            connection.execute("SELECT 1 UNION ALL SELECT 2").fetchall()
            self.assertEqual(
                connection.execute("SELECT FOUND_ROWS()").fetchone(), (2,)
            )
        with NativeDatabase("db2") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT ADD_HOURS('2024-01-01 10:00:00', 2), "
                    "ADD_MINUTES('2024-01-01 10:00:00', 30), "
                    "ADD_SECONDS('2024-01-01 10:00:00', 45), "
                    "ADD_YEARS('2024-01-01', 1)"
                ).fetchone(),
                (
                    datetime(2024, 1, 1, 12),
                    datetime(2024, 1, 1, 10, 30),
                    datetime(2024, 1, 1, 10, 0, 45),
                    datetime(2025, 1, 1),
                ),
            )
            self.assertAlmostEqual(
                connection.execute(
                    "SELECT MONTHS_BETWEEN('2024-03-14', '2024-02-14')"
                ).fetchone()[0],
                1.0,
            )
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE SEQUENCE seq START WITH 5 INCREMENT BY 2"
            )
            self.assertEqual(
                connection.execute("SELECT NEXT VALUE FOR seq").fetchone(), (5,)
            )
            self.assertEqual(
                connection.execute("SELECT PREVIOUS VALUE FOR seq").fetchone(),
                (5,),
            )
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE ident (id INT IDENTITY PRIMARY KEY, name VARCHAR(10))"
            )
            connection.execute("INSERT INTO ident (name) VALUES ('a')")
            self.assertEqual(
                connection.execute(
                    "SELECT LAST_INSERT_ID(), SCOPE_IDENTITY(), "
                    "CURRENT_REQUEST_ID(), SESSION_USER()"
                ).fetchone(),
                (1, 1, 1, "dbo"),
            )
            with self.assertRaises(UnsupportedFeatureError) as failure:
                connection.execute("SELECT FOUND_ROWS()")
            self.assertIn("FOUND_ROWS", str(failure.exception))

    def test_system_and_crypto_function_catalog(self) -> None:
        from dbsqllikemem.engine import _des

        key, plaintext, ciphertext = _des.known_vector()
        self.assertEqual(_des.encrypt_block(plaintext, key), ciphertext)
        self.assertEqual(_des.decrypt_block(ciphertext, key), plaintext)
        self.assertEqual(
            _des.decrypt_ecb(_des.encrypt_ecb(b"hello", key), key), b"hello"
        )
        with NativeDatabase("mysql") as database, database.session() as connection:
            cases = {
                "DATABASE()": "DefaultSchema",
                "SCHEMA()": "DefaultSchema",
                "CONNECTION_ID()": 1,
                "VERSION()": "MySQL 8.4",
                "USER()": "root@localhost",
                "CURRENT_USER()": "root@localhost",
                "AES_DECRYPT(AES_ENCRYPT('hello', 'key'), 'key')": "hello",
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            with self.assertRaises(NotSupportedError):
                connection.execute("SELECT DES_ENCRYPT('hello', 'key')")
        with NativeDatabase("mysql", 57) as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT DES_DECRYPT(DES_ENCRYPT('hello', 'key'), 'key')"
                ).fetchone(),
                ("hello",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DECODE(ENCODE('hello', 'key'), 'key')"
                ).fetchone(),
                ("hello",),
            )
            encrypted = connection.execute(
                "SELECT ENCRYPT('hello', 'ab')"
            ).fetchone()[0]
            self.assertEqual(64, len(encrypted))
            self.assertEqual(
                encrypted,
                "04f5e058959c474968d38f7474cdc329c586dd2f5701fc6e8a598741e01f0dca",
            )
            self.assertEqual(
                connection.execute("SELECT AES_ENCRYPT('abc', 'k')").fetchone(),
                (b"\x0a\x62\x63",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT AES_ENCRYPT('A', '0123456789abcdefX')"
                ).fetchone(),
                (b"\x29",),
            )
            self.assertIsNone(
                connection.execute("SELECT DECODE(ENCODE('hello', ''))").fetchone()[0]
            )
            self.assertIsNone(
                connection.execute("SELECT DES_DECRYPT('short', 'key')").fetchone()[0]
            )
            self.assertEqual(
                len(
                    connection.execute(
                        "SELECT DES_ENCRYPT('a', 'k')"
                    ).fetchone()[0]
                ),
                8,
            )
            self.assertIsNone(
                connection.execute("SELECT ENCODE(NULL, 'key')").fetchone()[0]
            )
            self.assertEqual(
                connection.execute("SELECT FROM_UNIXTIME(0)").fetchone(),
                (datetime(1970, 1, 1),),
            )
            self.assertEqual(
                connection.execute("SELECT FROM_UNIXTIME(86400)").fetchone(),
                (datetime(1970, 1, 2),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT FROM_UNIXTIME(0, '%Y-%m-%d')"
                ).fetchone(),
                ("1970-01-01",),
            )
            self.assertIsNone(
                connection.execute("SELECT FROM_UNIXTIME(0, '')").fetchone()[0]
            )
            self.assertIsNone(
                connection.execute("SELECT FROM_UNIXTIME('abc')").fetchone()[0]
            )
            self.assertEqual(
                connection.execute(
                    "SELECT CONVERT_TZ('2020-01-01 10:00:00', '+02:00', '+00:00')"
                ).fetchone(),
                (datetime(2020, 1, 1, 8),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT CONVERT_TZ('2020-01-01 10:00:00', 'UTC', '+01:00')"
                ).fetchone(),
                (datetime(2020, 1, 1, 11),),
            )
            self.assertIsNone(
                connection.execute(
                    "SELECT CONVERT_TZ('2020-01-01 10:00:00', 'Z', 'UTC')"
                ).fetchone()[0]
            )
            self.assertIsNone(
                connection.execute(
                    "SELECT CONVERT_TZ('bad', 'UTC', 'UTC')"
                ).fetchone()[0]
            )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT VERSION()").fetchone(),
                ("PostgreSQL 17",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT CURRENT_DATABASE(), CURRENT_CATALOG(), "
                    "CURRENT_SCHEMA(), CURRENT_ROLE(), CURRENT_USER(), DATABASE()"
                ).fetchone(),
                (
                    "postgres",
                    "postgres",
                    "public",
                    "user_postgres",
                    "user_postgres",
                    "postgres",
                ),
            )
            self.assertEqual(
                connection.execute("SELECT CURRENT_SCHEMAS()").fetchone(),
                (["public"],),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT CURRENT_SETTING('application_name'), "
                    "CURRENT_SETTING('search_path'), "
                    "CURRENT_SETTING('server_version'), "
                    "CURRENT_SETTING('server_version_num'), "
                    "CURRENT_SETTING('missing')"
                ).fetchone(),
                (
                    "DbSqlLikeMem",
                    '"$user", public',
                    "17",
                    "170000",
                    None,
                ),
            )

    def test_numeric_statistical_and_formatting_catalog(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            cases = {
                "BIN(5)": "101",
                "DEGREES(PI())": 180.0,
                "RADIANS(180)": math.pi,
                "SIN(0)": 0.0,
                "COS(0)": 1.0,
                "ACOS(1)": 0.0,
                "ASIN(1)": math.pi / 2,
                "ATAN(1)": math.pi / 4,
                "ATAN2(1, 1)": math.pi / 4,
                "EXP(0)": 1.0,
                "LN(1)": 0.0,
                "LOG10(100)": 2.0,
                "LOG(10, 100)": 2.0,
                "PRINTF('%s-%d', 'x', 2)": "x-2",
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    actual = connection.execute(f"SELECT {expression}").fetchone()[0]
                    if isinstance(expected, float):
                        self.assertAlmostEqual(actual, expected, places=10)
                    else:
                        self.assertEqual(actual, expected)
            numeric = connection.execute("SELECT PI(), RAND()").fetchone()
            self.assertAlmostEqual(numeric[0], math.pi, places=12)
            self.assertGreaterEqual(numeric[1], 0.0)
            self.assertLess(numeric[1], 1.0)
        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT LOG2(8)").fetchone(), (3.0,)
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT(1234.5, 2)").fetchone(),
                ("1,234.50",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT(1234.5, 2, 'pt-BR')").fetchone(),
                ("1.234,50",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT(1234.5, 2, 'de-DE')").fetchone(),
                ("1.234,50",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT(1234.5, 2, 'fr-FR')").fetchone(),
                ("1\u202f234,50",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT(1234.5, 2, 'ru-RU')").fetchone(),
                ("1\u202f234,50",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT(1234.5, 2, 'de-CH')").fetchone(),
                ("1'234.50",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT(1234.5, 2, 'ja-JP')").fetchone(),
                ("1,234.50",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT_BYTES(2048)").fetchone(),
                ("2.00 KiB",),
            )
            self.assertEqual(
                connection.execute("SELECT FORMAT_PICO_TIME(1500)").fetchone(),
                ("1.50 ns",),
            )
            connection.execute("CREATE TABLE stats (n INT, flag INT)")
            connection.execute("INSERT INTO stats VALUES (1, 0), (2, 0), (3, 1), (4, 1)")
            row = connection.execute(
                "SELECT STDDEV(n), VARIANCE(n), VAR_SAMP(n), STDDEV_SAMP(n), "
                "BIT_AND(n), BIT_OR(n), BIT_XOR(n), MEDIAN(n), ANY_VALUE(n) "
                "FROM stats"
            ).fetchone()
            self.assertAlmostEqual(row[0], math.sqrt(1.25))
            self.assertAlmostEqual(row[1], 1.25)
            self.assertAlmostEqual(row[2], 5 / 3)
            self.assertAlmostEqual(row[3], math.sqrt(5 / 3))
            self.assertEqual(row[4:7], (0, 7, 4))
            self.assertAlmostEqual(row[7], 2.5)
            self.assertEqual(row[8], 1)
            extra = connection.execute(
                "SELECT STDEV(n), BOOL_AND(flag), BOOL_OR(flag), EVERY(flag), "
                "CV(n) FROM stats"
            ).fetchone()
            self.assertAlmostEqual(extra[0], math.sqrt(5 / 3))
            self.assertEqual(extra[1], False)
            self.assertEqual(extra[2], True)
            self.assertEqual(extra[3], False)
            self.assertAlmostEqual(extra[4], math.sqrt(1.25) / 2.5)
            aliases = connection.execute(
                "SELECT STD(n), STDDEV_POP(n), STDEVP(n), VAR(n), VARP(n), "
                "VAR_POP(n), VARIANCE_SAMP(n), CORRELATION(n, flag), "
                "COVARIANCE(n, flag), COVARIANCE_SAMP(n, flag), "
                "COVAR_SAMP(n, flag) FROM stats"
            ).fetchone()
            self.assertAlmostEqual(aliases[0], math.sqrt(1.25))
            self.assertAlmostEqual(aliases[1], math.sqrt(1.25))
            self.assertAlmostEqual(aliases[2], math.sqrt(1.25))
            self.assertAlmostEqual(aliases[3], 5 / 3)
            self.assertAlmostEqual(aliases[4], 1.25)
            self.assertAlmostEqual(aliases[5], 1.25)
            self.assertAlmostEqual(aliases[6], 5 / 3)
            self.assertAlmostEqual(aliases[7], 0.8944271909999159)
            self.assertAlmostEqual(aliases[8], 0.5)
            self.assertAlmostEqual(aliases[9], 2 / 3)
            self.assertAlmostEqual(aliases[10], 2 / 3)
            connection.execute(
                "CREATE TABLE agg_values (f DOUBLE, s VARCHAR(10))"
            )
            connection.execute(
                "INSERT INTO agg_values VALUES (1.5, 'abc'), (2.5, 'def')"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT CHECKSUM_AGG(f), CHECKSUM_AGG(s) FROM agg_values"
                ).fetchone(),
                (0, 1145029),
            )
            corr = connection.execute(
                "SELECT CORR(n, flag), COVAR_POP(n, flag) FROM stats"
            ).fetchone()
            self.assertAlmostEqual(corr[0], 0.8944271909999159)
            self.assertAlmostEqual(corr[1], 0.5)
            percentile = connection.execute(
                "SELECT PERCENTILE_CONT(n, 0.5), PERCENTILE_DISC(n, 0.5), "
                "CHECKSUM_AGG(n) FROM stats"
            ).fetchone()
            self.assertAlmostEqual(percentile[0], 2.5)
            self.assertEqual(percentile[1], 2.0)
            self.assertEqual(percentile[2], 10)
            regression = connection.execute(
                "SELECT REGR_COUNT(n, flag), REGR_AVGX(n, flag), REGR_AVGY(n, flag), "
                "REGR_SXX(n, flag), REGR_SYY(n, flag), REGR_SXY(n, flag), "
                "REGR_SLOPE(n, flag), REGR_INTERCEPT(n, flag), REGR_R2(n, flag) "
                "FROM stats"
            ).fetchone()
            self.assertEqual(regression[0], 4)
            self.assertAlmostEqual(regression[1], 2.5)
            self.assertAlmostEqual(regression[2], 0.5)
            self.assertAlmostEqual(regression[3], 5.0)
            self.assertAlmostEqual(regression[4], 1.0)
            self.assertAlmostEqual(regression[5], 2.0)
            self.assertAlmostEqual(regression[6], 0.4)
            self.assertAlmostEqual(regression[7], -0.5)
            self.assertAlmostEqual(regression[8], 0.8)
            approx = connection.execute(
                "SELECT APPROX_COUNT_DISTINCT(flag), APPROX_COUNT_DISTINCT_AGG(flag), "
                "APPROX_COUNT_DISTINCT_DETAIL(flag), APPROX_MEDIAN(n), "
                "APPROX_PERCENTILE(n, 0.5), APPROX_PERCENTILE_AGG(n, 0.5), "
                "APPROX_PERCENTILE_DETAIL(n, 0.5), STATS_MODE(n) FROM stats"
            ).fetchone()
            self.assertEqual(approx[0], 2)
            self.assertEqual(approx[1], 2)
            self.assertEqual(approx[2], 2)
            self.assertAlmostEqual(approx[3], 2.5)
            self.assertAlmostEqual(approx[4], 2.5)
            self.assertAlmostEqual(approx[5], 2.5)
            self.assertAlmostEqual(approx[6], 2.5)
            self.assertIsNone(approx[7])

    def test_string_and_json_aggregates(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE aggregate_rows (id INT, name VARCHAR(20), amount INT)"
            )
            connection.execute(
                "INSERT INTO aggregate_rows VALUES "
                "(1, 'alpha', 10), (2, 'beta', 20), (3, 'gamma', 30)"
            )
            row = connection.execute(
                "SELECT STRING_AGG(name, '|'), GROUP_CONCAT(name), "
                "LISTAGG(name, ','), ARRAY_AGG(id), COLLECT(amount) "
                "FROM aggregate_rows"
            ).fetchone()
            self.assertEqual(row[0], "alpha|beta|gamma")
            self.assertEqual(row[1], "alpha,beta,gamma")
            self.assertEqual(row[2], "alpha,beta,gamma")
            self.assertEqual(row[3], [1, 2, 3])
            self.assertEqual(row[4], [10, 20, 30])
            json_row = connection.execute(
                "SELECT JSON_ARRAYAGG(name), JSON_OBJECTAGG(name, amount), "
                "JSON_GROUP_OBJECT(name, amount) FROM aggregate_rows"
            ).fetchone()
            self.assertEqual(json_row[0], '["alpha","beta","gamma"]')
            self.assertEqual(
                json_row[1], '{"alpha":10,"beta":20,"gamma":30}'
            )
            self.assertEqual(
                json_row[2], '{"alpha":10,"beta":20,"gamma":30}'
            )

    def test_provider_system_metadata_catalog(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE IdentityUsers (Id INT IDENTITY PRIMARY KEY, Name VARCHAR(50))"
            )
            connection.execute(
                "CREATE TABLE Users (Id INT PRIMARY KEY, Name VARCHAR(50), Email VARCHAR(100) NULL)"
            )
            cases = {
                "DB_ID()": 1,
                "DB_NAME()": "DefaultSchema",
                "ORIGINAL_DB_NAME()": "DefaultSchema",
                "OBJECT_ID('Users')": 2,
                "OBJECT_NAME(2)": "Users",
                "OBJECT_SCHEMA_NAME(2)": "DefaultSchema",
                "OBJECTPROPERTY(OBJECT_ID('Users'), 'IsTable')": 1,
                "COLUMNPROPERTY(OBJECT_ID('Users'), 'Name', 'ColumnId')": 2,
                "COLUMNPROPERTY(OBJECT_ID('IdentityUsers'), 'Id', 'IsIdentity')": 1,
                "COLUMNPROPERTY(OBJECT_ID('Users'), 'Email', 'AllowsNull')": 1,
                "COL_LENGTH('Users', 'Id')": 4,
                "COL_NAME(2, 2)": "Name",
                "SCHEMA_ID()": 1,
                "SCHEMA_NAME()": "dbo",
                "USER_ID()": 1,
                "USER_NAME()": "dbo",
                "SUSER_ID()": 1,
                "SUSER_NAME()": "sa",
                "SUSER_SNAME()": "sa",
                "ORIGINAL_LOGIN()": "sa",
                "SERVERPROPERTY('ProductVersion')": "2022",
                "APP_NAME()": "DbSqlLikeMem",
                "CONNECTIONPROPERTY('local_net_address')": "127.0.0.1",
                "CONNECTIONPROPERTY('net_transport')": "TCP",
                "DATABASEPROPERTYEX('DefaultSchema', 'Status')": "ONLINE",
                "DATABASEPROPERTYEX('DefaultSchema', 'Updateability')": "READ_WRITE",
                "DATABASE_PRINCIPAL_ID('dbo')": 1,
                "TYPE_ID('int')": 56,
                "TYPE_ID('date')": 40,
                "TYPE_ID('datetime2')": 42,
                "TYPE_ID('datetimeoffset')": 43,
                "TYPE_ID('float')": 62,
                "TYPE_ID('nchar')": 239,
                "TYPE_ID('numeric')": 106,
                "TYPE_ID('uniqueidentifier')": 36,
                "TYPE_NAME(56)": "int",
                "TYPE_NAME(42)": "datetime2",
                "TYPE_NAME(239)": "nchar",
                "TYPEPROPERTY('int', 'OwnerId')": 1,
                "TYPEPROPERTY('int', 'Precision')": 10,
                "TYPEPROPERTY('int', 'MaxLength')": 4,
                "TYPEPROPERTY('date', 'Precision')": 10,
                "TYPEPROPERTY('decimal', 'Precision')": 38,
                "TYPEPROPERTY('uniqueidentifier', 'OwnerId')": 1,
                "COL_LENGTH('dbo.Users', 'Id')": 4,
                "COL_LENGTH('[Users]', 'Name')": 50,
                "COLUMNPROPERTY('Users', 'Email', 'AllowsNull')": 1,
                "IS_MEMBER('db_owner')": 1,
                "IS_MEMBER('public')": 1,
                "IS_MEMBER('db_datareader')": 1,
                "IS_MEMBER('db_datawriter')": 0,
                "IS_ROLEMEMBER('db_owner')": 1,
                "IS_ROLEMEMBER('db_datareader')": 1,
                "IS_SRVROLEMEMBER('sysadmin')": 1,
                "IS_SRVROLEMEMBER('serveradmin')": 0,
                "IS_MEMBER('missing_role')": None,
                "CURRENT_USER()": "dbo",
                "SYSTEM_USER()": "sa",
                "SERVERPROPERTY('ProductName')": "Microsoft SQL Server",
                "SERVERPROPERTY('Edition')": "Developer Edition",
                "SERVERPROPERTY('EngineEdition')": 3,
                "SESSIONPROPERTY('ANSI_NULLS')": 1,
                "SESSIONPROPERTY('NUMERIC_ROUNDABORT')": 0,
                "DATABASEPROPERTYEX('DefaultSchema', 'Collation')": "SQL_Latin1_General_CP1_CI_AS",
                "DATABASEPROPERTYEX('DefaultSchema', 'IsReadOnly')": 0,
                "OBJECTPROPERTY(OBJECT_ID('Users'), 'IsView')": 0,
                "COLUMNPROPERTY(OBJECT_ID('Users'), 'Email', 'IsComputed')": 0,
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                connection.execute("SELECT SUSER_SID()").fetchone(), (b"\x01",)
            )
            connection.set_context_info(b"\x0a\x0b")
            context_info = connection.execute("SELECT CONTEXT_INFO()").fetchone()[0]
            self.assertEqual(128, len(context_info))
            self.assertEqual(b"\x0a\x0b", context_info[:2])
            self.assertGreater(
                connection.execute("SELECT HOST_ID()").fetchone()[0], 0
            )
            self.assertTrue(connection.execute("SELECT HOST_NAME()").fetchone()[0])
            self.assertEqual(
                connection.execute("SELECT GETANSINULL()").fetchone(), (1,)
            )
            self.assertEqual(
                connection.execute("SELECT GROUPING(1)").fetchone(), (0,)
            )
            self.assertEqual(
                connection.execute("SELECT GROUPING_ID(1, 2)").fetchone(), (0,)
            )
            role_cases = {
                "IS_MEMBER('db_owner')": 1,
                "IS_ROLEMEMBER('db_datareader')": 1,
                "IS_SRVROLEMEMBER('sysadmin')": 1,
                "IS_SRVROLEMEMBER('serveradmin')": 0,
            }
            for expression, expected in role_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            connection.set_session_context("tenant_id", 42)
            self.assertEqual(
                connection.execute(
                    "SELECT SESSION_CONTEXT('tenant_id')"
                ).fetchone(),
                (42,),
            )
            self.assertIsNone(
                connection.execute(
                    "SELECT SESSION_CONTEXT('missing')"
                ).fetchone()[0]
            )
            self.assertEqual(
                connection.execute("SELECT SESSION_ID()").fetchone(), (1,)
            )
            connection.commit()
            self.assertEqual(
                connection.execute("SELECT XACT_STATE()").fetchone(), (0,)
            )
            self.assertIsNone(
                connection.execute("SELECT CURRENT_TRANSACTION_ID()").fetchone()[0]
            )
            database.database.add_procedure(ProcedureDef("sp_ping"))
            self.assertEqual(
                connection.execute(
                    "SELECT OBJECT_ID('sp_ping'), "
                    "OBJECTPROPERTY(OBJECT_ID('sp_ping'), 'IsProcedure'), "
                    "OBJECTPROPERTY(OBJECT_ID('sp_ping'), 'ExecIsQuotedIdentOn')"
                ).fetchone(),
                (3, 1, 0),
            )
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT IS_MEMBER('db_owner'), IS_MEMBER('db_datareader'), "
                    "IS_ROLEMEMBER('db_owner'), IS_ROLEMEMBER('db_datareader')"
                ).fetchone(),
                (0, 0, 1, 0),
            )
            self.assertEqual(
                connection.execute("SELECT IS_MEMBER('public')").fetchone(),
                (1,),
            )
        with NativeDatabase("oracle") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
                ).fetchone(),
                ("SYS",),
            )
            self.assertEqual(
                connection.execute("SELECT USERENV('CURRENT_SCHEMA')").fetchone(),
                ("SYS",),
            )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT CURRENT_QUERY()").fetchone(),
                ("SELECT CURRENT_QUERY()",),
            )

    def test_platform_and_nls_catalog(self) -> None:
        with NativeDatabase("oracle") as database, database.session() as connection:
            nls_cases = {
                "NLS_CHARSET_DECL_LEN(10, 'AL32UTF8')": 0,
                "NLS_CHARSET_ID('AL32UTF8')": 0,
                "NLS_CHARSET_NAME(0)": "AL32UTF8",
                "NLS_COLLATION_ID('BINARY')": 0,
                "NLS_COLLATION_NAME(0)": "BINARY",
                "NLS_INITCAP('hello world')": "Hello World",
                "NLS_LOWER('ABC')": "abc",
                "NLS_UPPER('abc')": "ABC",
                "NLSSORT('abc')": "abc",
                "ORA_INVOKING_USER()": "SYS",
                "ORA_INVOKING_USERID()": 1,
            }
            for expression, expected in nls_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            oracle_cases = {
                "REMAINDER(10, 3)": 1.0,
                "WIDTH_BUCKET(5, 0, 10, 5)": 3,
                "OCT(8)": "10",
                "NUM_NONNULLS(1, NULL, 2)": 2,
                "ORA_HASH('abc')": 107920710,
                "STANDARD_HASH('abc')": "A9993E364706816ABA3E25717850C26C9CD0D89D",
                "STANDARD_HASH('abc', 'MD5')": "900150983CD24FB0D6963F7D28E17F72",
                "STANDARD_HASH('abc', 'SHA256')": "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD",
                "STANDARD_HASH('abc', 'unknown')": "A9993E364706816ABA3E25717850C26C9CD0D89D",
                "VSIZE('ab')": 2,
                "LNNVL(1)": 0,
                "LNNVL(NULL)": 1,
                "DUMP('x')": "Typ=1 Len=1",
                "DEPTH(1)": 1,
                "DEREF(1)": 1,
                "EXISTSNODE('<a/>', '/a')": 1,
                "REF(42)": 42,
                "RAWTONHEX('AB')": "4142",
                "REFTOHEX('AB')": "4142",
                "ROWIDTOCHAR('AAA')": "AAA",
                "ROWTONCHAR('AAA')": "AAA",
                "HEXTORAW('4142')": b"AB",
                "HEXTORAW('0x4142')": b"AB",
                "SYS_CONNECT_BY_PATH('a', '/')": None,
                "RATIO_TO_REPORT(1)": None,
                "BFILENAME('dir', 'file')": "dir/file",
                "VALIDATE_CONVERSION('123', 'INT')": 1,
                "CON_DBID_TO_ID('1')": 1,
                "CON_GUID_TO_ID('1')": 1,
                "DBTIMEZONE": "+00:00",
                "ASCIISTR('Aé')": "A\\00E9",
                "BIN_TO_NUM(1, 0, 1, 1)": 11,
                "BITAND(6, 3)": 2,
                "BITOR(4, 1)": 5,
                "BITXOR(6, 3)": 5,
                "BITNOT(0)": -1,
                "BITANDNOT(6, 3)": 4,
                "CHARTOROWID('AAA')": "AAA",
                "COMPOSE('e\u0301')": "é",
                "DECOMPOSE('é')": "e\u0301",
                "EMPTY_BLOB()": b"",
                "EMPTY_CLOB()": "",
                "EMPTY_DBCLOB()": "",
                "EMPTY_NCLOB()": "",
                "MONTHS_BETWEEN('2024-03-14', '2024-02-14')": 1.0,
            }
            for expression, expected in oracle_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            platform_cases = {
                "APPLOCK_MODE('public', 'resource', 'Shared')": None,
                "APPLOCK_TEST('public', 'resource', 'Shared', 'session')": None,
                "FILE_ID('data')": None,
                "FILE_IDEX('data')": None,
                "FILE_NAME(1)": None,
                "FILEGROUP_ID('data')": None,
                "FILEGROUP_NAME(1)": None,
                "FILEPROPERTY('data', 'Size')": None,
                "FILEGROUPPROPERTY('data', 'Size')": None,
                "GET_FILESTREAM_TRANSACTION_CONTEXT()": None,
                "CHECKSUM(1, 2)": 16370,
                "CHECKSUM('abc')": 571552,
                "BINARY_CHECKSUM('abc')": 603328,
                "CHECKSUM(1.5)": 16212785,
                "CHECKSUM(2)": 529,
                "CHECKSUM(NULL)": 527,
                "CHECKSUM(1, NULL, 2)": 507410,
                "CHECKSUM(CAST('2024-01-02 03:04:05' AS TIMESTAMP))": 2059387535,
                "BINARY_CHECKSUM(CAST('2024-01-02' AS DATE))": -1016430065,
                "SQUARE(5)": 25.0,
                "STR(123.456, 10, 2)": "    123.46",
                "ISNUMERIC('1,234.5')": 1,
                "ISNUMERIC('$12.50')": 1,
                "ISNUMERIC('abc')": 0,
                "ISNUMERIC(NULL)": 0,
                "ISDATE('2024-01-02')": 1,
                "ISDATE('abc')": 0,
                "ISDATE(NULL)": 0,
                "STRING_ESCAPE('a\"b', 'JSON')": 'a\\"b',
                "STRING_ESCAPE('ç', 'JSON')": "ç",
                "CONTAINS('Hello world', 'world')": 1,
                "CONTAINS('Hello world', 'missing')": 0,
                "FREETEXT('Hello world', 'missing world')": 1,
                "DATEDIFF_BIG(day, '2024-05-01', '2024-05-02')": 1,
            }
            for expression, expected in platform_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            generated = connection.execute("SELECT NEWID()").fetchone()[0]
            self.assertEqual(4, generated.count("-"))
            self.assertEqual(
                connection.execute(
                    "SELECT QUOTE_LITERAL('O''Reilly'), QUOTE_IDENT('a b')"
                ).fetchone(),
                ("'O''Reilly'", '"a b"'),
            )
            self.assertEqual(
                connection.execute("SELECT PARSENAME('a.b.c', 1)").fetchone(),
                ("c",),
            )
            connection.execute("SELECT 1 UNION ALL SELECT 2").fetchall()
            self.assertEqual(
                connection.execute("SELECT ROW_COUNT()").fetchone(), (2,)
            )

    def test_cross_provider_platform_remainder(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT MAKE_INTERVAL(0, 0, 2, 3, 4, 5)"
                ).fetchone(),
                (timedelta(days=17, hours=4, minutes=5),),
            )
        with NativeDatabase("sqlite") as database, database.session() as connection:
            sqlite_cases = {
                "TYPEOF(1)": "integer",
                "GLOB('abc', 'a*')": 1,
                "LIKELY(1)": 1,
                "UNLIKELY(0)": 0,
                "LIKELIHOOD(1, 0.5)": 1,
                "ZEROBLOB(4)": b"\x00" * 4,
                "CHAR_LENGTH('abc')": 3,
                "CHARACTER_LENGTH('abc')": 3,
                "UCASE('abc')": "ABC",
                "IFNULL(NULL, 4)": 4,
                "ISNULL(NULL, 5)": 5,
                "NVL(NULL, 6)": 6,
                "NVL2(NULL, 1, 2)": 2,
                "NVL2(0, 1, 2)": 1,
            }
            for expression, expected in sqlite_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertIsNotNone(
                connection.execute(
                    "SELECT UNIXEPOCH('2024-01-02 00:00:00')"
                ).fetchone()[0]
            )
            self.assertEqual(
                connection.execute(
                    "SELECT STRFTIME('%Y-%m-%d', '2024-01-02')"
                ).fetchone(),
                ("2024-01-02",),
            )
        with NativeDatabase("mysql") as database, database.session() as connection:
            mysql_cases = {
                "CHARSET('x')": "utf8mb4",
                "COLLATION('x')": "utf8mb4_general_ci",
                "ORD('A')": 65,
                "ORD('é')": 195,
                "ORD('')": 0,
                "MATCH_AGAINST('Hello world', 'hello missing')": 1,
            }
            for expression, expected in mysql_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )

    def test_audited_extension_functions(self) -> None:
        with NativeDatabase("db2") as database, database.session() as connection:
            db2_cases = {
                "ASCIISTR('Aé')": "A\\00E9",
                "BIN_TO_NUM(1, 0, 1, 1)": 11,
                "BITAND(6, 3)": 2,
                "BITOR(4, 1)": 5,
                "BITXOR(6, 3)": 5,
                "BITNOT(0)": -1,
                "BITANDNOT(6, 3)": 4,
                "CHARTOROWID('AAA')": "AAA",
                "COMPOSE('e\u0301')": "é",
                "DECOMPOSE('é')": "e\u0301",
                "DBTIMEZONE()": "+00:00",
                "EMPTY_BLOB()": b"",
                "EMPTY_CLOB()": "",
                "EMPTY_DBCLOB()": "",
                "EMPTY_NCLOB()": "",
                "MAKE_REF(1)": None,
                "RATIO_TO_REPORT(1)": None,
                "ADD_MONTHS('2024-01-01', 1)": datetime(2024, 2, 1),
                "BFILENAME('d', 'f')": "d/f",
                "CARDINALITY('[1,2]')": 2,
                "DATEPART(year, '2024-05-06')": 2024,
                "DATE_TRUNC('month', '2024-05-06')": datetime(2024, 5, 1),
                "DAYOFMONTH('2024-05-06')": 6,
                "DAYOFWEEK('2024-05-06')": 2,
                "DAYOFWEEK_ISO('2024-05-06')": 1,
                "DAYOFYEAR('2024-05-06')": 127,
                "DEC('1.5')": Decimal("1.5"),
                "DEPTH(1)": 1,
                "DEREF(1)": 1,
                "DUMP('x')": "Typ=1 Len=1",
                "EXISTSNODE('<a/>', '/a')": 1,
                "ITERATION_NUMBER(1)": 1,
                "JSON_DATAGUIDE('{\"a\":1}')": "{}",
                "JSON_TRANSFORM('{\"a\":1}')": '{"a":1}',
                "LNNVL(1)": 0,
                "MONTHNAME('2024-05-06')": "May",
                "QUARTER('2024-05-06')": 2,
                "QUOTE('a')": "'a'",
                "REGEXP_COUNT('abc', 'a')": 1,
                "REGEXP_INSTR('abc', 'a')": 1,
                "REGEXP_LIKE('abc', 'a')": 1,
                "REGEXP_REPLACE('abc', 'a', 'X')": "Xbc",
                "REGEXP_SUBSTR('abc', 'a')": "a",
                "SLEEP(1)": 0,
                "TIMESTAMPADD(day, 1, '2024-01-01')": datetime(2024, 1, 2),
                "TIMESTAMPDIFF(day, '2024-01-01', '2024-01-02')": 1,
                "TO_CHAR(1)": "1",
                "TO_DATE('2024-01-01')": date(2024, 1, 1),
                "TO_NUMBER('1')": Decimal("1"),
                "TO_TIMESTAMP('2024-01-01')": datetime(2024, 1, 1),
                "TO_TIMESTAMP_TZ('2024-01-01 00:00:00 +00:00')": datetime(
                    2024, 1, 1, tzinfo=timezone.utc
                ),
                "WEEK('2024-05-06')": 18,
                "WEEK_ISO('2024-05-06')": 19,
                "XMLSERIALIZE('<a/>')": None,
                "XMLCAST('<a/>')": None,
                "XMLCDATA('<a/>')": None,
                "XMLCOLATTVAL('<a/>')": None,
                "XMLCOMMENT('<a/>')": None,
                "XMLCONCAT('<a/>', '<b/>')": None,
                "XMLDIFF('<a/>', '<b/>')": None,
                "XMLELEMENT('x', 'a')": None,
                "XMLEXISTS('<a/>')": None,
                "XMLFOREST('a')": None,
                "XMLISVALID('<a/>')": None,
                "XMLPARSE('<a/>')": None,
                "XMLPATCH('<a/>')": None,
                "XMLPI('x')": None,
                "XMLQUERY('<a/>')": None,
                "XMLROOT('<a/>')": None,
                "XMLSEQUENCE('<a/>')": None,
                "XMLTABLE('<a/>')": None,
                "XMLTRANSFORM('<a/>')": None,
                "EXTRACTVALUE('<a/>', '/a')": None,
                "UPDATEXML('<a/>', '/a', '<b/>')": None,
                "XMLAGG('a')": None,
            }
            for expression, expected in db2_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                len(connection.execute("SELECT RANDOM_BYTES(3)").fetchone()[0]),
                3,
            )
        with NativeDatabase("oracle") as database, database.session() as connection:
            oracle_cases = {
                "SYS_XMLAGG('a')": None,
                "SYS_XMLGEN('a')": None,
                "SYS_DBURIGEN('a', 'b')": None,
                "SYS_TYPEID('a')": None,
                "SYS_OP_ZONE_ID('a')": None,
                "SCN_TO_TIMESTAMP(1)": None,
                "TIMESTAMP_TO_SCN(TO_DATE('2024-01-01'))": None,
                "TO_APPROX_COUNT_DISTINCT(1)": None,
                "TO_APPROX_PERCENTILE(1)": None,
                "CLUSTER_ID(1)": None,
                "CLUSTER_DISTANCE(1)": None,
                "FEATURE_COMPARE('x')": None,
                "FEATURE_DETAILS('x')": None,
                "NCGR(1)": None,
                "POWERMULTISET(1)": None,
                "PREDICTION(1)": None,
                "PREDICTION_BOUNDS(1)": None,
                "PRESENTNNV(1, 2, 3)": None,
                "PRESENTV(1, 2, 3)": None,
                "STATS_MODE(1)": None,
                "STATS_T_TEST_ONE(1)": None,
                "STATS_WSR_TEST(1)": None,
                "XMLTABLE('<a/>')": None,
                "XMLCOMMENT('<a/>')": None,
                "XMLCONCAT('<a/>', '<b/>')": None,
                "XMLAGG('a')": None,
                "XMLCAST('<a/>')": None,
                "XMLCDATA('<a/>')": None,
                "XMLCOLATTVAL('<a/>')": None,
                "XMLDIFF('<a/>', '<b/>')": None,
                "XMLELEMENT('x', 'a')": None,
                "XMLEXISTS('<a/>')": None,
                "XMLFOREST('a')": None,
                "XMLISVALID('<a/>')": None,
                "XMLPARSE('<a/>')": None,
                "XMLPATCH('<a/>')": None,
                "XMLPI('x')": None,
                "XMLQUERY('<a/>')": None,
                "XMLROOT('<a/>')": None,
                "XMLSEQUENCE('<a/>')": None,
                "XMLTRANSFORM('<a/>')": None,
                "CUBE_TABLE(1)": None,
                "DATAOBJ_TO_MAT_PARTITION(1)": None,
                "DATAOBJ_TO_PARTITION(1)": None,
                "CLUSTER_DETAILS(1)": None,
                "CLUSTER_PROBABILITY(1)": None,
                "CLUSTER_SET(1)": None,
                "FEATURE_ID(1)": None,
                "FEATURE_SET(1)": None,
                "FEATURE_VALUE(1)": None,
                "MAKE_REF(1)": None,
                "ORA_DM_PARTITION_NAME(1)": None,
                "ORA_DST_AFFECTED(1)": None,
                "ORA_DST_CONVERT(1)": None,
                "ORA_DST_ERROR(1)": None,
                "POWERMULTISET_BY_CARDINALITY(1, 2)": None,
                "PREDICTION_COST(1)": None,
                "PREDICTION_DETAILS(1)": None,
                "PREDICTION_PROBABILITY(1)": None,
                "PREDICTION_SET(1)": None,
                "STATS_BINOMIAL_TEST(1)": None,
                "STATS_CROSSTAB(1)": None,
                "STATS_F_TEST(1)": None,
                "STATS_KS_TEST(1)": None,
                "STATS_MW_TEST(1)": None,
                "STATS_ONE_WAY_ANOVA(1)": None,
                "STATS_T_TEST_INDEP(1)": None,
                "STATS_T_TEST_INDEPU(1)": None,
                "STATS_T_TEST_PAIRED(1)": None,
                "EXTRACTVALUE('<a/>', '/a')": None,
                "UPDATEXML('<a/>', '/a', '<b/>')": None,
            }
            for expression, expected in oracle_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
        with NativeDatabase("mysql") as database, database.session() as connection:
            mysql_cases = {
                "BENCHMARK(3, 1 + 1)": 0,
                "FIELD('b', 'a', 'b', 'c')": 2,
                "FIND_IN_SET('b', 'a, b,c')": 2,
                "TO_BASE64('abc')": "YWJj",
                "FROM_BASE64('YWJj')": b"abc",
                "STRCMP('a', 'b')": -1,
                "WEIGHT_STRING('ab')": b"AB",
                "JSON_DEPTH('{\"a\":[1,2]}')": 3,
                "JSON_INSERT('{\"a\":1}', '$.b', 2)": '{"a":1,"b":2}',
                "JSON_REPLACE('{\"a\":1}', '$.a', 2)": '{"a":2}',
                "JSON_ARRAY_APPEND('{\"a\":[1]}', '$.a', 2)": '{"a":[1,2]}',
                "JSON_ARRAY_APPEND('{\"a\":1}', '$.a', 2)": '{"a":[1,2]}',
                "JSON_ARRAY_INSERT('{\"a\":[1,2]}', '$.a[1]', 9)": '{"a":[1,9,2]}',
                "JSON_MERGE('{\"a\":1}', '{\"b\":2}')": '{"a":1,"b":2}',
                "JSON_MERGE_PRESERVE('{\"a\":1}', '{\"b\":2}')": '{"a":1,"b":2}',
                "JSON_MERGE_PATCH('{\"a\":1}', '{\"a\":null,\"b\":2}')": '{"b":2}',
                "JSON_OVERLAPS('[1,2]', '[2,3]')": 1,
                "JSON_STORAGE_SIZE('{\"a\":1}')": 7,
                "EXTRACTVALUE('<a/>', '/a')": None,
                "UPDATEXML('<a/>', '/a', '<b/>')": None,
            }
            for expression, expected in mysql_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            uuid = "6ccd780c-baba-1026-9564-5b8c656024db"
            self.assertEqual(
                connection.execute(
                    f"SELECT BIN_TO_UUID(UUID_TO_BIN('{uuid}'))"
                ).fetchone(),
                (uuid,),
            )
            swapped = connection.execute(
                f"SELECT UUID_TO_BIN('{uuid}', 1)"
            ).fetchone()[0]
            self.assertEqual(swapped[:4], bytes.fromhex("1026baba"))
            with self.assertRaises(ProgrammingError):
                connection.execute("SELECT EXTRACTVALUE('<a/>')").fetchone()
        with NativeDatabase("mysql", version="5.7") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_APPEND('{\"a\":[1]}', '$.a', 2)"
                ).fetchone(),
                ('{"a":[1,2]}',),
            )
        with NativeDatabase("mariadb") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT EXTRACTVALUE('<a/>', '/a'), "
                    "UPDATEXML('<a/>', '/a', '<b/>'), XMLAGG('a')"
                ).fetchone(),
                (None, None, None),
            )
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            sqlserver_cases = {
                "ASSEMBLYPROPERTY('a', 'b')": None,
                "CERTENCODED(1)": None,
                "CERTPRIVATEKEY(1)": None,
                "CURSOR_STATUS('a', 'b')": None,
                "FULLTEXTCATALOGPROPERTY('a', 'b')": None,
                "FULLTEXTSERVICEPROPERTY('a')": None,
                "HAS_PERMS_BY_NAME('a', 'b', 'c')": None,
                "INDEX_COL('a', 1, 2)": None,
                "INDEXKEY_PROPERTY(1, 1, 1, 'a')": None,
                "INDEXPROPERTY(1, 'a', 'b')": None,
                "MIN_ACTIVE_ROWVERSION()": None,
                "OBJECT_DEFINITION(1)": None,
                "PWDCOMPARE('a', 'b')": None,
                "PWDENCRYPT('a')": None,
                "STATS_DATE(1, 2)": None,
                "XMLAGG('a')": None,
            }
            for expression, expected in sqlserver_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                connection.execute("SELECT ROWCOUNT_BIG()").fetchone(), (1,)
            )
            sequential = connection.execute(
                "SELECT NEWSEQUENTIALID()"
            ).fetchone()[0]
            self.assertEqual(4, sequential.count("-"))
        with NativeDatabase("sqlazure") as database, database.session() as connection:
            sqlazure_cases = {
                "APPLOCK_MODE('public', 'resource', 'Shared')": None,
                "APPLOCK_TEST('public', 'resource', 'Shared', 'session')": None,
                "ASSEMBLYPROPERTY('a', 'b')": None,
                "CERTENCODED(1)": None,
                "CERTPRIVATEKEY(1)": None,
                "CURSOR_STATUS('a', 'b')": None,
                "FILE_ID('data')": None,
                "FILE_IDEX('data')": None,
                "FILE_NAME(1)": None,
                "FILEGROUP_ID('data')": None,
                "FILEGROUP_NAME(1)": None,
                "FILEGROUPPROPERTY('data', 'Size')": None,
                "FILEPROPERTY('data', 'Size')": None,
                "FULLTEXTCATALOGPROPERTY('a', 'b')": None,
                "FULLTEXTSERVICEPROPERTY('a')": None,
                "GET_FILESTREAM_TRANSACTION_CONTEXT()": None,
                "HAS_PERMS_BY_NAME('a', 'b', 'c')": None,
                "INDEX_COL('a', 1, 2)": None,
                "INDEXKEY_PROPERTY(1, 1, 1, 'a')": None,
                "INDEXPROPERTY(1, 'a', 'b')": None,
                "MIN_ACTIVE_ROWVERSION()": None,
                "OBJECT_DEFINITION(1)": None,
                "PWDCOMPARE('a', 'b')": None,
                "PWDENCRYPT('a')": None,
                "STATS_DATE(1, 2)": None,
                "XMLAGG('a')": None,
            }
            for expression, expected in sqlazure_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                connection.execute(
                    "SELECT DATEDIFF_BIG(day, '2024-01-01', '2024-01-02')"
                ).fetchone(),
                (1,),
            )

    def test_builtin_catalog_aliases(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            cases = {
                "ABS(-2)": 2,
                "COALESCE(NULL, 5)": 5,
                "LOWER('ABC')": "abc",
                "REPLACE('abc', 'b', 'X')": "aXc",
                "LEN('abc')": 3,
                "NCHAR(65)": "A",
                "DATETIME('2024-01-02 03:04:05')": datetime(2024, 1, 2, 3, 4, 5),
                "HOUR('2024-01-02 03:04:05')": 3,
                "MINUTE('2024-01-02 03:04:05')": 4,
                "SECOND('2024-01-02 03:04:05')": 5,
                "DAYS('2024-01-02')": 738887,
                "IF(1 = 1, 'a', 'b')": "a",
                "LIKE('abc', 'a%')": 1,
                "LIKE('abc', 'b%')": 0,
                "CAST('5' AS INT)": 5,
                "TRY_CAST('x' AS INT)": None,
                "CONVERT(INT, '5')": 5,
                "TRY_CONVERT(INT, 'x')": None,
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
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
            connection.execute("CREATE TABLE builtin_values (v INT)")
            connection.execute("INSERT INTO builtin_values VALUES (1), (2), (3)")
            self.assertEqual(
                connection.execute(
                    "SELECT MIN(v), TOTAL(v), LIST(v), PERCENTILE(v, 0.5) "
                    "FROM builtin_values"
                ).fetchone(),
                (1, 6.0, "1,2,3", 2.0),
            )
            connection.execute(
                "CREATE TABLE builtin_default (v INT DEFAULT 7)"
            )
            connection.execute("INSERT INTO builtin_default DEFAULT VALUES")
            self.assertEqual(
                connection.execute("SELECT v FROM builtin_default").fetchall(),
                [(7,)],
            )
            connection.execute("SELECT 1 UNION ALL SELECT 2").fetchall()
            self.assertEqual(
                connection.execute("SELECT CHANGES()").fetchone(), (2,)
            )
        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT WEEK('2024-01-02')").fetchone(),
                (0,),
            )
            self.assertEqual(
                connection.execute("SELECT LIKE('abc', 'a%')").fetchone(), (1,)
            )

    def test_provider_specific_catalog_extensions(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            postgres_cases = {
                "CBRT(27)": 3.0,
                "CBRT(-8)": -2.0,
                "TO_JSON('abc')": '"abc"',
                "TO_JSON(1)": "1",
                "TO_JSONB(1)": "1",
                "ROW_TO_JSON(1)": "1",
                "JSON_SCALAR('abc')": '"abc"',
                "JSON_SERIALIZE('abc')": '"abc"',
                "JSON_TYPEOF('{\"a\":1}')": "object",
                "JSONB_TYPEOF('[1]')": "array",
                "JSON_ARRAY_LENGTH('[1,2]')": 2,
                "JSONB_ARRAY_LENGTH('[1,2]')": 2,
                "JSON_BUILD_ARRAY(1, 2)": "[1,2]",
                "JSONB_BUILD_ARRAY(1, 'a', NULL)": '[1,"a",null]',
                "JSON_BUILD_OBJECT('a', 1, 'b', 'x')": '{"a":1,"b":"x"}',
                "JSONB_BUILD_OBJECT('a', 1)": '{"a":1}',
                "JSON_EXTRACT_PATH('{\"a\":{\"b\":2}}', 'a', 'b')": "2",
                "JSONB_EXTRACT_PATH('{\"a\":1}', 'a')": "1",
                "JSONB_EXTRACT_PATH_TEXT('{\"a\":\"x\"}', 'a')": "x",
                "JSON_EXTRACT_PATH_TEXT('{\"a\":\"x\"}', 'a')": "x",
                "JSONB_STRIP_NULLS('{\"a\":null,\"b\":1}')": '{"b":1}',
                "JSON_STRIP_NULLS('{\"a\":null,\"b\":1}')": '{"b":1}',
                "JSONB_OBJECT('{a,b}')": '{"a":"b"}',
                "JSONB_SET('{\"a\":1}', '{a}', 2)": '{"a":2}',
                "JSONB_SET_LAX('{\"a\":1}', '{a}', 2)": '{"a":2}',
                "JSONB_INSERT('{\"a\":[1,2]}', '{a,1}', 9, true)": '{"a":[1,2,9]}',
                "JSONB_PATH_EXISTS('{\"a\":1}', '$.a')": True,
                "JSONB_PATH_QUERY_ARRAY('{\"a\":1}', '$.a')": "[1]",
            }
            for expression, expected in postgres_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertIsInstance(
                connection.execute("SELECT RANDOM()").fetchone()[0], float
            )
            self.assertEqual(
                4,
                connection.execute("SELECT GEN_RANDOM_UUID()").fetchone()[0].count("-"),
            )
            pretty = connection.execute(
                "SELECT JSONB_PRETTY('{\"a\":1}')"
            ).fetchone()[0]
            self.assertIn("\n  \"a\": 1", pretty)
            connection.execute(
                "CREATE SEQUENCE lastval_seq START WITH 5 INCREMENT BY 2"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT NEXT VALUE FOR lastval_seq, LASTVAL()"
                ).fetchone(),
                (5, 5),
            )
        with NativeDatabase("mariadb") as database, database.session() as connection:
            mariadb_cases = {
                "LENGTHB('é')": 2,
                "DECODE_ORACLE('a', 'a', 1, 'b', 2, 0)": 1,
                "SFORMAT('x {0} {1}', 'a', 'b')": "x a b",
                "TRIM_ORACLE('  x  ')": "x",
                "CRC32C('abc')": 910901175,
                "COLUMN_JSON(COLUMN_CREATE('a', 1))": '{"a":1}',
                "COLUMN_ADD(COLUMN_CREATE('a', 1), 'b', 2)": b'{"a":1,"b":2}',
                "COLUMN_DELETE(COLUMN_CREATE('a', 1, 'b', 2), 'a')": b'{"b":2}',
                "COLUMN_LIST(COLUMN_CREATE('a', 1, 'b', 2))": "a,b",
                "COLUMN_GET(COLUMN_CREATE('a', 1), 'a')": 1,
                "COLUMN_EXISTS(COLUMN_CREATE('a', 1), 'a')": 1,
                "COLUMN_CHECK(COLUMN_CREATE('a', 1))": 1,
                "VEC_TOTEXT(VEC_FROMTEXT('[1,2]'))": "[1.0,2.0]",
                "VEC_TOTEXT(VECTOR('[1,2]'))": "[1.0,2.0]",
                "VEC_DISTANCE('[0,0]', '[3,4]')": 5.0,
                "VEC_DISTANCE_EUCLIDEAN('[0,0]', '[3,4]')": 5.0,
                "VEC_DISTANCE_COSINE('[1,0]', '[0,1]')": 1.0,
                "WSREP_LAST_SEEN_GTID()": "0-0-0",
                "WSREP_LAST_WRITTEN_GTID()": "0-0-0",
                "WSREP_SYNC_WAIT_UPTO_GTID('1-2-3')": 1,
                "NATURAL_SORT_KEY('a10')": "A|#00002:10",
                "JSON_COMPACT('{\"a\": 1}')": '{"a":1}',
                "JSON_NORMALIZE('{\"b\":1,\"a\":2}')": '{"a":2,"b":1}',
                "JSON_SCHEMA_VALID('{\"a\":1}', '{}')": 1,
                "JSON_EQUALS('1', '1')": 1,
                "JSON_EXISTS('{\"a\":1}', '$.a')": 1,
                "JSON_ARRAY_INTERSECT('[1,2]', '[2,3]')": "[2]",
                "JSON_OBJECT_FILTER_KEYS('{\"a\":1,\"b\":2}', '{a}')": '{"a":1}',
                "JSON_OBJECT_TO_ARRAY('{\"a\":1}')": '[["a",1]]',
                "JSON_KEY_VALUE('{\"a\":1}')": '[{"key":"a","value":1}]',
            }
            for expression, expected in mariadb_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                len(connection.execute("SELECT KDF('key', 'salt')").fetchone()[0]),
                16,
            )
            self.assertIn(
                "\n  \"a\": 1",
                connection.execute(
                    "SELECT JSON_DETAILED('{\"a\":1}')"
                ).fetchone()[0],
            )
            self.assertIn(
                "\n  \"a\": 1",
                connection.execute(
                    "SELECT JSON_LOOSE('{\"a\":1}')"
                ).fetchone()[0],
            )
            self.assertIsInstance(
                connection.execute("SELECT ENCODE('x', 'k')").fetchone()[0],
                bytes,
            )
            self.assertIsNone(
                connection.execute("SELECT DES_DECRYPT('x', 'k')").fetchone()[0]
            )
            self.assertEqual(
                len(connection.execute("SELECT ENCRYPT('x', 'k')").fetchone()[0]),
                64,
            )
            self.assertIsInstance(
                connection.execute("SELECT DECODE('x', 'k')").fetchone()[0],
                (bytes, str),
            )
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT DATETRUNC(month, '2024-05-06 03:04:05'), "
                    "PARSE('42' AS INT), TRY_PARSE('abc' AS INT), "
                    "TRY_PARSE('42' AS INT), ORIGINAL_DB_NAME()"
                ).fetchone(),
                (datetime(2024, 5, 1), 42, None, 42, "DefaultSchema"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_MODIFY('{\"a\":1}', '$.a', 2)"
                ).fetchone(),
                ('{"a":2}',),
            )

    def test_network_and_numeric_platform_functions(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            postgres_cases = {
                "HOST('192.168.10.5/24')": "192.168.10.5",
                "HOSTMASK('192.168.10.5/24')": "0.0.0.255",
                "NETMASK('192.168.10.5/24')": "255.255.255.0",
                "NETWORK('192.168.10.5/24')": "192.168.10.0/24",
                "MASKLEN('192.168.10.5/24')": 24,
                "MASKLEN('192.168.10.5')": 32,
                "MASKLEN('::1')": 128,
                "INET_SAME_FAMILY('192.168.10.5', '10.0.0.1')": 1,
                "INET_SAME_FAMILY('192.168.10.5', '::1')": 0,
                "HOST('missing')": None,
                "MIN_SCALE('8.4100')": 2,
                "MIN_SCALE(8)": 0,
                "MIN_SCALE(NULL)": None,
                "NORMALIZE('é', 'NFC')": "é",
                "NORMALIZE('é', 'NFD')": "e\u0301",
                "NORMALIZE('ﬁ', 'NFKC')": "fi",
                "NORMALIZE('ﬀ', 'NFKD')": "ff",
            }
            for expression, expected in postgres_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
        with NativeDatabase("mysql") as database, database.session() as connection:
            member_cases = {
                "MEMBER_OF('a', '[\"a\", \"b\"]')": 1,
                "MEMBER_OF('c', '[\"a\", \"b\"]')": 0,
                "MEMBER_OF(2, '[1, 2]')": 1,
                "MEMBER_OF('true', '[\"true\", true]')": 1,
                "MEMBER_OF(1, '[true]')": 0,
                "MEMBER_OF('x', '\"x\"')": None,
                "MEMBER_OF(NULL, '[1]')": None,
                "TIMEDIFF('2024-01-02 03:00:00', '2024-01-02 01:00:00')": timedelta(hours=2),
                "TIMEDIFF('01:00:00', '03:00:00')": timedelta(hours=-2),
                "CHARSET('x')": "utf8mb4",
                "COLLATION('x')": "utf8mb4_general_ci",
                "COERCIBILITY('x')": 0,
                "CHARSET(NULL)": None,
                "COLLATION(NULL)": None,
                "COERCIBILITY(NULL)": None,
                "QUOTE('a''b\\\\c')": "'a\\'b\\\\c'",
                "QUOTE(NULL)": "NULL",
                "SHA2('abc', 224)": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61",
                "SHA2('abc', 384)": "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7",
                "SHA2('abc', 999)": None,
                "SHA2('abc')": None,
                "SUBSTRING_INDEX('a,b,c', '', 1)": "",
                "SUBSTRING_INDEX('a,b,c', ',', 0)": "",
                "SUBSTRING_INDEX('a,b,c', ',', -2)": "b,c",
                "RAND(0)": 0.7262432699679598,
                "RAND(1)": 0.24866858415709278,
                "RAND(42)": 0.6681064659115423,
                "CONV('10', 10, 2)": "1010",
                "CONV('10', 1, 10)": "2",
                "CONV('z', 36, 10)": "35",
                "CONV('-1010', 2, 10)": "-10",
                "MAKE_SET(5, 'a', 'b', 'c')": "a,c",
                "EXPORT_SET(1, '1', '0', '', 3)": "100",
                "LENGTH(EXPORT_SET(1, '1', '0', '', 0))": 64,
                "MAKEDATE(2020, 60)": date(2020, 2, 29),
                "MAKEDATE(2020, 0)": None,
                "MAKETIME(12, 30, 15)": timedelta(hours=12, minutes=30, seconds=15),
                "MAKETIME(30, 0, 0)": timedelta(hours=30),
                "MAKETIME(12, 30, 15.5)": timedelta(hours=12, minutes=30, seconds=15.5),
                "SEC_TO_TIME(36672)": timedelta(seconds=36672),
                "SEC_TO_TIME(-1)": timedelta(seconds=-1),
                "TIME_TO_SEC('10:11:12')": 36672,
                "TIME_TO_SEC(MAKETIME(10, 11, 12))": 36672,
                "PERIOD_ADD(202001, 2)": 202003,
                "PERIOD_ADD(202013, 0)": None,
                "PERIOD_DIFF(202003, 202001)": 2,
                "ADDTIME(MAKETIME(12, 30, 15), '01:00:00')": timedelta(
                    hours=13, minutes=30, seconds=15
                ),
                "SUBTIME(MAKETIME(12, 30, 15), '00:30:00')": timedelta(
                    hours=12, seconds=15
                ),
                "JSON_PRETTY('{\"a\":1}')": '{\n  "a": 1\n}',
                "JSON_QUOTE('a\"b')": '"a\\u0022b"',
                "JSON_QUOTE('á')": '"\\u00E1"',
                "JSON_KEYS('{\"b\":1,\"a\":2}')": '["b","a"]',
                "JSON_CONTAINS('{\"a\":{\"b\":1,\"c\":2}}', '{\"a\":{\"b\":1}}')": 1,
                "JSON_CONTAINS('[{\"a\":1,\"b\":2}]', '{\"a\":1}')": 0,
                "JSON_CONTAINS('{\"a\":1}', '{\"b\":1}')": 0,
                "JSON_CONTAINS('{\"a\":1}', '1', '$.b')": 0,
                "JSON_CONTAINS_PATH('{\"a\":1}', 'all', '$.a', '$.b')": 0,
                "JSON_CONTAINS_PATH('{\"a\":1}', 'invalid', '$.a')": None,
                "JSON_VALID('{\"a\":1}')": 1,
                "JSON_VALID('x')": 0,
                "JSON_VALID(NULL)": None,
                "JSON_TYPE('{\"a\":1}')": "OBJECT",
                "JSON_TYPE('[1,2]')": "ARRAY",
                "JSON_TYPE('\"x\"')": "STRING",
                "JSON_TYPE('1')": "INTEGER",
                "JSON_TYPE('1.5')": "DOUBLE",
                "JSON_TYPE('true')": "BOOLEAN",
                "JSON_TYPE('null')": "NULL",
                "JSON_LENGTH('{\"a\":1,\"b\":2}')": 2,
                "JSON_LENGTH('{\"a\":[1,2]}', '$.a')": 2,
                "JSON_EXTRACT('{\"a\":[1,2]}', '$.a')": "[1, 2]",
                "JSON_EXTRACT('{\"a\":true}', '$.a')": True,
                "JSON_VALUE('{\"a\":1}', '$.a')": "1",
                "JSON_QUERY('{\"a\":1}', '$.a')": None,
                "JSON_QUERY('{\"a\":{\"b\":1}}', '$.a')": '{"b": 1}',
                "REGEXP_LIKE('abc', 'B')": 1,
                "REGEXP_INSTR('abc123abc', 'abc', 4)": 7,
                "REGEXP_INSTR('abcabc', 'abc', 1, 2)": 4,
                "REGEXP_INSTR('abcabc', 'abc', 1, 2, 1)": 6,
                "REGEXP_SUBSTR('abc123abc', 'abc', 4)": "abc",
                "REGEXP_SUBSTR('abc123abc', '[0-9]+', 1, 1)": "123",
                "REGEXP_COUNT('aaa', 'a', 2)": 2,
            }
            for expression, expected in member_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            now_values = connection.execute(
                "SELECT NOW(), SYSDATE(), UTC_TIMESTAMP()"
            ).fetchone()
            self.assertLessEqual(
                abs((now_values[0] - now_values[1]).total_seconds()), 3
            )
            self.assertLessEqual(
                abs((now_values[0] - now_values[2]).total_seconds()), 3
            )
        with NativeDatabase("oracle") as database, database.session() as connection:
            oracle_cases = {
                "NEW_TIME('2024-01-01 00:00:00', '00:00', '02:00')": datetime(2024, 1, 1, 2),
                "NEW_TIME('2024-01-01 00:00:00', '+01:00', '+03:00')": datetime(2024, 1, 1, 2),
                "NEW_TIME('2024-01-01', 'bad', '00:00')": None,
                "NUMTODSINTERVAL(2, 'HOUR')": timedelta(hours=2),
                "NUMTODSINTERVAL(90, 'MINUTE')": timedelta(minutes=90),
                "NUMTODSINTERVAL(1, 'WEEK')": None,
                "NUMTOYMINTERVAL(1, 'MONTH')": timedelta(days=30),
                "NUMTOYMINTERVAL(1, 'YEAR')": timedelta(days=365),
                "NUMTOYMINTERVAL(1, 'WEEK')": None,
                "TO_DSINTERVAL(NUMTODSINTERVAL(2, 'HOUR'))": timedelta(hours=2),
                "TO_YMINTERVAL(NUMTOYMINTERVAL(1, 'MONTH'))": timedelta(days=30),
                "TO_DSINTERVAL('bad')": None,
                "VALIDATE_CONVERSION('123', 'NUMBER')": 1,
                "VALIDATE_CONVERSION('abc', 'NUMBER')": 0,
                "VALIDATE_CONVERSION('2024-01-01', 'DATE')": 1,
                "VALIDATE_CONVERSION('abc', 'DATE')": 0,
                "VALIDATE_CONVERSION('abc', 'INT')": 1,
                "FROM_TZ('2024-01-01 00:00:00', '+02:00')": datetime(
                    2024, 1, 1, tzinfo=timezone(timedelta(hours=2))
                ),
                "FROM_TZ('2024-01-01 00:00:00', 'bad')": None,
                "SYS_EXTRACT_UTC(TO_TIMESTAMP_TZ('2024-01-01 10:00:00 +02:00'))": datetime(
                    2024, 1, 1, 8, 0
                ),
                "SCN_TO_TIMESTAMP(1)": None,
                "TIMESTAMP_TO_SCN(TO_DATE('2024-01-01'))": None,
                "ITERATION_NUMBER()": 1,
                "TO_BINARY_DOUBLE(NULL)": 0.0,
                "TO_BINARY_DOUBLE('1.5')": 1.5,
                "TO_BINARY_FLOAT('2')": 2.0,
                "CON_NAME_TO_ID('abc')": None,
                "CON_UID_TO_ID('7')": 7,
                "INITCAP('abc123def')": "Abc123def",
                "NLS_INITCAP('o''neil')": "O'Neil",
                "DIV(7, 2)": 3,
                "DIV(-7, 2)": -3,
                "DIV(7, -2)": -3,
                "DIV(-7, -2)": 3,
                "DIV(1, 0)": None,
                "REGEXP_LIKE('abc', 'B')": 0,
                "REGEXP_INSTR('abcabc', 'abc', 1, 2)": 4,
                "REGEXP_SUBSTR('abcabc', 'abc', 4)": "abc",
                "REGEXP_COUNT('aaa', 'a', 2)": 2,
                "REGEXP_REPLACE('abc', 'b', 'X', 2)": "aXc",
                "TZ_OFFSET('UTC')": "+00:00",
                "TZ_OFFSET('+02:30')": "+02:30",
                "TZ_OFFSET('bad')": None,
            }
            for expression, expected in oracle_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertRegex(
                connection.execute("SELECT TZ_OFFSET()").fetchone()[0],
                r"^[+-]\d{2}:\d{2}$",
            )
            oracle_now = connection.execute(
                "SELECT SYSDATE(), CURRENT_TIMESTAMP()"
            ).fetchone()
            self.assertLessEqual(
                abs((oracle_now[0] - oracle_now[1]).total_seconds()), 3
            )
            self.assertRegex(
                connection.execute("SELECT SESSIONTIMEZONE()").fetchone()[0],
                r"^[+-]\d{2}:\d{2}$",
            )
            generated = connection.execute("SELECT SYS_GUID()").fetchone()[0]
            self.assertEqual(generated, generated.lower())
            self.assertRegex(
                generated,
                r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
            )
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT DATETIMEOFFSETFROMPARTS"
                    "(2020, 2, 29, 10, 11, 12, 1234567, 1, 0, 7)"
                ).fetchone(),
                (
                    datetime(
                        2020,
                        2,
                        29,
                        10,
                        11,
                        12,
                        123456,
                        tzinfo=timezone(timedelta(hours=1)),
                    ),
                ),
            )
            sqlserver_cases = {
                "TODATETIMEOFFSET('2020-02-29T10:11:12', '+02:00')": datetime(
                    2020, 2, 29, 10, 11, 12, tzinfo=timezone(timedelta(hours=2))
                ),
                "SWITCHOFFSET('2020-02-29T10:11:12+01:00', '+00:00')": datetime(
                    2020, 2, 29, 9, 11, 12, tzinfo=timezone.utc
                ),
                "SWITCHOFFSET('2020-02-29T10:11:12+01:00', '-03:30')": datetime(
                    2020,
                    2,
                    29,
                    5,
                    41,
                    12,
                    tzinfo=timezone(timedelta(hours=-3, minutes=-30)),
                ),
                "SWITCHOFFSET('bad', '+00:00')": None,
                "TODATETIMEOFFSET('2020-02-29T10:11:12', 'bad')": None,
                "DATEPART(tz, TODATETIMEOFFSET('2020-02-29T10:11:12', '+02:00'))": 120,
                "DATEPART(tzoffset, TODATETIMEOFFSET('2020-02-29T10:11:12', '-03:30'))": -210,
                "DATENAME(tz, TODATETIMEOFFSET('2020-02-29T10:11:12', '+02:00'))": "+02:00",
                "DATENAME(tzoffset, TODATETIMEOFFSET('2020-02-29T10:11:12', '-03:30'))": "-03:30",
                "DATEPART(tz, '2020-02-29T10:11:12')": 0,
                "DATENAME(tz, '2020-02-29T10:11:12')": "+00:00",
                "DATALENGTH('AB')": 2,
                "DATALENGTH('ç')": 1,
                "DATALENGTH(NULL)": None,
                "CHR(65)": "A",
                "CHR(0)": "\x00",
                "CHR(-1)": None,
                "CHR(55296)": None,
                "CHR('x')": None,
                "PARSENAME('server.database.dbo.Users', 2)": "dbo",
                "PARSENAME('a.b.c.d.e', 5)": None,
                "ASCII('😀')": 55357,
                "CHAR(55296)": "55296",
                "LEFT('abc', 0)": "",
                "RIGHT('abc', -1)": "",
                "STUFF('abcdef', 2, 3, 'X')": "aXef",
                "STUFF('abc', 0, 1, 'X')": None,
                "STUFF('abc', 5, 1, 'X')": None,
                "SOUNDEX('Robert')": "R163",
                "SOUNDEX('B-B')": "B100",
                "DIFFERENCE('Robert', 'Rupert')": 4,
                "DIFFERENCE('', 'Robert')": 0,
                "CHARINDEX('b', 'abc', 2)": 2,
                "CHARINDEX('a', 'abc', 2)": 0,
                "CHARINDEX('', 'abc', 2)": 2,
                "CHARINDEX(NULL, 'abc')": 1,
                "QUOTENAME('a]b', '[')": "[a]]b]",
                "QUOTENAME('a)b', '(')": "(a))b)",
                "QUOTENAME('a>b', '<')": "<a>>b>",
                "QUOTENAME('a}b', '{')": "{a}}b}",
                "RAND(0)": 0.9435973904241444,
                "RAND(1)": 0.7135919932129235,
                "RAND(2)": 0.7136106261841817,
                "ROUND(CAST(2.5 AS DOUBLE))": 3.0,
                "MOD(-7, 3)": Decimal("-1"),
                "MOD(7, -3)": Decimal("1"),
                "MOD(-7, -3)": Decimal("-1"),
                "MOD(1, 0)": None,
                "GREATEST(1, NULL, 2)": None,
                "LEAST(1, NULL, 2)": None,
                "ERROR_LINE()": 0,
                "ERROR_NUMBER()": 0,
                "ERROR_SEVERITY()": 0,
                "ERROR_STATE()": 0,
                "ERROR_MESSAGE()": "",
                "ERROR_PROCEDURE()": "",
                "STR(123.45, 6, 1)": " 123.5",
                "STR(2.5, 1, 0)": "3",
                "STR(-2.5, 2, 0)": "-3",
                "STR(12345, 3)": "***",
                "STR(1, 5, -1)": "    1",
                "STR(NULL, 5)": None,
                "NANVL(NULL, 5)": 5,
                "NANVL(1, NULL)": 1,
                "REMAINDER(7, 3)": 1.0,
            }
            for expression, expected in sqlserver_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertTrue(
                math.isnan(
                    connection.execute("SELECT REMAINDER(1, 0)").fetchone()[0]
                )
            )
            self.assertTrue(
                math.isnan(connection.execute("SELECT ACOS(2)").fetchone()[0])
            )
            self.assertTrue(
                math.isnan(connection.execute("SELECT ASIN(-2)").fetchone()[0])
            )
            self.assertTrue(
                math.isnan(connection.execute("SELECT POWER(-1, 0.5)").fetchone()[0])
            )
            self.assertIsNone(
                connection.execute("SELECT SQRT(-1)").fetchone()[0]
            )
            sqlserver_now = connection.execute(
                "SELECT GETDATE(), GETUTCDATE(), SYSUTCDATETIME(), "
                "SYSDATETIMEOFFSET()"
            ).fetchone()
            self.assertLessEqual(
                abs((sqlserver_now[0] - sqlserver_now[1]).total_seconds()), 3
            )
            self.assertLessEqual(
                abs((sqlserver_now[0] - sqlserver_now[2]).total_seconds()), 3
            )
            self.assertEqual(sqlserver_now[3].utcoffset(), timedelta(0))
            self.assertLessEqual(
                abs(
                    (
                        sqlserver_now[0] - sqlserver_now[3].replace(tzinfo=None)
                    ).total_seconds()
                ),
                3,
            )
            compressed = connection.execute("SELECT COMPRESS('abc')").fetchone()[0]
            self.assertEqual(compressed[:3], b"\x1f\x8b\x08")
            self.assertEqual(compressed[8:10], b"\x04\x00")
            self.assertEqual(
                connection.execute("SELECT DECOMPRESS(COMPRESS('abc'))").fetchone()[0],
                b"abc",
            )
            self.assertEqual(
                connection.execute("SELECT DECOMPRESS('abc')").fetchone()[0],
                None,
            )
            with self.assertRaises(NotSupportedError):
                connection.execute("SELECT STRING_ESCAPE('a', 'xml')")
        with NativeDatabase("db2") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT NEXT_DAY('2020-02-14 10:11:12', 'mon'), "
                    "NEXT_DAY('2020-02-14', 'MONDAY'), "
                    "MIDNIGHT_SECONDS('10:11:12'), "
                    "MIDNIGHT_SECONDS('2020-02-14 10:11:12')"
                ).fetchone(),
                (
                    datetime(2020, 2, 17),
                    datetime(2020, 2, 17),
                    36672,
                    36672,
                ),
            )
        with NativeDatabase("firebird") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT TRUNC(CAST(-2.9 AS DOUBLE), 0), "
                    "TRUNC(CAST(2.9 AS DOUBLE), 0)"
                ).fetchone(),
                (-2.0, 2.0),
            )
        with NativeDatabase("sqlite") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT UNISTR('a\\+000042cd'), UNISTR('A\\0042'), "
                    "UNISTR_QUOTE('O''Reilly'), TO_ASCII('café')"
                ).fetchone(),
                ("aBcd", "AB", "'O''Reilly'", "cafe"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT UNIXEPOCH('1970-01-01 00:00:00'), "
                    "UNIXEPOCH('2024-01-01 00:00:00')"
                ).fetchone(),
                (0, 1704067200),
            )
            self.assertGreaterEqual(
                connection.execute("SELECT UNIXEPOCH()").fetchone()[0], 1700000000
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TYPEOF(NULL), TYPEOF(1.5), TYPEOF('x'), TYPEOF(ZEROBLOB(1))"
                ).fetchone(),
                ("null", "real", "text", "blob"),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT ZEROBLOB(NULL), ZEROBLOB(-1), ZEROBLOB(0)"
                ).fetchone(),
                (None, b"", b""),
            )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT AGE('2024-01-02', '2024-01-01')").fetchone(),
                (timedelta(days=1),),
            )
            self.assertGreaterEqual(
                connection.execute("SELECT AGE('2024-01-01')").fetchone()[0],
                timedelta(days=1),
            )
            ident_cases = {
                "PARSE_IDENT('public.users')": ["public", "users"],
                "PARSE_IDENT('users')": ["users"],
                'PARSE_IDENT(\'"my.schema"."my.table"\')': ["my.schema", "my.table"],
                "PARSE_IDENT('a..b')": None,
                'PARSE_IDENT(\'"unterminated\')': None,
                "PARSE_IDENT(NULL)": None,
            }
            for expression, expected in ident_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            make_timestamp = connection.execute(
                "SELECT MAKE_TIMESTAMPTZ(2024, 1, 2, 3, 4, 5)"
            ).fetchone()[0]
            self.assertEqual(
                make_timestamp.replace(tzinfo=None), datetime(2024, 1, 2, 3, 4, 5)
            )
            self.assertEqual(
                make_timestamp.utcoffset(),
                datetime.now().astimezone().utcoffset(),
            )
            split_cases = {
                "SPLIT_PART('abc', '', 1)": "abc",
                "SPLIT_PART('a,b,c', ',', -1)": "",
                "SPLIT_PART('a,b,c', ',', 2)": "b",
                "TRANSLATE('abc', 'abc', 'xy')": "xy",
                "TRANSLATE('abc', 'ab', 'x')": "xc",
                "BIT_LENGTH('😀')": 16,
                "BIT_LENGTH(X'0102')": 16,
                "OCTET_LENGTH('á')": 2,
                "OCTET_LENGTH(X'0102')": 2,
                "BIN(5)": "101",
                "BIN(-1)": "1" * 64,
            }
            for expression, expected in split_cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )

    def test_provider_specific_function_gating(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            with self.assertRaisesRegex(ProgrammingError, "SHA1"):
                connection.execute("SELECT SHA1('abc')")
            with self.assertRaisesRegex(ProgrammingError, "DATE_FORMAT"):
                connection.execute(
                    "SELECT DATE_FORMAT('2020-01-01', '%Y')"
                )
        with NativeDatabase("mysql") as database, database.session() as connection:
            with self.assertRaisesRegex(ProgrammingError, "DATEFROMPARTS"):
                connection.execute("SELECT DATEFROMPARTS(2020, 1, 1)")

    def test_mysql_temporal_function_catalog(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            cases = {
                "DATE('2024-05-01 10:20:30')": date(2024, 5, 1),
                "TIME('10:20:30')": time(10, 20, 30),
                "TIMESTAMP('2024-05-01 10:20:30')": datetime(2024, 5, 1, 10, 20, 30),
                "MAKEDATE(2020, 60)": date(2020, 2, 29),
                "MAKETIME(12, 30, 15)": timedelta(hours=12, minutes=30, seconds=15),
                "DAYNAME('2024-05-01')": "Wednesday",
                "MONTHNAME('2024-03-15')": "March",
                "DAYOFMONTH('2020-02-10')": 10,
                "DAYOFWEEK('2024-05-05')": 1,
                "DAYOFYEAR('2024-02-01')": 32,
                "DAYOFWEEK_ISO('2024-05-06')": 1,
                "WEEK_ISO('2024-01-04')": 1,
                "WEEKDAY('2024-05-06')": 0,
                "MICROSECOND('2020-01-01 10:00:00.123456')": 123456,
                "MIDNIGHT_SECONDS('2020-01-01 01:02:03')": 3723,
                "ADDTIME('2020-01-01 10:00:00', '02:30:00')": datetime(2020, 1, 1, 12, 30),
                "SUBTIME('2020-01-01 10:00:00', '02:30:00')": datetime(2020, 1, 1, 7, 30),
                "TIME_FORMAT('10:05:06', '%H:%i:%s')": "10:05:06",
                "PERIOD_ADD(202001, 2)": 202003,
                "PERIOD_DIFF(202003, 202001)": 2,
                "WEEKOFYEAR('2024-01-04')": 1,
                "YEARWEEK('2024-01-04')": 202401,
                "QUARTER('2020-05-01')": 2,
                "TO_DAYS('2024-05-01')": date(2024, 5, 1).toordinal(),
                "TO_SECONDS('2024-05-01 01:02:03')": (date(2024, 5, 1).toordinal() - 1) * 86400 + 3723 + 1,
                "UNIX_TIMESTAMP('1970-01-02 00:00:00')": 86400,
                "SEC_TO_TIME(3661)": timedelta(seconds=3661),
                "TIME_TO_SEC('01:01:01')": 3661,
                "DATEDIFF('2024-05-02', '2024-05-01')": 1,
                "DATE_FORMAT('2020-02-29 10:05:06', '%Y-%m-%d %H:%i:%s')": "2020-02-29 10:05:06",
                "DATE_FORMAT('2024-02-29 13:04:05.123456', '%Y-%m-%d %H:%i:%s.%f')": "2024-02-29 13:04:05.123456",
                "DATE_FORMAT('2024-02-29 13:04:05', '%c/%e/%k/%l/%h/%a/%b/%M/%W/%j/%w')": "2/29/13/1/01/Thu/Feb/February/Thursday/060/4",
                "DATE_FORMAT('2024-02-29 13:04:05', '%r/%T')": "01:04:05 PM/13:04:05",
                "STR_TO_DATE('2020-02-29 10:05:06', '%Y-%m-%d %H:%i:%s')": datetime(2020, 2, 29, 10, 5, 6),
                "FROM_UNIXTIME(86400)": datetime(1970, 1, 2),
                "FROM_UNIXTIME(86400, '%Y-%m-%d')": "1970-01-02",
                "FROM_DAYS(738000)": date(1, 1, 1) + timedelta(days=737999),
                "GET_FORMAT(DATE, 'ISO')": "%Y-%m-%d",
                "CONVERT_TZ('2020-01-01 00:00:00', '+00:00', '+02:00')": datetime(2020, 1, 1, 2),
                "DATE_ADD('2020-01-01', INTERVAL 2 DAY)": datetime(2020, 1, 3),
                "DATE_SUB('2020-01-31', INTERVAL 1 MONTH)": datetime(2019, 12, 31),
                "ADDDATE('2020-01-01', INTERVAL 3 HOUR)": datetime(2020, 1, 1, 3),
                "DATEADD(DAY, 2, '2020-01-01')": datetime(2020, 1, 3),
                "TIMESTAMPADD(HOUR, 2, '2020-01-01 00:00:00')": datetime(2020, 1, 1, 2),
                "TIMESTAMPDIFF(DAY, '2020-01-01', '2020-01-03')": 2,
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
            self.assertEqual(
                connection.execute("SELECT LAST_DAY('2020-02-10')").fetchone()[0].date(),
                date(2020, 2, 29),
            )

    def test_sqlserver_temporal_and_oracle_db2_catalog(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            cases = {
                "DATEADD(DAY, 2, '2020-01-01')": datetime(2020, 1, 3),
                "DATEDIFF(DAY, '2020-01-01', '2020-01-03')": 2,
                "DATEPART(YEAR, '2020-01-01')": 2020,
                "DATEPART(MONTH, '2020-05-06')": 5,
                "DATENAME(MONTH, '2020-01-01')": "January",
                "DATEFROMPARTS(2020, 2, 29)": date(2020, 2, 29),
                "TIMEFROMPARTS(12, 30, 15)": time(12, 30, 15),
                "DATETIMEFROMPARTS(2020, 2, 29, 12, 30, 15)": datetime(2020, 2, 29, 12, 30, 15),
                "FORMAT(1234.5, 'N2')": "1,234.50",
                "FORMAT(42, 'D5')": "00042",
                "FORMAT(1234.5, '0.00')": "1234.50",
                "FORMAT(DATE '2024-01-02', 'yyyy-MM-dd')": "2024-01-02",
                "FORMAT(DATE '2024-01-02', 'MM/dd/yyyy')": "01/02/2024",
                "FORMAT(1234.5, 'N2', 'pt-BR')": "1.234,50",
                "FORMAT(1234.5, 'N2', 'en-US')": "1,234.50",
                "FORMAT(DATE '2024-01-02', 'd', 'en-US')": "1/2/2024",
                "FORMAT(DATE '2024-01-02', 'D', 'pt-BR')": "terça-feira, 2 de janeiro de 2024",
                "FORMAT(DATE '2024-01-02', 'D', 'de-DE')": "Dienstag, 2. Januar 2024",
                "FORMAT(DATE '2024-01-02', 't', 'en-US')": "00:00",
                "FORMAT(DATE '2024-01-02', 'yyyy', 'th-TH')": "2567",
                "FORMAT(DATE '2024-01-02', 'yyyy', 'ar-SA')": "1445",
                "FORMAT(DATE '2024-01-02', 'yyyy', 'fa-IR')": "1402",
                "FORMAT(DATE '2024-01-02', 'yyyy', 'he-IL')": "2024",
                "FORMAT(DATE '2024-01-02', 'd', 'th-TH')": "2/1/2567",
                "FORMAT(DATE '2024-01-02', 'd', 'ja-JP')": "2024/01/02",
                "FORMAT(DATE '2024-01-02', 'd', 'he-IL')": "2.1.2024",
                "FORMAT(DATE '2024-01-02', 'd', 'ar-SA')": "20\u200f\u200f/6\u200f\u200f/1445 بعد الهجرة",
                "FORMAT(DATE '2024-01-02', 'D', 'ar-SA')": "الثلاثاء، 20 جمادى الآخرة 1445 بعد الهجرة",
                "FORMAT(DATE '2024-01-02', 'D', 'fa-IR')": "1402 دی 12, سه‌شنبه",
                "FORMAT(DATE '2024-01-02', 'D', 'ja-JP')": "2024年1月2日火曜日",
                "FORMAT(DATE '2024-01-02', 'D', 'th-TH')": "วันอังคารที่ 2 มกราคม พ.ศ. 2567",
                "FORMAT(DATE '2024-01-02', 'D', 'he-IL')": "יום שלישי, 2 בינואר 2024",
                "FORMAT(DATE '2024-01-02', 'MMMM', 'he-IL')": "ינואר",
                "FORMAT(DATE '2024-01-02', 'MMM', 'he-IL')": "ינו׳",
                "FORMAT(DATE '2024-01-02', 'MMMM', 'ja-JP')": "1月",
                "FORMAT(DATE '2024-01-02', 'MMMM', 'ar-SA')": "جمادى الآخرة",
                "FORMAT(CAST('2024-01-02' AS DATE), 'gg', 'ja-JP')": "西暦",
                "FORMAT(CAST('2024-01-02' AS DATE), 'gg', 'he-IL')": "לספירה",
                "FORMAT(CAST('2024-01-02' AS DATE), 'gg', 'ar-SA')": "بعد الهجرة",
                "FORMAT(CAST('2024-01-02' AS DATE), 'gg', 'fa-IR')": "ه‍.ش.",
                "FORMAT(CAST('2024-01-02' AS DATE), 'gg', 'th-TH')": "พ.ศ.",
                "FORMAT(DATE '2024-01-02', 'gg yyyy', 'ja-JP')": "西暦 2024",
                "FORMAT(DATE '2014-10-31', 'yyyy', 'he-IL')": "2014",
                "FORMAT(DATE '2014-10-31', 'd', 'he-IL')": "31.10.2014",
                "FORMAT(DATE '2014-10-31', 'D', 'he-IL')": "יום שישי, 31 באוקטובר 2014",
            }
            for expression, expected in cases.items():
                with self.subTest(expression=expression):
                    self.assertEqual(
                        connection.execute(f"SELECT {expression}").fetchone(),
                        (expected,),
                    )
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT DATE_TRUNC('MONTH', '2020-02-15 10:20:30')"
                ).fetchone(),
                (datetime(2020, 2, 1),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(DATE '2024-01-02', 'YYYY-MM-DD')"
                ).fetchone(),
                ("2024-01-02",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(DATE '2024-02-29', "
                    "'YYYY-MM-DD HH24:MI:SS')"
                ).fetchone(),
                ("2024-02-29 00:00:00",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(DATE '2024-02-29', 'MONTH DD, YYYY')"
                ).fetchone(),
                ("February 29, 2024",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(DATE '2024-02-29', 'DAY/Q/IW')"
                ).fetchone(),
                ("Thursday/1/09",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_DATE('2024-01-02', 'YYYY-MM-DD')"
                ).fetchone(),
                (date(2024, 1, 2),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(1234.5, '9999D00')"
                ).fetchone(),
                (" 1234.50",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_NUMBER('1234.50', '9999D99')"
                ).fetchone(),
                (Decimal("1234.50"),),
            )
        with NativeDatabase("oracle") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT LAST_DAY('2020-02-10')").fetchone()[0].date(),
                date(2020, 2, 29),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT NEXT_DAY('2020-01-01', 'MONDAY')"
                ).fetchone(),
                (datetime(2020, 1, 6),),
            )
            self.assertEqual(
                connection.execute("SELECT ADD_MONTHS('2020-01-31', 1)").fetchone(),
                (datetime(2020, 2, 29),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(1234.5, '9999D00')"
                ).fetchone(),
                ("1234.50",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_APPROX_COUNT_DISTINCT(1), TO_APPROX_PERCENTILE(1)"
                ).fetchone(),
                (None, None),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_DATAGUIDE('{\"a\": 1}')"
                ).fetchone(),
                ("{}",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT JSON_TRANSFORM('{\"a\": 1}')"
                ).fetchone(),
                ('{"a": 1}',),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_NUMBER('1,234.50', '9G999D99')"
                ).fetchone(),
                (Decimal("1234.50"),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_NUMBER('(1,234.50)', '9G999D99')"
                ).fetchone(),
                (Decimal("-1234.50"),),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(TO_TIMESTAMP_TZ("
                    "'2024-01-02 03:04:05 +02:00', "
                    "'YYYY-MM-DD HH24:MI:SS TZH:TZM'), "
                    "'YYYY-MM-DD HH24:MI:SS TZH:TZM')"
                ).fetchone(),
                ("2024-01-02 03:04:05 +02:00",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT TO_CHAR(TO_TIMESTAMP_TZ("
                    "'2024-01-02 03:04:05 -03:30', "
                    "'YYYY-MM-DD HH24:MI:SS TZH:TZM'), 'TZH/TZM/TZR')"
                ).fetchone(),
                ("-03/30/-03:30",),
            )
        with NativeDatabase("db2") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT ADD_DAYS('2020-01-01', 2)").fetchone(),
                (datetime(2020, 1, 3),),
            )
            self.assertEqual(
                connection.execute("SELECT DAYNAME('2024-05-01')").fetchone(),
                ("Wednesday",),
            )
        with NativeDatabase("firebird") as database, database.session() as connection:
            self.assertEqual(
                connection.execute("SELECT DATEADD(DAY, 2, '2020-01-01')").fetchone(),
                (datetime(2020, 1, 3),),
            )


class DiagnosticsConformanceTests(unittest.TestCase):
    def test_localized_error_messages(self) -> None:
        expectations = {
            "en": "Duplicate entry",
            "pt": "Entrada duplicada",
            "es": "Entrada duplicada",
            "fr": "Entrée en double",
            "it": "Voce duplicata",
            "de": "Doppelter Eintrag",
        }
        for locale, expected in expectations.items():
            with self.subTest(locale=locale):
                with NativeDatabase("mysql", locale=locale) as database, database.session() as connection:
                    connection.execute("CREATE TABLE t (id INT PRIMARY KEY)")
                    connection.execute("INSERT INTO t VALUES (1)")
                    with self.assertRaises(DuplicateKeyError) as caught:
                        connection.execute("INSERT INTO t VALUES (1)")
                    self.assertIn(expected, str(caught.exception))

    def test_detailed_execution_plan(self) -> None:
        with NativeDatabase() as database, database.session(plan_history=8) as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(20))")
            connection.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
            connection.execute("SELECT * FROM t")
            plan = connection.last_execution_plan
            self.assertEqual(plan.input_tables, ("t",))
            self.assertEqual(plan.estimated_rows_read, 2)
            self.assertEqual(plan.actual_rows, 2)
            self.assertEqual(plan.selectivity_pct, 100.0)
            self.assertGreater(plan.rows_per_ms, 0)
            self.assertIn("TABLE_SCAN", plan.warnings)
            self.assertIn("SELECT_STAR", plan.warnings)
            self.assertTrue(plan.recommendations)
            connection.execute("SELECT name FROM t WHERE id = 1")
            filtered = connection.last_execution_plan
            self.assertEqual(filtered.selectivity_pct, 50.0)
            self.assertEqual(filtered.warnings, ())

    def test_partition_predicate_pruning(self) -> None:
        with NativeDatabase("mysql") as database, database.session(plan_history=4) as connection:
            connection.execute(
                "CREATE TABLE t (id INT, year INT) PARTITION BY RANGE (year) ("
                "PARTITION p2024 VALUES LESS THAN (2025), "
                "PARTITION p2025 VALUES LESS THAN (2026))"
            )
            connection.execute("INSERT INTO t VALUES (1, 2024), (2, 2025)")
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE year = 2024").fetchall(),
                [(1, 2024)],
            )
            plan = connection.last_execution_plan
            self.assertEqual(plan.partitions_read, ("p2024",))
            self.assertEqual(plan.estimated_rows_read, 1)
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE year >= 2025").fetchall(),
                [(2, 2025)],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("p2025",))
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE year <> 2024").fetchall(),
                [(2, 2025)],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("p2025",))
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE year NOT IN (2024)").fetchall(),
                [(2, 2025)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT * FROM t WHERE year NOT BETWEEN 2024 AND 2024"
                ).fetchall(),
                [(2, 2025)],
            )
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE year = ?", (2024,)).fetchall(),
                [(1, 2024)],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("p2024",))
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE year IS NULL").fetchall(), []
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ())
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE year IS NOT NULL").fetchall(),
                [(1, 2024), (2, 2025)],
            )
            self.assertEqual(
                connection.last_execution_plan.partitions_read, ("p2024", "p2025")
            )
        with NativeDatabase("mysql") as database, database.session(plan_history=4) as connection:
            connection.execute(
                "CREATE TABLE t (id INT, name VARCHAR(10)) PARTITION BY LIST (name) ("
                "PARTITION pa VALUES IN ('apple', 'apricot'), "
                "PARTITION pb VALUES IN ('banana'))"
            )
            connection.execute("INSERT INTO t VALUES (1, 'apple'), (2, 'banana')")
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE name LIKE 'a%'").fetchall(),
                [(1, "apple")],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("pa",))
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE name REGEXP '^a'").fetchall(),
                [(1, "apple")],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("pa",))
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE UPPER(name) = 'APPLE'").fetchall(),
                [(1, "apple")],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("pa",))
            self.assertEqual(
                connection.execute("SELECT * FROM t WHERE t.name = 'banana'").fetchall(),
                [(2, "banana")],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("pb",))

    def test_year_partition_expression_and_temporal_functions(self) -> None:
        with NativeDatabase("mysql") as database, database.session(plan_history=6) as connection:
            connection.execute(
                "CREATE TABLE events (id INT, created_at DATE) "
                "PARTITION BY RANGE (YEAR(created_at)) ("
                "PARTITION p2024 VALUES LESS THAN (2025), "
                "PARTITION p2025 VALUES LESS THAN (2026))"
            )
            connection.execute(
                "INSERT INTO events VALUES (1, '2024-05-01'), (2, '2025-06-02')"
            )
            self.assertEqual(
                connection.execute("SELECT id FROM events ORDER BY id").fetchall(),
                [(1,), (2,)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM events WHERE YEAR(created_at) = 2025"
                ).fetchall(),
                [(2,)],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("p2025",))
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM events WHERE created_at = '2024-05-01'"
                ).fetchall(),
                [(1,)],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("p2024",))
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM events WHERE created_at BETWEEN "
                    "'2024-01-01' AND '2024-12-31'"
                ).fetchall(),
                [(1,)],
            )
            self.assertEqual(connection.last_execution_plan.partitions_read, ("p2024",))
            self.assertEqual(
                connection.execute(
                    "SELECT MONTH(created_at), DAY(created_at) FROM events "
                    "WHERE id = 2"
                ).fetchall(),
                [(6, 2)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT EXTRACT(YEAR FROM DATE '2024-05-01'), "
                    "EXTRACT(MONTH FROM TIMESTAMP '2024-05-01 10:20:30')"
                ).fetchall(),
                [(2024, 5)],
            )
            with self.assertRaisesRegex(ProgrammingError, "partition"):
                connection.execute("INSERT INTO events VALUES (3, '2030-01-01')")

    def test_explorer_template_runs_on_native_engine(self) -> None:
        try:
            from contextlib import closing, redirect_stdout
            from io import StringIO
            import json
            from pathlib import Path
            import sqlite3
            from tempfile import TemporaryDirectory
            from dbsqllikemem_explorer_core.cli import main as explorer_main
        except Exception as error:  # pragma: no cover - optional explorer package
            self.skipTest(f"Explorer dependencies are not available: {error}")
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            source = folder / "source.sqlite"
            output = folder / "fixtures"
            with closing(sqlite3.connect(source)) as origin, origin:
                origin.executescript(
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT);"
                    "CREATE INDEX orders_by_label ON orders(label);"
                    "CREATE TRIGGER normalize_order AFTER INSERT ON orders "
                    "BEGIN UPDATE orders SET label = upper(label) WHERE id = new.id; END;"
                )
            options = [str(source), "--output", str(output), "--object", "orders"]
            with redirect_stdout(StringIO()) as preview:
                self.assertEqual(0, explorer_main(["plan", *options]))
                expected = json.loads(preview.getvalue())["files"]
            with redirect_stdout(StringIO()):
                self.assertEqual(0, explorer_main(["generate", *options]))
            artifact = Path(expected[0])
            factory = {}
            exec(compile(artifact.read_bytes(), str(artifact), "exec"), factory)
            with NativeDatabase() as database, database.session() as connection:
                factory["create"](connection)
                connection.execute("INSERT INTO orders VALUES (1, 'sample')")
                self.assertEqual(
                    connection.execute("SELECT label FROM orders").fetchall(),
                    [("SAMPLE",)],
                )


class TransactionConformanceTests(unittest.TestCase):
    def test_rollback_and_savepoints(self) -> None:
        with NativeDatabase() as database:
            with database.connect() as connection:
                connection.execute("CREATE TABLE t (id INT)")
                connection.begin()
                connection.execute("INSERT INTO t VALUES (1)")
                connection.execute("SAVEPOINT s")
                connection.execute("INSERT INTO t VALUES (2)")
                connection.execute("ROLLBACK TO SAVEPOINT s")
                connection.commit()
                self.assertEqual(connection.execute("SELECT id FROM t").fetchall(), [(1,)])
            with database.connect() as connection:
                connection.begin()
                connection.execute("INSERT INTO t VALUES (3)")
                connection.rollback()
                self.assertEqual(connection.execute("SELECT COUNT(*) FROM t").fetchone(), (1,))

    def test_temporary_table_scope(self) -> None:
        with NativeDatabase() as database:
            with database.session() as first:
                first.execute("CREATE TEMP TABLE t (id INT)")
                first.execute("INSERT INTO t VALUES (1)")
                self.assertEqual(first.execute("SELECT id FROM t").fetchall(), [(1,)])
            with database.session() as second:
                with self.assertRaises(TableNotFoundError):
                    second.execute("SELECT id FROM t").fetchall()


class ParserConformanceTests(unittest.TestCase):
    def test_batches_and_parameter_styles(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            with connection.execute(
                "SELECT :a AS first; SELECT :a AS second", {"a": 1}
            ) as cursor:
                self.assertEqual(cursor.fetchall(), [(1,)])
                self.assertTrue(cursor.nextset())
                self.assertEqual(cursor.fetchall(), [(1,)])
            with connection.execute(
                "SELECT 'semi; literal' AS text, ? AS value", (7,)
            ) as cursor:
                self.assertEqual(cursor.fetchall(), [("semi; literal", 7)])

    def test_rowcount_probe(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT)")
            connection.execute("INSERT INTO t VALUES (1), (2)")
            self.assertEqual(connection.execute("SELECT @@ROWCOUNT").fetchone(), (2,))
            self.assertEqual(connection.execute("SELECT ROWCOUNT()").fetchone(), (2,))


class TriggerConformanceTests(unittest.TestCase):
    def test_after_insert_update_and_delete(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(30))")
            connection.execute(
                "CREATE TABLE audit (old_name VARCHAR(30), new_name VARCHAR(30))"
            )
            connection.execute(
                "CREATE TRIGGER tr_insert AFTER INSERT ON items BEGIN "
                "INSERT INTO audit VALUES (NULL, new.name); END"
            )
            connection.execute(
                "CREATE TRIGGER tr_update AFTER UPDATE ON items BEGIN "
                "INSERT INTO audit VALUES (old.name, new.name); END"
            )
            connection.execute(
                "CREATE TRIGGER tr_delete AFTER DELETE ON items BEGIN "
                "INSERT INTO audit VALUES (old.name, 'deleted'); END"
            )
            connection.execute("INSERT INTO items VALUES (1, 'a')")
            connection.execute("UPDATE items SET name = 'b' WHERE id = 1")
            connection.execute("DELETE FROM items WHERE id = 1")
            self.assertEqual(
                connection.execute("SELECT old_name, new_name FROM audit").fetchall(),
                [(None, "a"), ("a", "b"), ("b", "deleted")],
            )
            connection.execute("DROP TRIGGER tr_insert ON items")
            connection.execute("INSERT INTO items VALUES (2, 'c')")
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM audit").fetchone(), (3,)
            )

    def test_trigger_when_and_execution_order(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(30))"
            )
            connection.execute("CREATE TABLE audit (value INT)")
            connection.execute(
                "CREATE TRIGGER tr_when AFTER INSERT ON items WHEN (new.id > 0) "
                "BEGIN INSERT INTO audit VALUES (new.id); END"
            )
            connection.execute(
                "CREATE TRIGGER tr_update_when AFTER UPDATE ON items "
                "WHEN (old.name <> new.name) BEGIN INSERT INTO audit VALUES (100); END"
            )
            connection.execute("INSERT INTO items VALUES (1, 'a'), (-1, 'b')")
            self.assertEqual(
                connection.execute("SELECT value FROM audit").fetchall(), [(1,)]
            )
            connection.execute("UPDATE items SET name = 'a' WHERE id = 1")
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM audit").fetchone(), (1,)
            )
            connection.execute("UPDATE items SET name = 'c' WHERE id = 1")
            self.assertEqual(
                connection.execute("SELECT value FROM audit ORDER BY value").fetchall(),
                [(1,), (100,)],
            )
            connection.execute("DROP TRIGGER IF EXISTS missing ON items")
            connection.execute(
                "CREATE TRIGGER IF NOT EXISTS tr_when AFTER INSERT ON items "
                "BEGIN INSERT INTO audit VALUES (999); END"
            )
            connection.execute("INSERT INTO items VALUES (2, 'd')")
            self.assertEqual(
                connection.execute("SELECT value FROM audit ORDER BY value").fetchall(),
                [(1,), (2,), (100,)],
            )

    def test_trigger_body_semicolon_and_case(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(30))")
            connection.execute(
                "CREATE TRIGGER edit_item AFTER INSERT ON items BEGIN "
                "UPDATE items SET name = CASE WHEN new.id = 1 THEN upper(name) "
                "ELSE lower(name) END WHERE id = new.id; "
                "UPDATE items SET name = name || ';end' WHERE id = new.id; END"
            )
            connection.execute("INSERT INTO items VALUES (1, 'Sample')")
            self.assertEqual(
                connection.execute("SELECT name FROM items").fetchall(),
                [("SAMPLE;end",)],
            )


class ProcedureConformanceTests(unittest.TestCase):
    def test_procedure_contract(self) -> None:
        with NativeDatabase("sqlserver") as database:
            database.add_procedure(
                ProcedureDef(
                    "sp_status",
                    required_in=(ProcedureParameter("tenant_id", int),),
                    out_params=(ProcedureParameter("code", int),),
                    return_param=ProcedureParameter("status", int),
                )
            )
            with database.session() as connection:
                cursor = connection.execute("CALL sp_status(?, ?, ?)", (9, None, None))
                self.assertEqual(cursor.procedure_parameters, (9, 0, 0))
                with self.assertRaises(ParameterError):
                    connection.execute("CALL sp_status(?, ?, ?)", ())
                with self.assertRaises(ProcedureError):
                    connection.execute("CALL sp_status(?, ?, ?)", (None, None, None))

    def test_procedure_callbacks_and_result_sets(self) -> None:
        with NativeDatabase("sqlserver") as database:
            database.database.register_procedure(
                "sp_tuple", lambda value: (value,)
            )
            database.database.register_procedure(
                "sp_rows",
                lambda: ProcedureResult(
                    columns=("v",),
                    rows=((1,), (2,)),
                    rowcount=2,
                    has_result_set=True,
                ),
            )
            with database.session() as connection:
                cursor = connection.execute("CALL sp_tuple(?)", (7,))
                self.assertEqual(cursor.procedure_parameters, (7,))
                rows = connection.execute("CALL sp_rows").fetchall()
                self.assertEqual(rows, [(1,), (2,)])
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute(
                "CREATE FUNCTION public.adjust(amount INT, delta INT DEFAULT 2) "
                "RETURNS INT RETURN amount + delta"
            )
            with self.assertRaises(ProgrammingError):
                connection.execute("SELECT public.adjust()").fetchall()

    def test_function_contract(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute(
                "CREATE FUNCTION public.adjust(amount INT, delta INT DEFAULT 2) "
                "RETURNS INT RETURN amount + delta"
            )
            self.assertEqual(connection.execute("SELECT public.adjust(40)").fetchone(), (42,))
            self.assertEqual(connection.execute("SELECT public.adjust(40, 3)").fetchone(), (43,))

    def test_execute_block_and_statement(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT, n INT)")
            connection.execute(
                "EXECUTE BLOCK AS "
                "DECLARE i INTEGER = 0; DECLARE total INTEGER = 0; "
                "BEGIN "
                "WHILE (i < 3) DO BEGIN SET i = i + 1; SET total = total + i; END; "
                "INSERT INTO t VALUES (1, total); "
                "IF (total = 6) THEN SET total = total + 1; ELSE SET total = 0; "
                "SELECT total INTO total FROM t WHERE id = 1; "
                "EXECUTE STATEMENT 'SELECT 42' INTO total; "
                "INSERT INTO t VALUES (2, total); "
                "FOR SELECT id FROM t INTO i DO INSERT INTO t VALUES (i + 10, i); "
                "END"
            )
            self.assertEqual(
                connection.execute("SELECT * FROM t ORDER BY id").fetchall(),
                [(1, 6), (2, 42), (11, 1), (12, 2)],
            )
            self.assertEqual(
                connection.execute("EXECUTE STATEMENT 'SELECT 42'").fetchone(), (42,)
            )

    def test_alter_function(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute(
                "CREATE FUNCTION public.adjust(amount INT) RETURNS INT RETURN amount + 1"
            )
            connection.execute("ALTER FUNCTION public.adjust(INT) RENAME TO adjust2")
            self.assertEqual(connection.execute("SELECT public.adjust2(40)").fetchone(), (41,))

    def test_custom_exception_message(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE audit (message VARCHAR(50))")
            connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "EXCEPTION custom_error 'detail text'; "
                "WHEN custom_error DO INSERT INTO audit VALUES (SQLERRM); END"
            )
            self.assertEqual(
                connection.execute("SELECT message FROM audit").fetchall(),
                [("custom_error: detail text",)],
            )
            with self.assertRaisesRegex(ProgrammingError, "boom"):
                connection.execute(
                    "EXECUTE BLOCK AS BEGIN EXCEPTION custom_error 'boom'; END"
                )

    def test_execute_block_leave_and_named_exception(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT)")
            connection.execute(
                "EXECUTE BLOCK AS DECLARE i INTEGER = 0; BEGIN "
                "WHILE (i < 5) DO BEGIN SET i = i + 1; "
                "IF (i = 2) THEN LEAVE; END; "
                "INSERT INTO t VALUES (i); END"
            )
            self.assertEqual(connection.execute("SELECT * FROM t").fetchall(), [(2,)])
            connection.execute(
                "EXECUTE BLOCK AS DECLARE x INTEGER = 0; BEGIN "
                "EXCEPTION custom_error; "
                "WHEN custom_error DO SET x = 7; "
                "INSERT INTO t VALUES (x); END"
            )
            self.assertEqual(
                connection.execute("SELECT * FROM t ORDER BY id").fetchall(), [(2,), (7,)]
            )
            connection.execute(
                "EXECUTE BLOCK AS DECLARE x INTEGER = 0; BEGIN "
                "EXCEPTION other_error; WHEN ANY DO SET x = 9; "
                "INSERT INTO t VALUES (x); END"
            )
            self.assertEqual(
                connection.execute("SELECT * FROM t ORDER BY id").fetchall(),
                [(2,), (7,), (9,)],
            )
            connection.execute("CREATE TABLE unique_items (id INT PRIMARY KEY)")
            connection.execute("INSERT INTO unique_items VALUES (1)")
            connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "INSERT INTO unique_items VALUES (1); "
                "WHEN SQLCODE -803 DO INSERT INTO t VALUES (11); END"
            )
            connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "INSERT INTO unique_items VALUES (1); "
                "WHEN SQLSTATE '23000' DO INSERT INTO t VALUES (12); END"
            )
            connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "INSERT INTO unique_items VALUES (1); "
                "WHEN GDSCODE 335544665 DO INSERT INTO t VALUES (13); END"
            )
            connection.execute(
                "EXECUTE BLOCK AS BEGIN "
                "INSERT INTO unique_items VALUES (1); "
                "WHEN GDSCODE isc_duplicate_key DO INSERT INTO t VALUES (14); END"
            )
            self.assertEqual(
                connection.execute("SELECT id FROM t WHERE id >= 11 ORDER BY id").fetchall(),
                [(11,), (12,), (13,), (14,)],
            )


class ProfilerConformanceTests(unittest.TestCase):
    def test_profiled_connection_records_steps_and_metrics(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            profiled = ProfiledConnection(connection)
            with profiled.cursor() as cursor:
                cursor.execute("CREATE TABLE items (id INT)")
                cursor.executemany("INSERT INTO items VALUES (?)", [(1,), (2,)])
            with profiled.cursor() as cursor:
                cursor.execute("SELECT id FROM items ORDER BY id")
                self.assertEqual(cursor.fetchall(), [(1,), (2,)])
            with self.assertRaisesRegex(ProgrammingError, "missing"):
                profiled.cursor().execute("SELECT missing FROM items")

            steps = profiled.steps
            self.assertEqual(4, len(steps))
            self.assertEqual("execute", steps[0].operation)
            self.assertEqual("CREATE TABLE items (id INT)", steps[0].name)
            self.assertTrue(steps[1].succeeded)
            self.assertEqual(2, steps[1].rowcount)
            self.assertFalse(steps[3].succeeded)
            self.assertIn("missing", steps[3].error or "")
            self.assertGreater(steps[2].duration_ms, 0.0)

            phases = {phase.name: phase for phase in profiled.profiler.snapshot().phases}
            self.assertEqual(3, phases["execute"].hits)
            self.assertEqual(1, phases["executemany"].hits)
            self.assertGreater(phases["execute"].elapsed_ns, 0)
            self.assertGreaterEqual(phases["executemany"].elapsed_ns, 0)

    def test_standalone_profiler_can_be_cleared(self) -> None:
        profiler = Profiler()
        profiler.record("execute", "SELECT 1", lambda: 1)
        self.assertEqual(1, len(profiler.steps))
        self.assertEqual(1, profiler.snapshot().phases[0].hits)
        profiler.clear()
        self.assertEqual((), profiler.steps)
        self.assertEqual((), profiler.snapshot().phases)


class NativeInterceptionTests(unittest.TestCase):
    def test_recording_rewrite_and_metrics(self) -> None:
        from dbsqllikemem.engine.interception import (
            EventKind,
            RecordingInterceptor,
        )

        history = RecordingInterceptor()

        def rewrite(event):
            if event.kind is EventKind.COMMAND_EXECUTING and event.sql == "SELECT ?":
                event.command.parameters = (42,)

        with NativeDatabase() as database:
            with database.session(
                interceptors=(rewrite, history), performance_metrics=True
            ) as connection:
                self.assertEqual(
                    connection.execute("SELECT ?", (1,)).fetchall(), [(42,)]
                )
                executed = next(
                    event for event in history.events if event.kind is EventKind.COMMAND_EXECUTED
                )
                self.assertEqual(executed.sql, "SELECT ?")
                self.assertIsNotNone(executed.elapsed_ms)
                self.assertIsNotNone(executed.performance_metrics)
                self.assertIsNotNone(executed.performance_metrics_delta)

    def test_fault_injection_and_transaction_events(self) -> None:
        from dbsqllikemem.engine.interception import (
            EventKind,
            FaultInjectionInterceptor,
            RecordingInterceptor,
        )

        with NativeDatabase() as database:
            history = RecordingInterceptor()
            with database.connect(interceptors=(history,)) as connection:
                connection.begin()
                connection.commit()
            self.assertIn(EventKind.TRANSACTION_STARTED, [event.kind for event in history.events])
            with database.connect(
                interceptors=(
                    FaultInjectionInterceptor(
                        lambda event: event.kind is EventKind.COMMAND_EXECUTING
                    ),
                )
            ) as connection:
                with self.assertRaises(OperationalError):
                    connection.execute("SELECT 1")

    def test_native_catalog_fixture_adapter(self) -> None:
        try:
            from dbsqllikemem.catalog_generator import apply_catalog_object, load_catalog_fixture
        except Exception as error:  # pragma: no cover - optional explorer package
            self.skipTest(f"catalog generator dependencies are not available: {error}")
        database = load_catalog_fixture(
            "postgresql",
            "17",
            ("public",),
            ("CREATE TABLE public.items (id INT PRIMARY KEY, name TEXT)",),
            (),
            engine="native",
        )
        with database.session() as connection:
            connection.execute("INSERT INTO public.items (id, name) VALUES (1, 'a')")
            self.assertEqual(
                connection.execute("SELECT * FROM public.items").fetchall(),
                [(1, "a")],
            )
        with NativeDatabase("postgresql") as target:
            with target.session() as connection:
                apply_catalog_object(
                    connection,
                    "postgresql",
                    ("public",),
                    ("CREATE TABLE public.orders (id INT PRIMARY KEY)",),
                    (),
                )
                connection.execute("INSERT INTO public.orders (id) VALUES (1)")
                self.assertEqual(
                    connection.execute("SELECT * FROM public.orders").fetchall(), [(1,)]
                )

    def test_native_sqlalchemy_adapter(self) -> None:
        try:
            from sqlalchemy import text
            from dbsqllikemem.engine.integrations import sqlalchemy_engine
        except Exception as error:  # pragma: no cover - optional dependency
            self.skipTest(f"SQLAlchemy is not installed: {error}")
        with NativeDatabase() as database:
            with database.session() as connection:
                connection.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")
            with sqlalchemy_engine(database) as engine:
                with engine.begin() as connection:
                    connection.execute(text("INSERT INTO items VALUES (1, 'a')"))
                with engine.connect() as connection:
                    self.assertEqual(
                        connection.execute(text("SELECT name FROM items")).fetchall(),
                        [("a",)],
                    )

    def test_native_cli_query_and_generator(self) -> None:
        from contextlib import closing, redirect_stdout
        from io import StringIO
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        import sqlite3
        from dbsqllikemem.cli import main
        from dbsqllikemem.generator import generate_fixture

        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(0, main(["query", "SELECT 1 AS value", "--engine", "native"]))
        self.assertEqual([[1]], json.loads(output.getvalue())["rows"])

        with TemporaryDirectory() as directory:
            path = Path(directory) / "source.sqlite"
            with closing(sqlite3.connect(path)) as origin, origin:
                origin.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
                origin.execute("INSERT INTO items VALUES (1, 'a')")
            source = generate_fixture(path, include_rows=True, engine="native")
            module = {}
            exec(compile(source, "<native fixture>", "exec"), module)
            with module["create_database"]() as database:
                with database.session() as connection:
                    self.assertEqual(
                        connection.execute("SELECT name FROM items").fetchall(),
                        [("a",)],
                    )


class CompatibilityConformanceTests(unittest.TestCase):
    def test_native_compatibility_module(self) -> None:
        from dbsqllikemem import native

        self.assertIs(native.Database, NativeDatabase)
        self.assertTrue(hasattr(native, "connect"))
        self.assertTrue(hasattr(native, "ProcedureDef"))

    def test_public_database_engine_switch(self) -> None:
        try:
            from dbsqllikemem import Database
        except Exception as error:  # pragma: no cover - depends on optional install
            self.skipTest(f"legacy package dependencies are not available: {error}")

        with Database("sqlite", engine="native") as database:
            self.assertIsInstance(database, NativeDatabase)
            with database.session() as connection:
                connection.execute("CREATE TABLE t (id INT PRIMARY KEY)")
                connection.execute("INSERT INTO t VALUES (1)")
                self.assertEqual(connection.execute("SELECT id FROM t").fetchall(), [(1,)])

    def test_dbapi_surface(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(10))")
            cursor = connection.executemany(
                "INSERT INTO t VALUES (?, ?)", [(1, "a"), (2, "b")]
            )
            self.assertEqual(cursor.rowcount, 2)
            self.assertEqual(
                connection.execute("SELECT name FROM t ORDER BY id").fetchall(),
                [("a",), ("b",)],
            )


if __name__ == "__main__":
    unittest.main()
