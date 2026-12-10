"""Core DDL/DML/query scenarios derived from the C# provider suites."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import (
    CheckConstraintError,
    DuplicateKeyError,
    ForeignKeyViolationError,
    NativeDatabase,
    NullViolationError,
    UnsupportedFeatureError,
)


class CoreFeatureTests(unittest.TestCase):
    def test_constraint_violations(self) -> None:
        for provider in ("sqlite", "mysql", "mariadb", "postgresql"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
                    connection.execute(
                        "CREATE TABLE child ("
                        "id INT PRIMARY KEY, "
                        "name VARCHAR(10) NOT NULL, "
                        "parent_id INT REFERENCES parent(id), "
                        "amount INT CHECK (amount >= 0), "
                        "UNIQUE (name))"
                    )
                    connection.execute("INSERT INTO parent VALUES (1)")
                    connection.execute(
                        "INSERT INTO child VALUES (1, 'a', 1, 10)"
                    )
                    with self.assertRaises(DuplicateKeyError):
                        connection.execute(
                            "INSERT INTO child VALUES (1, 'b', 1, 10)"
                        )
                    with self.assertRaises(DuplicateKeyError):
                        connection.execute(
                            "INSERT INTO child VALUES (2, 'a', 1, 10)"
                        )
                    with self.assertRaises(NullViolationError):
                        connection.execute(
                            "INSERT INTO child VALUES (3, NULL, 1, 10)"
                        )
                    with self.assertRaises(ForeignKeyViolationError):
                        connection.execute(
                            "INSERT INTO child VALUES (4, 'd', 99, 10)"
                        )
                    with self.assertRaises(CheckConstraintError):
                        connection.execute(
                            "INSERT INTO child VALUES (5, 'e', 1, -1)"
                        )

    def test_join_matrix(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute("CREATE TABLE left_t (id INT, name TEXT)")
            connection.execute("CREATE TABLE right_t (id INT, value INT)")
            connection.execute(
                "INSERT INTO left_t VALUES (1, 'a'), (2, 'b'), (3, 'c')"
            )
            connection.execute(
                "INSERT INTO right_t VALUES (2, 20), (3, 30), (4, 40)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT l.id, r.value FROM left_t l "
                    "INNER JOIN right_t r ON l.id = r.id ORDER BY l.id"
                ).fetchall(),
                [(2, 20), (3, 30)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT l.id, r.value FROM left_t l "
                    "LEFT JOIN right_t r ON l.id = r.id ORDER BY l.id"
                ).fetchall(),
                [(1, None), (2, 20), (3, 30)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT l.id, r.value FROM left_t l "
                    "RIGHT JOIN right_t r ON l.id = r.id ORDER BY r.id"
                ).fetchall(),
                [(2, 20), (3, 30), (None, 40)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT l.id, r.id FROM left_t l "
                    "FULL JOIN right_t r ON l.id = r.id "
                    "ORDER BY COALESCE(l.id, r.id)"
                ).fetchall(),
                [(1, None), (2, 2), (3, 3), (None, 4)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM left_t CROSS JOIN right_t"
                ).fetchone(),
                (9,),
            )

    def test_grouping_set_operations_and_subqueries(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute("CREATE TABLE values_t (grp TEXT, amount INT)")
            connection.execute(
                "INSERT INTO values_t VALUES "
                "('a', 1), ('a', 2), ('b', 3), ('b', 4), ('c', 5)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT grp, SUM(amount) FROM values_t "
                    "GROUP BY grp HAVING SUM(amount) > 3 ORDER BY grp"
                ).fetchall(),
                [("b", 7), ("c", 5)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT DISTINCT grp FROM values_t ORDER BY grp"
                ).fetchall(),
                [("a",), ("b",), ("c",)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT amount FROM values_t WHERE amount < 3 "
                    "UNION SELECT amount FROM values_t WHERE amount > 3 "
                    "ORDER BY amount"
                ).fetchall(),
                [(1,), (2,), (4,), (5,)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT amount FROM values_t "
                    "INTERSECT SELECT amount FROM values_t WHERE amount <= 2 "
                    "ORDER BY amount"
                ).fetchall(),
                [(1,), (2,)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT amount FROM values_t "
                    "EXCEPT SELECT amount FROM values_t WHERE amount <= 3 "
                    "ORDER BY amount"
                ).fetchall(),
                [(4,), (5,)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT grp FROM values_t v WHERE amount = "
                    "(SELECT MAX(amount) FROM values_t WHERE grp = v.grp) "
                    "ORDER BY grp"
                ).fetchall(),
                [("a",), ("b",), ("c",)],
            )

    def test_window_frames(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE series_t (id INT, v INT)")
            connection.execute(
                "INSERT INTO series_t VALUES (1, 10), (2, 20), (3, 30), (4, 40)"
            )
            rows = connection.execute(
                "SELECT id, "
                "SUM(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), "
                "ROW_NUMBER() OVER (ORDER BY id DESC), "
                "LAG(v) OVER (ORDER BY id) "
                "FROM series_t ORDER BY id"
            ).fetchall()
            self.assertEqual(
                rows,
                [
                    (1, 10, 4, None),
                    (2, 30, 3, 10),
                    (3, 50, 2, 20),
                    (4, 70, 1, 30),
                ],
            )

    def test_views_and_ddl_alter(self) -> None:
        for provider in ("sqlite", "mysql", "mariadb", "postgresql", "sqlserver", "oracle", "db2"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE ddl_t (id INT PRIMARY KEY)")
                    connection.execute("ALTER TABLE ddl_t ADD COLUMN name VARCHAR(20)")
                    connection.execute(
                        "INSERT INTO ddl_t (id, name) VALUES (1, 'a')"
                    )
                    connection.execute(
                        "CREATE INDEX ix_ddl_t_name ON ddl_t(name)"
                    )
                    connection.execute(
                        "CREATE VIEW ddl_view AS SELECT id, name FROM ddl_t"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, name FROM ddl_view"
                        ).fetchall(),
                        [(1, "a")],
                    )
                    connection.execute("DROP VIEW ddl_view")
                    connection.execute("DROP INDEX ix_ddl_t_name")
                    self.assertIsNotNone(
                        database.database.get_schema().try_get_table("ddl_t")
                    )

    def test_update_from_delete_using_and_insert_select(self) -> None:
        for provider in ("sqlite", "mysql", "mariadb", "postgresql", "sqlserver", "oracle", "db2"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE target_t (id INT PRIMARY KEY, v INT)")
                    connection.execute("CREATE TABLE source_t (id INT PRIMARY KEY, v INT)")
                    connection.execute(
                        "INSERT INTO target_t VALUES (1, 10), (2, 20)"
                    )
                    connection.execute(
                        "INSERT INTO source_t VALUES (1, 30), (3, 40)"
                    )
                    if provider in {"mysql", "mariadb"}:
                        with self.assertRaises(UnsupportedFeatureError):
                            connection.execute(
                                "UPDATE target_t SET v = source_t.v "
                                "FROM source_t WHERE target_t.id = source_t.id"
                            )
                        self.assertEqual(
                            connection.execute(
                                "SELECT v FROM target_t WHERE id = 1"
                            ).fetchone(),
                            (10,),
                        )
                    else:
                        self.assertEqual(
                            connection.execute(
                                "UPDATE target_t SET v = source_t.v "
                                "FROM source_t WHERE target_t.id = source_t.id"
                            ).rowcount,
                            1,
                        )
                        self.assertEqual(
                            connection.execute(
                                "SELECT v FROM target_t WHERE id = 1"
                            ).fetchone(),
                            (30,),
                        )
                    self.assertEqual(
                        connection.execute(
                            "INSERT INTO target_t (id, v) "
                            "SELECT id, v FROM source_t "
                            "WHERE id NOT IN (SELECT id FROM target_t)"
                        ).rowcount,
                        1,
                    )
                    self.assertEqual(
                        connection.execute(
                            "DELETE FROM target_t USING source_t "
                            "WHERE target_t.id = source_t.id"
                        ).rowcount,
                        2,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM target_t ORDER BY id"
                        ).fetchall(),
                        [(2,)],
                    )

    def test_null_ordering_distinct_and_conditional_aggregates(self) -> None:
        for provider in ("sqlite", "postgresql", "oracle", "db2", "firebird"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE null_t (id INT, v INT)")
                    connection.execute(
                        "INSERT INTO null_t VALUES (1, 2), (2, NULL), (3, 1)"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM null_t ORDER BY v NULLS FIRST"
                        ).fetchall(),
                        [(2,), (3,), (1,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM null_t ORDER BY v NULLS LAST"
                        ).fetchall(),
                        [(3,), (1,), (2,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT DISTINCT v FROM null_t ORDER BY v"
                        ).fetchall(),
                        [(None,), (1,), (2,)],
                    )
        for provider in (
            "sqlite",
            "mysql",
            "mariadb",
            "sqlserver",
            "sqlazure",
            "postgresql",
            "oracle",
            "db2",
            "firebird",
        ):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE agg_null_t (v INT)")
                    connection.execute(
                        "INSERT INTO agg_null_t VALUES (1), (2), (NULL), (2)"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT COUNT(DISTINCT v), "
                            "SUM(CASE WHEN v IS NULL THEN 1 ELSE 0 END) "
                            "FROM agg_null_t"
                        ).fetchone(),
                        (2, 1),
                    )

    def test_cte_with_insert_update_delete(self) -> None:
        for provider in ("sqlite", "postgresql", "mysql"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE cte_dml (id INT, v INT)")
                    connection.execute(
                        "INSERT INTO cte_dml VALUES (1, 10), (2, 20)"
                    )
                    connection.execute(
                        "WITH c AS (SELECT 3 AS id, 30 AS v) "
                        "INSERT INTO cte_dml (id, v) SELECT id, v FROM c"
                    )
                    connection.execute(
                        "WITH c AS (SELECT 1 AS id) "
                        "UPDATE cte_dml SET v = v + 1 "
                        "WHERE id IN (SELECT id FROM c)"
                    )
                    connection.execute(
                        "WITH c AS (SELECT 1 AS id) "
                        "DELETE FROM cte_dml WHERE id IN (SELECT id FROM c)"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, v FROM cte_dml ORDER BY id"
                        ).fetchall(),
                        [(2, 20), (3, 30)],
                    )

    def test_aggregate_filter(self) -> None:
        for provider in ("sqlite", "postgresql"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE filter_t (grp INT, v INT)")
                    connection.execute(
                        "INSERT INTO filter_t VALUES (1, 10), (1, 20), (2, 30)"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT grp, SUM(v) FILTER (WHERE v > 10) "
                            "FROM filter_t GROUP BY grp ORDER BY grp"
                        ).fetchall(),
                        [(1, 20), (2, 30)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT COUNT(*) FILTER (WHERE v > 15) "
                            "FROM filter_t"
                        ).fetchone(),
                        (2,),
                    )

    def test_group_by_ordinal(self) -> None:
        for provider in ("sqlite", "mysql", "mariadb", "postgresql"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE group_ordinal (id INT, v INT)")
                    connection.execute(
                        "INSERT INTO group_ordinal VALUES "
                        "(1, 10), (2, 10), (3, 20)"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT v, COUNT(*) FROM group_ordinal "
                            "GROUP BY 1 ORDER BY 1"
                        ).fetchall(),
                        [(10, 2), (20, 1)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT COUNT(*), v FROM group_ordinal "
                            "GROUP BY 2 ORDER BY 2"
                        ).fetchall(),
                        [(2, 10), (1, 20)],
                    )

    def test_rollup_and_grouping_sets(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE rollup_t (grp INT, v INT)")
            connection.execute(
                "INSERT INTO rollup_t VALUES (1, 10), (1, 20), (2, 30)"
            )
            expected = [(1, 30, 0), (2, 30, 0), (None, 60, 1)]
            self.assertEqual(
                connection.execute(
                    "SELECT grp, SUM(v), GROUPING(grp) FROM rollup_t "
                    "GROUP BY ROLLUP(grp) ORDER BY grp NULLS LAST"
                ).fetchall(),
                expected,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT grp, SUM(v), GROUPING(grp) FROM rollup_t "
                    "GROUP BY GROUPING SETS ((grp), ()) "
                    "ORDER BY grp NULLS LAST"
                ).fetchall(),
                expected,
            )

    def test_quantified_subquery_predicates(self) -> None:
        providers = ("mysql", "postgresql", "sqlserver")
        for provider in providers:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE exists_users (id INT, name VARCHAR(20))"
                    )
                    connection.execute(
                        "CREATE TABLE exists_orders "
                        "(id INT, userid INT, amount DECIMAL(10, 2))"
                    )
                    connection.execute(
                        "INSERT INTO exists_users VALUES "
                        "(1, 'Ana'), (2, 'Bob'), (3, 'Cid')"
                    )
                    connection.execute(
                        "INSERT INTO exists_orders VALUES "
                        "(10, 2, 50), (11, 3, 60)"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE EXISTS "
                            "(SELECT 1 FROM exists_orders o WHERE o.userid = u.id) "
                            "ORDER BY u.id"
                        ).fetchall(),
                        [(2,), (3,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE NOT EXISTS "
                            "(SELECT 1 FROM exists_orders o WHERE o.userid = u.id) "
                            "ORDER BY u.id"
                        ).fetchall(),
                        [(1,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u LEFT JOIN "
                            "exists_orders o ON o.userid = u.id "
                            "WHERE o.userid IS NULL ORDER BY u.id"
                        ).fetchall(),
                        [(1,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE u.id = ANY "
                            "(SELECT o.userid FROM exists_orders o) "
                            "ORDER BY u.id"
                        ).fetchall(),
                        [(2,), (3,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE u.id = SOME "
                            "((SELECT o.userid FROM exists_orders o)) "
                            "ORDER BY u.id"
                        ).fetchall(),
                        [(2,), (3,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE u.id < ALL "
                            "(SELECT o.userid FROM exists_orders o) "
                            "ORDER BY u.id"
                        ).fetchall(),
                        [(1,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE u.id = ANY "
                            "((SELECT o.userid FROM exists_orders o)) "
                            "ORDER BY u.id"
                        ).fetchall(),
                        [(2,), (3,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE u.id NOT IN "
                            "(2, NULL) ORDER BY u.id"
                        ).fetchall(),
                        [],
                    )
                    connection.execute(
                        "UPDATE exists_orders SET userid = NULL WHERE id = 10"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE u.id = ANY "
                            "(SELECT o.userid FROM exists_orders o) "
                            "ORDER BY u.id"
                        ).fetchall(),
                        [(3,)],
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE u.id < ALL "
                            "(SELECT o.userid FROM exists_orders o) "
                            "ORDER BY u.id"
                        ).fetchall(),
                        [],
                    )
                    connection.execute("DELETE FROM exists_orders")
                    self.assertEqual(
                        connection.execute(
                            "SELECT u.id FROM exists_users u WHERE u.id > ALL "
                            "(SELECT o.userid FROM exists_orders o) "
                            "ORDER BY u.id"
                        ).fetchall(),
                        [(1,), (2,), (3,)],
                    )

    def test_case_and_null_expressions(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT CASE WHEN 1 = 1 THEN 'yes' ELSE 'no' END, "
                    "COALESCE(NULL, NULL, 3), "
                    "NULLIF(4, 4), "
                    "CASE 2 WHEN 1 THEN 'one' WHEN 2 THEN 'two' END"
                ).fetchone(),
                ("yes", 3, None, "two"),
            )

    def test_identity_and_defaults(self) -> None:
        cases = {
            "sqlite": "CREATE TABLE ident_t (id INTEGER PRIMARY KEY, v INT DEFAULT 7)",
            "mysql": "CREATE TABLE ident_t (id INT AUTO_INCREMENT PRIMARY KEY, v INT DEFAULT 7)",
            "sqlserver": "CREATE TABLE ident_t (id INT IDENTITY PRIMARY KEY, v INT DEFAULT 7)",
            "postgresql": "CREATE TABLE ident_t (id SERIAL PRIMARY KEY, v INT DEFAULT 7)",
        }
        for provider, ddl in cases.items():
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(ddl)
                    connection.execute("INSERT INTO ident_t (v) VALUES (DEFAULT)")
                    connection.execute("INSERT INTO ident_t (v) VALUES (8)")
                    rows = connection.execute(
                        "SELECT id, v FROM ident_t ORDER BY id"
                    ).fetchall()
                    self.assertEqual([row[0] for row in rows], [1, 2])
                    self.assertEqual(rows[0][1], 7)


if __name__ == "__main__":
    unittest.main()
