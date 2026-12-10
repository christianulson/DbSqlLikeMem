"""DDL and window-function scenarios ported from the C# provider suites."""

from __future__ import annotations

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
)


class DdlScenarioTests(unittest.TestCase):
    def test_unique_index_create_and_drop(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE index_t (id INT, v INT)")
                    connection.execute(
                        "CREATE UNIQUE INDEX ux_index_t ON index_t(id)"
                    )
                    table = database.database.get_schema().get_table("index_t")
                    index = table.try_get_index("ux_index_t")
                    self.assertIsNotNone(index)
                    self.assertTrue(index.unique)
                    drop = (
                        "DROP INDEX ux_index_t ON index_t"
                        if provider in {"sqlserver", "sqlazure", "mysql", "mariadb"}
                        else "DROP INDEX ux_index_t"
                    )
                    connection.execute(drop)
                    self.assertIsNone(table.try_get_index("ux_index_t"))

    def test_create_or_replace_view(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE view_t (id INT, v INT)")
                    connection.execute(
                        "CREATE VIEW view_one AS SELECT id FROM view_t"
                    )
                    connection.execute(
                        "CREATE OR REPLACE VIEW view_one AS SELECT id, v FROM view_t"
                    )
                    connection.execute("INSERT INTO view_t VALUES (1, 10)")
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, v FROM view_one"
                        ).fetchall(),
                        [(1, 10)],
                    )

    def test_rename_column_and_table(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE rename_t (id INT, v INT)")
                    connection.execute("INSERT INTO rename_t VALUES (1, 10)")
                    connection.execute(
                        "ALTER TABLE rename_t RENAME COLUMN v TO value"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, value FROM rename_t"
                        ).fetchall(),
                        [(1, 10)],
                    )
                    connection.execute("ALTER TABLE rename_t RENAME TO renamed_t")
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, value FROM renamed_t"
                        ).fetchall(),
                        [(1, 10)],
                    )

    def test_truncate_table(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE truncate_t (id INT, v INT)")
                    connection.execute(
                        "INSERT INTO truncate_t VALUES (1, 10), (2, 20)"
                    )
                    connection.execute("TRUNCATE TABLE truncate_t")
                    self.assertEqual(
                        connection.execute(
                            "SELECT COUNT(*) FROM truncate_t"
                        ).fetchone(),
                        (0,),
                    )

    def test_idempotent_create_drop_and_constraints(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE IF NOT EXISTS idem_t (id INT, v INT)"
                    )
                    connection.execute(
                        "CREATE TABLE IF NOT EXISTS idem_t (id INT, v INT)"
                    )
                    connection.execute(
                        "ALTER TABLE idem_t ADD CONSTRAINT uq_idem UNIQUE (id)"
                    )
                    connection.execute(
                        "ALTER TABLE idem_t ADD COLUMN extra INT"
                    )
                    connection.execute(
                        "ALTER TABLE idem_t DROP COLUMN extra"
                    )
                    table = database.database.get_schema().get_table("idem_t")
                    self.assertIsNone(table.try_get_column("extra"))
                    self.assertEqual(
                        tuple(
                            constraint.column_names
                            for constraint in table.unique_constraints
                        ),
                        (("id",),),
                    )
                    connection.execute("DROP TABLE IF EXISTS missing_table")
                    connection.execute("DROP TABLE IF EXISTS idem_t")

    def test_view_column_list(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE view_col_t (id INT, v INT)")
                    connection.execute("INSERT INTO view_col_t VALUES (1, 10)")
                    connection.execute(
                        "CREATE VIEW view_col (a, b) AS "
                        "SELECT id, v FROM view_col_t"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT a, b FROM view_col"
                        ).fetchall(),
                        [(1, 10)],
                    )

    def test_create_table_as_select(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE ctas_source (id INT, v INT)")
                    connection.execute(
                        "INSERT INTO ctas_source VALUES (1, 10), (2, 20)"
                    )
                    connection.execute(
                        "CREATE TABLE ctas_copy AS SELECT id, v FROM ctas_source"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, v FROM ctas_copy ORDER BY id"
                        ).fetchall(),
                        [(1, 10), (2, 20)],
                    )
                    connection.execute(
                        "CREATE TABLE ctas_empty AS SELECT id, v "
                        "FROM ctas_source WHERE 1 = 0"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT COUNT(*) FROM ctas_empty"
                        ).fetchone(),
                        (0,),
                    )

    def test_select_into_creates_table(self) -> None:
        from dbsqllikemem.engine import ProgrammingError

        for provider in ("sqlserver", "sqlazure", "postgresql"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE select_source (id INT, name VARCHAR(20), tenantid INT)"
                    )
                    connection.execute(
                        "INSERT INTO select_source VALUES "
                        "(1, 'A', 10), (2, 'B', 20), (3, 'C', 10)"
                    )
                    cursor = connection.execute(
                        "SELECT id, name INTO select_target FROM select_source "
                        "WHERE tenantid = 10"
                    )
                    self.assertEqual(cursor.rowcount, 2)
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, name FROM select_target ORDER BY id"
                        ).fetchall(),
                        [(1, "A"), (3, "C")],
                    )
                    connection.execute(
                        "SELECT DISTINCT name INTO select_names "
                        "FROM select_source ORDER BY name"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT name FROM select_names ORDER BY name"
                        ).fetchall(),
                        [("A",), ("B",), ("C",)],
                    )
                    with self.assertRaises(ProgrammingError):
                        connection.execute(
                            "SELECT id INTO select_target FROM select_source"
                        )
        for provider in ("sqlite", "mysql", "mariadb", "oracle", "db2", "firebird"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE select_source (id INT)")
                    with self.assertRaises(ProgrammingError):
                        connection.execute(
                            "SELECT id INTO select_target FROM select_source"
                        )

    def test_functional_index_create_and_unique(self) -> None:
        from dbsqllikemem.engine import DuplicateKeyError

        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE documents (id INT PRIMARY KEY, title VARCHAR(50))"
            )
            connection.execute(
                "CREATE INDEX idx_upper_title ON documents ((UPPER(title)))"
            )
            connection.execute(
                "INSERT INTO documents VALUES (1, 'Hello')"
            )
            connection.execute(
                "CREATE UNIQUE INDEX idx_lower_title ON documents ((LOWER(title)))"
            )
            connection.execute(
                "INSERT INTO documents VALUES (2, 'World')"
            )
            with self.assertRaises(DuplicateKeyError):
                connection.execute(
                    "INSERT INTO documents VALUES (3, 'world')"
                )
            connection.execute("DROP INDEX idx_upper_title")
            connection.execute(
                "CREATE INDEX idx_upper_title ON documents ((UPPER(title)))"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, title FROM documents ORDER BY id"
                ).fetchall(),
                [(1, "Hello"), (2, "World")],
            )

    def test_index_include_and_validation(self) -> None:
        from dbsqllikemem.engine import ProgrammingError

        for provider in ("mysql", "sqlserver", "postgresql"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE index_include (a INT, b INT, c INT)"
                    )
                    connection.execute(
                        "CREATE INDEX ix_include ON index_include (a) "
                        "INCLUDE (b, c)"
                    )
                    table = database.database.get_schema().get_table(
                        "index_include"
                    )
                    index = table.try_get_index("ix_include")
                    self.assertIsNotNone(index)
                    self.assertEqual(index.include_columns, ("b", "c"))
                    for sql in (
                        "CREATE INDEX ix_dup ON index_include (a, a)",
                        "CREATE INDEX ix_inc_dup ON index_include (a) "
                        "INCLUDE (b, b)",
                        "CREATE INDEX ix_overlap ON index_include (a) "
                        "INCLUDE (a)",
                        "CREATE INDEX ix_missing ON index_include (zz)",
                        "CREATE INDEX ix_missing_inc ON index_include (a) "
                        "INCLUDE (zz)",
                    ):
                        with self.subTest(sql=sql):
                            with self.assertRaises(ProgrammingError):
                                connection.execute(sql)

    def test_drop_index_ambiguous_requires_table(self) -> None:
        from dbsqllikemem.engine import ProgrammingError

        for provider in ("mysql", "postgresql"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE drop_a (id INT, v INT)")
                    connection.execute("CREATE TABLE drop_b (id INT, v INT)")
                    connection.execute("CREATE INDEX ix_drop_v ON drop_a (v)")
                    connection.execute("CREATE INDEX ix_drop_v ON drop_b (v)")
                    with self.assertRaises(ProgrammingError):
                        connection.execute("DROP INDEX ix_drop_v")
                    connection.execute("DROP INDEX ix_drop_v ON drop_a")
                    connection.execute("DROP INDEX ix_drop_v")
                    connection.execute("DROP INDEX IF EXISTS ix_drop_v")

    def test_window_ranking_functions(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE window_t (id INT, v INT)")
                    connection.execute(
                        "INSERT INTO window_t VALUES (1, 10), (2, 20), (3, 20), (4, 30)"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, "
                            "RANK() OVER (ORDER BY v), "
                            "DENSE_RANK() OVER (ORDER BY v), "
                            "NTILE(2) OVER (ORDER BY id), "
                            "FIRST_VALUE(v) OVER (ORDER BY id) "
                            "FROM window_t ORDER BY id"
                        ).fetchall(),
                        [
                            (1, 1, 1, 1, 10),
                            (2, 2, 2, 1, 10),
                            (3, 2, 2, 2, 10),
                            (4, 4, 3, 2, 10),
                        ],
                    )


if __name__ == "__main__":
    unittest.main()
