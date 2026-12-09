"""DML scenarios ported from the C# provider suites."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class DmlScenarioTests(unittest.TestCase):
    def test_postgresql_update_delete_returning(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE dml_t (id INT PRIMARY KEY, v INT)")
            connection.execute("INSERT INTO dml_t VALUES (1, 10), (2, 20)")
            self.assertEqual(
                connection.execute(
                    "UPDATE dml_t SET v = 11 WHERE id = 1 RETURNING id, v"
                ).fetchall(),
                [(1, 11)],
            )
            self.assertEqual(
                connection.execute(
                    "DELETE FROM dml_t WHERE id = 2 RETURNING id"
                ).fetchall(),
                [(2,)],
            )
            self.assertEqual(
                connection.execute("SELECT * FROM dml_t").fetchall(), [(1, 11)]
            )

    def test_sqlite_insert_or_replace_and_ignore(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute("CREATE TABLE sqlite_dml (id INT PRIMARY KEY, v INT)")
            connection.execute("INSERT INTO sqlite_dml VALUES (1, 10), (2, 20)")
            connection.execute("INSERT OR REPLACE INTO sqlite_dml VALUES (1, 11)")
            connection.execute("INSERT OR IGNORE INTO sqlite_dml VALUES (1, 12)")
            connection.execute("INSERT OR IGNORE INTO sqlite_dml VALUES (3, 30)")
            self.assertEqual(
                connection.execute(
                    "SELECT id, v FROM sqlite_dml ORDER BY id"
                ).fetchall(),
                [(1, 11), (2, 20), (3, 30)],
            )
            self.assertEqual(
                connection.execute(
                    "UPDATE sqlite_dml SET v = 13 WHERE id = 1 RETURNING id, v"
                ).fetchall(),
                [(1, 13)],
            )
            self.assertEqual(
                connection.execute(
                    "DELETE FROM sqlite_dml WHERE id = 2 RETURNING id"
                ).fetchall(),
                [(2,)],
            )

    def test_sqlserver_output_insert_update_delete(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE output_t (id INT PRIMARY KEY, v INT)")
            self.assertEqual(
                connection.execute(
                    "INSERT INTO output_t OUTPUT inserted.id, inserted.v "
                    "VALUES (1, 10)"
                ).fetchall(),
                [(1, 10)],
            )
            self.assertEqual(
                connection.execute(
                    "UPDATE output_t SET v = 11 "
                    "OUTPUT deleted.v, inserted.v WHERE id = 1"
                ).fetchall(),
                [(10, 11)],
            )
            self.assertEqual(
                connection.execute(
                    "DELETE FROM output_t OUTPUT deleted.id, deleted.v "
                    "WHERE id = 1"
                ).fetchall(),
                [(1, 11)],
            )

    def test_oracle_merge_update_delete_where(self) -> None:
        with NativeDatabase("oracle") as database, database.session() as connection:
            connection.execute("CREATE TABLE merge_oracle (id INT PRIMARY KEY, v INT)")
            connection.execute(
                "INSERT INTO merge_oracle VALUES (1, 10), (2, 20)"
            )
            connection.execute(
                "MERGE INTO merge_oracle target USING "
                "(SELECT 1 id, 11 v FROM dual) src ON (target.id = src.id) "
                "WHEN MATCHED THEN UPDATE SET v = src.v DELETE WHERE src.v = 11"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, v FROM merge_oracle ORDER BY id"
                ).fetchall(),
                [(2, 20)],
            )

    def test_sqlserver_output_edge_cases(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE output_edge (id INT PRIMARY KEY, v INT)")
            self.assertEqual(
                connection.execute(
                    "INSERT INTO output_edge "
                    "OUTPUT inserted.id AS new_id, inserted.v "
                    "VALUES (1, 10), (2, 20)"
                ).fetchall(),
                [(1, 10), (2, 20)],
            )
            self.assertEqual(
                connection.execute(
                    "UPDATE output_edge SET v = v + 1 "
                    "OUTPUT inserted.* WHERE id = 1"
                ).fetchall(),
                [(1, 11)],
            )
            self.assertEqual(
                connection.execute(
                    "DELETE FROM output_edge OUTPUT deleted.* WHERE id = 2"
                ).fetchall(),
                [(2, 20)],
            )

    def test_mysql_multi_row_upsert(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE mysql_dml (id INT PRIMARY KEY, v INT)")
            connection.execute("INSERT INTO mysql_dml VALUES (1, 10), (2, 20)")
            connection.execute(
                "INSERT INTO mysql_dml VALUES (1, 11), (2, 21) "
                "ON DUPLICATE KEY UPDATE v = VALUES(v)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, v FROM mysql_dml ORDER BY id"
                ).fetchall(),
                [(1, 11), (2, 21)],
            )

    def test_sqlserver_merge_by_source_and_target(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE merge_dml (id INT PRIMARY KEY, v INT)")
            connection.execute(
                "INSERT INTO merge_dml VALUES (1, 10), (2, 20)"
            )
            connection.execute(
                "MERGE merge_dml AS target USING "
                "(SELECT 2 AS id, 21 AS v UNION ALL SELECT 9, 90) AS src "
                "ON target.id = src.id "
                "WHEN MATCHED THEN UPDATE SET v = src.v "
                "WHEN NOT MATCHED BY TARGET THEN "
                "INSERT (id, v) VALUES (src.id, src.v) "
                "WHEN NOT MATCHED BY SOURCE THEN DELETE"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, v FROM merge_dml ORDER BY id"
                ).fetchall(),
                [(2, 21), (9, 90)],
            )

    def test_update_join_derived_select(self) -> None:
        postgres_sql = (
            "UPDATE u SET u.total = s.total FROM users u "
            "JOIN (SELECT userid, SUM(amount) AS total FROM orders "
            "GROUP BY userid) s ON s.userid = u.id "
            "WHERE u.tenantid = 10"
        )
        mysql_sql = (
            "UPDATE users u JOIN (SELECT userid, SUM(amount) AS total "
            "FROM orders GROUP BY userid) s ON s.userid = u.id "
            "SET u.total = s.total WHERE u.tenantid = 10"
        )
        cases = (
            ("postgresql", postgres_sql),
            ("sqlserver", postgres_sql),
            ("sqlazure", postgres_sql),
            ("mysql", mysql_sql),
            ("mariadb", mysql_sql),
        )
        for provider, sql in cases:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE users "
                        "(id INT PRIMARY KEY, tenantid INT, total INT)"
                    )
                    connection.execute(
                        "CREATE TABLE orders (userid INT, amount INT)"
                    )
                    connection.execute(
                        "INSERT INTO users VALUES (1, 10, NULL), "
                        "(2, 10, NULL), (3, 20, NULL)"
                    )
                    connection.execute(
                        "INSERT INTO orders VALUES (1, 10), (1, 5), (2, 7)"
                    )
                    cursor = connection.execute(sql)
                    self.assertEqual(cursor.rowcount, 2)
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, total FROM users ORDER BY id"
                        ).fetchall(),
                        [(1, 15), (2, 7), (3, None)],
                    )

    def test_delete_join_derived_select(self) -> None:
        postgres_sql = (
            "DELETE FROM users u USING "
            "(SELECT id FROM users WHERE tenantid = 10) s "
            "WHERE s.id = u.id"
        )
        join_sql = (
            "DELETE u FROM users u JOIN "
            "(SELECT id FROM users WHERE tenantid = 10) s "
            "ON s.id = u.id"
        )
        cases = (
            ("postgresql", postgres_sql),
            ("sqlserver", join_sql),
            ("sqlazure", join_sql),
            ("mysql", join_sql),
            ("mariadb", join_sql),
        )
        for provider, sql in cases:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE users "
                        "(id INT PRIMARY KEY, tenantid INT, total INT)"
                    )
                    connection.execute(
                        "INSERT INTO users VALUES "
                        "(1, 10, NULL), (2, 10, NULL), (3, 20, NULL)"
                    )
                    cursor = connection.execute(sql)
                    self.assertEqual(cursor.rowcount, 2)
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM users"
                        ).fetchall(),
                        [(3,)],
                    )

    def test_postgres_on_conflict_targets_and_predicates(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE conflict_t ("
                "id INT PRIMARY KEY, v INT, "
                "CONSTRAINT uq_conflict_v UNIQUE (v))"
            )
            connection.execute("INSERT INTO conflict_t VALUES (1, 10)")
            self.assertEqual(
                connection.execute(
                    "INSERT INTO conflict_t VALUES (2, 10) "
                    "ON CONFLICT ON CONSTRAINT uq_conflict_v "
                    "DO UPDATE SET v = EXCLUDED.v + 1"
                ).rowcount,
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, v FROM conflict_t"
                ).fetchall(),
                [(1, 11)],
            )
            self.assertEqual(
                connection.execute(
                    "INSERT INTO conflict_t VALUES (3, 11) "
                    "ON CONFLICT (v) WHERE v > 5 "
                    "DO UPDATE SET v = EXCLUDED.v + 10 WHERE conflict_t.v < 100"
                ).rowcount,
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, v FROM conflict_t"
                ).fetchall(),
                [(1, 21)],
            )
            self.assertEqual(
                connection.execute(
                    "INSERT INTO conflict_t VALUES (4, 21) "
                    "ON CONFLICT (v) WHERE v > 5 DO NOTHING"
                ).rowcount,
                0,
            )
            self.assertEqual(
                connection.execute(
                    "INSERT INTO conflict_t VALUES (5, 21) "
                    "ON CONFLICT (v) DO UPDATE SET v = 99 "
                    "WHERE conflict_t.v > 100"
                ).rowcount,
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, v FROM conflict_t"
                ).fetchall(),
                [(1, 21)],
            )

    def test_mysql_upsert_affected_rows(self) -> None:
        for provider in ("mysql", "mariadb"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE upsert_t (id INT PRIMARY KEY, v INT)"
                    )
                    self.assertEqual(
                        connection.execute(
                            "INSERT INTO upsert_t VALUES (1, 10)"
                        ).rowcount,
                        1,
                    )
                    self.assertEqual(
                        connection.execute(
                            "INSERT INTO upsert_t VALUES (1, 20) "
                            "ON DUPLICATE KEY UPDATE v = 20"
                        ).rowcount,
                        2,
                    )
                    self.assertEqual(
                        connection.execute(
                            "INSERT INTO upsert_t VALUES (1, 20) "
                            "ON DUPLICATE KEY UPDATE v = 20"
                        ).rowcount,
                        0,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, v FROM upsert_t"
                        ).fetchall(),
                        [(1, 20)],
                    )

    def test_alter_add_backfill_and_validation(self) -> None:
        from dbsqllikemem.engine import ProgrammingError

        providers = (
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
        for provider in providers:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE alter_backfill (id INT)")
                    connection.execute(
                        "INSERT INTO alter_backfill VALUES (1), (2)"
                    )
                    connection.execute(
                        "ALTER TABLE alter_backfill "
                        "ADD COLUMN v INT DEFAULT 7"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, v FROM alter_backfill ORDER BY id"
                        ).fetchall(),
                        [(1, 7), (2, 7)],
                    )
                    connection.execute(
                        "ALTER TABLE alter_backfill "
                        "ADD COLUMN note VARCHAR(20)"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT note FROM alter_backfill ORDER BY id"
                        ).fetchall(),
                        [(None,), (None,)],
                    )
                    with self.assertRaises(ProgrammingError):
                        connection.execute(
                            "ALTER TABLE alter_backfill "
                            "ADD COLUMN bad INT NOT NULL DEFAULT NULL"
                        )
                    with self.assertRaises(ProgrammingError):
                        connection.execute(
                            "ALTER TABLE alter_backfill ADD COLUMN id INT"
                        )

    def test_alter_add_preserves_type_metadata(self) -> None:
        for provider in ("sqlite", "mysql", "postgresql", "sqlserver", "oracle", "db2"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE alter_meta (id INT)")
                    connection.execute(
                        "ALTER TABLE alter_meta ADD COLUMN data VARBINARY(16)"
                    )
                    connection.execute(
                        "ALTER TABLE alter_meta ADD COLUMN amount DECIMAL(12, 4)"
                    )
                    table = database.database.get_schema().get_table("alter_meta")
                    data = table.get_column("data")
                    amount = table.get_column("amount")
                    self.assertEqual(data.size, 16)
                    self.assertEqual(amount.decimal_places, 4)


if __name__ == "__main__":
    unittest.main()
