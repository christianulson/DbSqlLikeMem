"""Provider parser and execution scenarios ported from the C# dialect suites."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ProgrammingError, TableNotFoundError


class ParserFeatureTests(unittest.TestCase):
    def test_row_limit_syntaxes(self) -> None:
        cases = {
            "sqlserver": [
                ("SELECT TOP 1 1", [(1,)]),
                ("SELECT TOP (2) 1", [(1,)]),
                (
                    "SELECT 1 ORDER BY 1 OFFSET 0 ROWS FETCH NEXT 1 ROWS ONLY",
                    [(1,)],
                ),
            ],
            "firebird": [
                ("SELECT FIRST 1 1 FROM RDB$DATABASE", [(1,)]),
                ("SELECT 1 FROM RDB$DATABASE ROWS 1", [(1,)]),
            ],
            "postgresql": [
                ("SELECT 1 LIMIT 1", [(1,)]),
                ("SELECT 1 LIMIT 1 OFFSET 0", [(1,)]),
            ],
            "mysql": [("SELECT 1 LIMIT 0, 1", [(1,)])],
        }
        for provider, scenarios in cases.items():
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    for sql, expected in scenarios:
                        with self.subTest(sql=sql):
                            self.assertEqual(connection.execute(sql).fetchall(), expected)

    def test_provider_pseudo_tables(self) -> None:
        cases = {
            "oracle": "SELECT 1 FROM dual",
            "firebird": "SELECT 1 FROM RDB$DATABASE",
            "db2": "SELECT 1 FROM SYSIBM.SYSDUMMY1",
        }
        for provider, sql in cases.items():
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    self.assertEqual(connection.execute(sql).fetchall(), [(1,)])

    def test_postgresql_conflict_and_returning(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
            connection.execute(
                "INSERT INTO items VALUES (1, 10) ON CONFLICT (id) DO NOTHING"
            )
            self.assertEqual(
                connection.execute("SELECT v FROM items WHERE id = 1").fetchone(),
                (10,),
            )
            connection.execute(
                "INSERT INTO items VALUES (1, 20) "
                "ON CONFLICT (id) DO UPDATE SET v = 20"
            )
            self.assertEqual(
                connection.execute("SELECT v FROM items WHERE id = 1").fetchone(),
                (20,),
            )
            self.assertEqual(
                connection.execute(
                    "INSERT INTO items VALUES (2, 30) RETURNING id, v"
                ).fetchall(),
                [(2, 30)],
            )

    def test_sqlite_conflict_and_returning(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
            connection.execute(
                "INSERT INTO items VALUES (1, 10) ON CONFLICT (id) DO NOTHING"
            )
            connection.execute(
                "INSERT INTO items VALUES (1, 20) "
                "ON CONFLICT (id) DO UPDATE SET v = 20"
            )
            self.assertEqual(
                connection.execute("SELECT v FROM items").fetchall(), [(20,)]
            )
            self.assertEqual(
                connection.execute(
                    "INSERT INTO items VALUES (2, 30) RETURNING id, v"
                ).fetchall(),
                [(2, 30)],
            )

    def test_mysql_and_mariadb_upsert(self) -> None:
        for provider in ("mysql", "mariadb"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
                    connection.execute(
                        "INSERT INTO items VALUES (1, 10) "
                        "ON DUPLICATE KEY UPDATE v = 10"
                    )
                    connection.execute("REPLACE INTO items VALUES (1, 20)")
                    self.assertEqual(
                        connection.execute("SELECT v FROM items").fetchall(),
                        [(20,)],
                    )

    def test_mariadb_returning(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
            self.assertEqual(
                connection.execute(
                    "INSERT INTO items VALUES (1, 10) RETURNING id, v"
                ).fetchall(),
                [(1, 10)],
            )

    def test_sqlserver_and_oracle_merge(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
            connection.execute(
                "MERGE items AS target USING "
                "(SELECT 1 AS id, 20 AS v) AS src ON target.id = src.id "
                "WHEN MATCHED THEN UPDATE SET v = src.v "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)"
            )
            self.assertEqual(
                connection.execute("SELECT * FROM items").fetchall(), [(1, 20)]
            )
        with NativeDatabase("oracle") as database, database.session() as connection:
            connection.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
            connection.execute("INSERT INTO items VALUES (1, 10)")
            connection.execute(
                "MERGE INTO items target USING "
                "(SELECT 1 id, 20 v FROM dual) src ON (target.id = src.id) "
                "WHEN MATCHED THEN UPDATE SET v = src.v "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)"
            )
            self.assertEqual(
                connection.execute("SELECT * FROM items").fetchall(), [(1, 20)]
            )
        with NativeDatabase("db2") as database, database.session() as connection:
            connection.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT)")
            connection.execute(
                "MERGE INTO items target USING "
                "(SELECT 1 AS id, 20 AS v) src ON target.id = src.id "
                "WHEN MATCHED THEN UPDATE SET v = src.v "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)"
            )
            self.assertEqual(
                connection.execute("SELECT * FROM items").fetchall(), [(1, 20)]
            )

    def test_temporary_tables_and_sequences(self) -> None:
        for provider in ("sqlite", "mysql", "mariadb", "postgresql", "sqlserver", "oracle"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TEMPORARY TABLE temp_items (id INT)")
                    connection.execute("INSERT INTO temp_items VALUES (1)")
                    self.assertEqual(
                        connection.execute("SELECT id FROM temp_items").fetchall(),
                        [(1,)],
                    )
                    connection.execute(
                        "CREATE SEQUENCE seq_items START WITH 3 INCREMENT BY 2"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT NEXT VALUE FOR seq_items"
                        ).fetchone(),
                        (3,),
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT PREVIOUS VALUE FOR seq_items"
                        ).fetchone(),
                        (3,),
                    )

    def test_cte_materialized_hint(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "WITH c AS MATERIALIZED (SELECT 1 AS x) SELECT * FROM c"
                ).fetchall(),
                [(1,)],
            )
            self.assertEqual(
                connection.execute(
                    "WITH c AS NOT MATERIALIZED (SELECT 2 AS x) SELECT * FROM c"
                ).fetchall(),
                [(2,)],
            )
        with NativeDatabase("mysql") as database, database.session() as connection:
            with self.assertRaises(ProgrammingError):
                connection.execute(
                    "WITH c AS MATERIALIZED (SELECT 1) SELECT * FROM c"
                )

    def test_alter_add_not_null_with_null_default_is_rejected(self) -> None:
        for provider in ("sqlite", "mysql", "postgresql", "sqlserver", "oracle"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE alter_t (id INT)")
                    with self.assertRaises(ProgrammingError):
                        connection.execute(
                            "ALTER TABLE alter_t ADD COLUMN value INT "
                            "NOT NULL DEFAULT NULL"
                        )

    def test_postgresql_sequence_ownership(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE owner_t (id INT)")
            connection.execute(
                "CREATE SEQUENCE owned_seq START WITH 1 "
                "OWNED BY owner_t.id"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT NEXT VALUE FOR owned_seq"
                ).fetchone(),
                (1,),
            )

    def test_mysql_insert_set_and_replace_set(self) -> None:
        for provider in ("mysql", "mariadb"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE set_t (id INT PRIMARY KEY, v INT)")
                    connection.execute("INSERT INTO set_t SET id = 1, v = 10")
                    connection.execute("REPLACE INTO set_t SET id = 2, v = 20")
                    self.assertEqual(
                        connection.execute(
                            "SELECT id, v FROM set_t ORDER BY id"
                        ).fetchall(),
                        [(1, 10), (2, 20)],
                    )

    def test_recursive_cte(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                connection.execute(
                    "WITH RECURSIVE c(n) AS ("
                    "SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 3"
                    ") SELECT n FROM c ORDER BY n"
                ).fetchall(),
                [(1,), (2,), (3,)],
            )

    def test_invalid_index_and_merge_shapes_are_rejected(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE invalid_t (a INT)")
            with self.assertRaises(ProgrammingError):
                connection.execute("CREATE INDEX ix_empty ON invalid_t ()")
            with self.assertRaises(ProgrammingError):
                connection.execute("CREATE INDEX ix_derived ON (SELECT 1) (a)")
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE merge_t (a INT)")
            for sql in (
                "MERGE merge_t USING (SELECT 1 a) s WHEN MATCHED THEN UPDATE SET a = 1",
                "MERGE merge_t USING (SELECT 1 a) s ON merge_t.a = s.a",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(ProgrammingError):
                        connection.execute(sql)

    def test_create_procedure_and_call(self) -> None:
        for provider in ("db2", "firebird", "oracle"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE PROCEDURE sp_echo(IN tenant_id INT) BEGIN END"
                    )
                    connection.execute("CALL sp_echo(1)")
                    connection.execute(
                        "CREATE OR REPLACE PROCEDURE sp_echo("
                        "IN tenant_id INT) BEGIN END"
                    )
                    connection.execute("CALL sp_echo(2)")
                    with self.assertRaises(ProgrammingError):
                        connection.execute("CALL sp_echo()")
                    connection.execute(
                        "CREATE PROCEDURE sp_out(IN x INT, OUT y INT) "
                        "BEGIN SET y = x + 1; END"
                    )
                    cursor = connection.execute("CALL sp_out(1, NULL)")
                    self.assertEqual(cursor.procedure_parameters, (1, 2))

    def test_procedure_signature_defaults_and_input_output(self) -> None:
        from datetime import datetime
        from decimal import Decimal
        from uuid import UUID

        from dbsqllikemem.engine.routines import ProcedureDef, ProcedureParameter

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
                token_type = (
                    str
                    if provider in {"oracle", "db2", "firebird"}
                    else UUID
                )
                expected_token = (
                    ""
                    if provider in {"oracle", "db2", "firebird"}
                    else UUID(int=0)
                )
                with NativeDatabase(provider) as database, database.session() as connection:
                    database.add_procedure(
                        ProcedureDef(
                            "sp_defaults",
                            required_in=(ProcedureParameter("tenant_id", int),),
                            out_params=(
                                ProcedureParameter("result_code", int),
                                ProcedureParameter("ratio", float),
                                ProcedureParameter("balance", Decimal),
                                ProcedureParameter("active", bool),
                                ProcedureParameter("token", token_type),
                                ProcedureParameter("expires_at", datetime),
                                ProcedureParameter("message", str),
                            ),
                            return_param=ProcedureParameter("return_code", int),
                        )
                    )
                    cursor = connection.execute(
                        "CALL sp_defaults(1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"
                    )
                    self.assertEqual(
                        cursor.procedure_parameters,
                        (
                            1,
                            0,
                            0.0,
                            Decimal(0),
                            False,
                            expected_token,
                            datetime.min,
                            "",
                            0,
                        ),
                    )
                    self.assertEqual(cursor.return_value, 0)

                    effective_at = datetime(2024, 1, 2, 3, 4, 5)
                    payload = b"\x01\x02"
                    database.add_procedure(
                        ProcedureDef(
                            "sp_io",
                            required_in=(
                                ProcedureParameter("counter", int),
                                ProcedureParameter("effective_at", datetime),
                                ProcedureParameter("active", bool),
                                ProcedureParameter("balance", Decimal),
                                ProcedureParameter("payload", bytes),
                                ProcedureParameter("label", str),
                            ),
                            out_params=(
                                ProcedureParameter("counter", int),
                                ProcedureParameter("effective_at", datetime),
                                ProcedureParameter("active", bool),
                                ProcedureParameter("balance", Decimal),
                                ProcedureParameter("payload", bytes),
                                ProcedureParameter("label", str),
                            ),
                        )
                    )
                    cursor = connection.execute(
                        "CALL sp_io(?, ?, ?, ?, ?, ?)",
                        (
                            41,
                            effective_at,
                            True,
                            Decimal("123.45"),
                            payload,
                            "hello",
                        ),
                    )
                    self.assertEqual(
                        cursor.procedure_parameters,
                        (
                            41,
                            effective_at,
                            True,
                            Decimal("123.45"),
                            payload,
                            "hello",
                        ),
                    )

                    with self.assertRaises(ProgrammingError) as missing:
                        connection.execute("CALL sp_defaults()")
                    self.assertEqual(missing.exception.code, 1318)

    def test_procedure_body_control_flow(self) -> None:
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
                    connection.execute(
                        "CREATE PROCEDURE sp_loop(IN n INT, OUT total INT) BEGIN "
                        "DECLARE i INT = 0; "
                        "SET total = 0; "
                        "WHILE (i < n) DO BEGIN "
                        "SET i = i + 1; SET total = total + i; "
                        "END; "
                        "IF (total > 10) THEN SET total = total + 100; "
                        "END"
                    )
                    self.assertEqual(
                        connection.execute(
                            "CALL sp_loop(5, NULL)"
                        ).procedure_parameters,
                        (5, 115),
                    )
                    self.assertEqual(
                        connection.execute(
                            "CALL sp_loop(3, NULL)"
                        ).procedure_parameters,
                        (3, 6),
                    )

    def test_version_feature_gates(self) -> None:
        from dbsqllikemem.engine import UnsupportedFeatureError

        cte = "WITH c AS (SELECT 1 AS x) SELECT x FROM c"
        materialized = "WITH c AS MATERIALIZED (SELECT 1 AS x) SELECT x FROM c"
        on_conflict = (
            "INSERT INTO t VALUES (1, 10) ON CONFLICT DO NOTHING"
        )
        merge = (
            "MERGE INTO t USING t2 ON t.id = t2.id "
            "WHEN MATCHED THEN UPDATE SET v = t2.v"
        )
        offset = "SELECT 1 ORDER BY 1 OFFSET 0 ROWS FETCH NEXT 1 ROWS ONLY"
        window = "SELECT ROW_NUMBER() OVER (ORDER BY 1)"
        returning = "INSERT INTO t VALUES (1, 10) RETURNING id"
        json_table = (
            "SELECT * FROM JSON_TABLE('{\"a\": 1}', '$' "
            "COLUMNS (a INT PATH '$.a')) jt"
        )
        cases = (
            ("mysql", "5.7", cte, False),
            ("mysql", "8.0", cte, True),
            ("mysql", "5.7", window, False),
            ("mysql", "8.0", window, True),
            ("mariadb", "10.3", returning, False),
            ("mariadb", "10.5", returning, True),
            ("mariadb", "10.3", json_table, False),
            ("mariadb", "10.6", json_table, True),
            ("postgresql", "9", materialized, False),
            ("postgresql", "10", materialized, True),
            ("postgresql", "8", on_conflict, False),
            ("postgresql", "9", on_conflict, True),
            ("postgresql", "14", merge, False),
            ("postgresql", "15", merge, True),
            ("sqlserver", "2000", cte, False),
            ("sqlserver", "2005", cte, True),
            ("sqlserver", "2005", merge, False),
            ("sqlserver", "2008", merge, True),
            ("sqlserver", "2008", offset, False),
            ("sqlserver", "2012", offset, True),
            ("sqlserver", "2008", "CREATE SEQUENCE seq_version", False),
            ("sqlserver", "2012", "CREATE SEQUENCE seq_version", True),
            ("sqlite", "3.24", window, False),
            ("sqlite", "3.25", window, True),
            ("db2", "8", merge, False),
            ("db2", "9", merge, True),
        )
        for provider, version, sql, supported in cases:
            with self.subTest(provider=provider, version=version, sql=sql):
                with NativeDatabase(provider, version=version) as database, database.session() as connection:
                    connection.execute("CREATE TABLE t (id INT, v INT)")
                    connection.execute("CREATE TABLE t2 (id INT, v INT)")
                    if supported:
                        connection.execute(sql)
                    else:
                        with self.assertRaises(UnsupportedFeatureError):
                            connection.execute(sql)

    def test_procedure_ddl_alter_recreate_drop(self) -> None:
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
                    connection.execute(
                        "CREATE PROCEDURE sp_ddl(IN x INT, OUT y INT) "
                        "BEGIN SET y = x + 1; END"
                    )
                    self.assertEqual(
                        connection.execute(
                            "CALL sp_ddl(1, NULL)"
                        ).procedure_parameters,
                        (1, 2),
                    )
                    connection.execute(
                        "ALTER PROCEDURE sp_ddl(IN x INT, OUT y INT) "
                        "BEGIN SET y = x + 2; END"
                    )
                    self.assertEqual(
                        connection.execute(
                            "CALL sp_ddl(1, NULL)"
                        ).procedure_parameters,
                        (1, 3),
                    )
                    connection.execute(
                        "CREATE OR ALTER PROCEDURE sp_ddl(IN x INT, OUT y INT) "
                        "BEGIN SET y = x + 3; END"
                    )
                    self.assertEqual(
                        connection.execute(
                            "CALL sp_ddl(1, NULL)"
                        ).procedure_parameters,
                        (1, 4),
                    )
                    if provider == "firebird":
                        connection.execute(
                            "RECREATE PROCEDURE sp_ddl(IN x INT, OUT y INT) "
                            "BEGIN SET y = x + 4; END"
                        )
                        self.assertEqual(
                            connection.execute(
                                "CALL sp_ddl(1, NULL)"
                            ).procedure_parameters,
                            (1, 5),
                        )
                    connection.execute("DROP PROCEDURE sp_ddl")
                    with self.assertRaises(TableNotFoundError):
                        connection.execute("CALL sp_ddl(1, NULL)")
                    connection.execute("DROP PROCEDURE IF EXISTS sp_ddl")

    def test_trigger_ddl_alter_recreate_drop(self) -> None:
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
                    connection.execute(
                        "CREATE TABLE trigger_items (id INT, name VARCHAR(20))"
                    )
                    connection.execute("CREATE TABLE trigger_audit (value INT)")
                    connection.execute(
                        "CREATE TRIGGER trg_items AFTER INSERT ON trigger_items "
                        "BEGIN INSERT INTO trigger_audit VALUES (1); END"
                    )
                    connection.execute(
                        "INSERT INTO trigger_items VALUES (1, 'a')"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT value FROM trigger_audit"
                        ).fetchall(),
                        [(1,)],
                    )
                    connection.execute(
                        "ALTER TRIGGER trg_items AFTER INSERT ON trigger_items "
                        "BEGIN INSERT INTO trigger_audit VALUES (2); END"
                    )
                    connection.execute(
                        "INSERT INTO trigger_items VALUES (2, 'b')"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT value FROM trigger_audit"
                        ).fetchall(),
                        [(1,), (2,)],
                    )
                    connection.execute(
                        "CREATE OR ALTER TRIGGER trg_items AFTER INSERT "
                        "ON trigger_items "
                        "BEGIN INSERT INTO trigger_audit VALUES (3); END"
                    )
                    connection.execute(
                        "INSERT INTO trigger_items VALUES (3, 'c')"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT value FROM trigger_audit"
                        ).fetchall(),
                        [(1,), (2,), (3,)],
                    )
                    if provider == "firebird":
                        connection.execute(
                            "RECREATE TRIGGER trg_items AFTER INSERT "
                            "ON trigger_items "
                            "BEGIN INSERT INTO trigger_audit VALUES (4); END"
                        )
                        connection.execute(
                            "INSERT INTO trigger_items VALUES (4, 'd')"
                        )
                        self.assertEqual(
                            connection.execute(
                                "SELECT value FROM trigger_audit"
                            ).fetchall(),
                            [(1,), (2,), (3,), (4,)],
                        )
                    connection.execute("DROP TRIGGER trg_items ON trigger_items")
                    connection.execute(
                        "INSERT INTO trigger_items VALUES (5, 'e')"
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT value FROM trigger_audit"
                        ).fetchall(),
                        [(1,), (2,), (3,), (4,)]
                        if provider == "firebird"
                        else [(1,), (2,), (3,)],
                    )
                    connection.execute(
                        "DROP TRIGGER IF EXISTS trg_items ON trigger_items"
                    )

    def test_execute_block_parameters_and_returns(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE block_users (id INT, name VARCHAR(20))"
            )
            cursor = connection.execute(
                "EXECUTE BLOCK (tenant_id INT = 3) RETURNS (out_value INT) "
                "AS BEGIN "
                "INSERT INTO block_users VALUES (tenant_id, 'Carol'); "
                "out_value = tenant_id + 1; "
                "END"
            )
            self.assertEqual(cursor.rowcount, 1)
            cursor = connection.execute(
                "EXECUTE BLOCK (tenant_id INT = ?) "
                "AS BEGIN "
                "INSERT INTO block_users VALUES (tenant_id, 'Dave'); "
                "END",
                (4,),
            )
            self.assertEqual(cursor.rowcount, 1)
            self.assertEqual(
                connection.execute(
                    "SELECT id, name FROM block_users ORDER BY id"
                ).fetchall(),
                [(3, "Carol"), (4, "Dave")],
            )

    def test_procedure_returns_select_into_and_for_select(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE procedure_items (id INT, v INT)"
            )
            connection.execute(
                "INSERT INTO procedure_items VALUES (1, 10), (2, 20)"
            )
            connection.execute(
                "CREATE PROCEDURE sp_sum (min_id INT) RETURNS (total INT) "
                "AS BEGIN "
                "SELECT SUM(v) FROM procedure_items "
                "WHERE id >= min_id INTO total; "
                "END"
            )
            self.assertEqual(
                connection.execute(
                    "CALL sp_sum(1, NULL)"
                ).procedure_parameters,
                (1, 30),
            )
            connection.execute(
                "CREATE PROCEDURE sp_sum_loop (min_id INT) RETURNS (total INT) "
                "AS DECLARE v INT; "
                "BEGIN "
                "total = 0; "
                "FOR SELECT v FROM procedure_items "
                "WHERE id >= min_id INTO v "
                "DO total = total + v; "
                "END"
            )
            self.assertEqual(
                connection.execute(
                    "CALL sp_sum_loop(1, NULL)"
                ).procedure_parameters,
                (1, 30),
            )
            self.assertEqual(
                connection.execute(
                    "CALL sp_sum_loop(2, NULL)"
                ).procedure_parameters,
                (2, 20),
            )

    def test_firebird_execute_block_returns(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "EXECUTE BLOCK RETURNS (x INT) AS BEGIN x = 1; END"
            )
            connection.execute(
                "EXECUTE BLOCK RETURNS (x INT) AS BEGIN x = 1; SUSPEND; END"
            )

    def test_invalid_dialect_syntax_is_rejected(self) -> None:
        rejected = {
            "sqlserver": [
                "SELECT 1 ILIKE 'x'",
                "SELECT 1 LIMIT 1",
                "INSERT INTO items VALUES (1) ON CONFLICT DO NOTHING",
                "INSERT INTO items VALUES (1) RETURNING id",
            ],
            "mysql": [
                "SELECT 1 ORDER BY 1 NULLS LAST",
                "SELECT TOP 1 1",
                "INSERT INTO items VALUES (1) ON CONFLICT DO NOTHING",
                "INSERT INTO items VALUES (1) RETURNING id",
            ],
            "postgresql": [
                "SELECT TOP 1 1",
                "INSERT INTO items VALUES (1) ON DUPLICATE KEY UPDATE id = 1",
            ],
            "oracle": ["SELECT 1 LIMIT 1", "SELECT TOP 1 1"],
            "firebird": ["SELECT 1 LIMIT 1", "SELECT TOP 1 1"],
            "db2": ["SELECT 1 LIMIT 1", "SELECT TOP 1 1"],
        }
        for provider, statements in rejected.items():
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE items (id INT)")
                    for sql in statements:
                        with self.subTest(sql=sql):
                            with self.assertRaises(ProgrammingError):
                                connection.execute(sql).fetchall()


if __name__ == "__main__":
    unittest.main()
