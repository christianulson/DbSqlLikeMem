"""Native SQLAlchemy adapter scenarios."""

from __future__ import annotations

import importlib.util
import unittest

from dbsqllikemem.engine import NativeDatabase
from dbsqllikemem.engine.integrations import sqlalchemy_engine
from dbsqllikemem.engine.interception import EventKind, RecordingInterceptor


@unittest.skipUnless(
    importlib.util.find_spec("sqlalchemy") is not None,
    "requires the SQLAlchemy extra",
)
class NativeSqlAlchemyTests(unittest.TestCase):
    def test_parameterized_ddl_dml_and_select(self) -> None:
        with NativeDatabase("sqlite") as database, sqlalchemy_engine(database) as engine:
            with engine.connect() as connection:
                connection.exec_driver_sql(
                    "CREATE TABLE sqlalchemy_t (id INT PRIMARY KEY, name VARCHAR(20))"
                )
                connection.exec_driver_sql(
                    "INSERT INTO sqlalchemy_t VALUES (?, ?)", (1, "a")
                )
                connection.exec_driver_sql(
                    "INSERT INTO sqlalchemy_t VALUES (?, ?)", (2, "b")
                )
                rows = connection.exec_driver_sql(
                    "SELECT id, name FROM sqlalchemy_t WHERE id >= ? ORDER BY id",
                    (1,),
                ).fetchall()
                self.assertEqual(rows, [(1, "a"), (2, "b")])

    def test_transaction_rollback_and_commit(self) -> None:
        with NativeDatabase("sqlite") as database, sqlalchemy_engine(database) as engine:
            with engine.connect() as connection:
                connection.exec_driver_sql("CREATE TABLE tx_t (id INT PRIMARY KEY)")
                connection.commit()
                transaction = connection.begin()
                connection.exec_driver_sql("INSERT INTO tx_t VALUES (1)")
                transaction.rollback()
                self.assertEqual(
                    connection.exec_driver_sql("SELECT id FROM tx_t").fetchall(),
                    [],
                )
                connection.rollback()
                transaction = connection.begin()
                connection.exec_driver_sql("INSERT INTO tx_t VALUES (2)")
                transaction.commit()
                self.assertEqual(
                    connection.exec_driver_sql("SELECT id FROM tx_t").fetchall(),
                    [(2,)],
                )

    def test_savepoint_rollback(self) -> None:
        with NativeDatabase("sqlite") as database, sqlalchemy_engine(database) as engine:
            with engine.connect() as connection:
                connection.exec_driver_sql("CREATE TABLE sp_t (id INT PRIMARY KEY)")
                connection.commit()
                transaction = connection.begin()
                connection.exec_driver_sql("INSERT INTO sp_t VALUES (1)")
                nested = connection.begin_nested()
                connection.exec_driver_sql("INSERT INTO sp_t VALUES (2)")
                nested.rollback()
                transaction.commit()
                self.assertEqual(
                    connection.exec_driver_sql(
                        "SELECT id FROM sp_t ORDER BY id"
                    ).fetchall(),
                    [(1,)],
                )

    def test_sqlalchemy_session_and_text_bindings(self) -> None:
        from sqlalchemy import text

        from dbsqllikemem.engine.integrations import sqlalchemy_session

        with NativeDatabase("sqlite") as database:
            with sqlalchemy_session(database) as session:
                session.execute(
                    text("CREATE TABLE session_t (id INT PRIMARY KEY, v INT)")
                )
                session.execute(
                    text("INSERT INTO session_t VALUES (:id, :v)"),
                    {"id": 1, "v": 10},
                )
                self.assertEqual(
                    session.execute(
                        text("SELECT v FROM session_t WHERE id = :id"),
                        {"id": 1},
                    ).scalar_one(),
                    10,
                )
                session.commit()

    def test_dbapi_parameter_styles_and_executemany(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE params_t (id INT PRIMARY KEY, name TEXT)"
            )
            connection.execute("INSERT INTO params_t VALUES (?, ?)", (1, "a"))
            connection.execute("INSERT INTO params_t VALUES (%s, %s)", (2, "b"))
            connection.execute(
                "INSERT INTO params_t VALUES (:id, :name)",
                {"id": 3, "name": "c"},
            )
            connection.executemany(
                "INSERT INTO params_t VALUES (?, ?)",
                [(4, "d"), (5, "e")],
            )
            with connection.execute(
                "SELECT id, name FROM params_t ORDER BY id"
            ) as cursor:
                self.assertEqual(
                    cursor.fetchall(),
                    [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")],
                )

    def test_sqlalchemy_core_metadata_create_all(self) -> None:
        from sqlalchemy import Column, Integer, MetaData, String, Table, insert, select
        from sqlalchemy import inspect

        metadata = MetaData()
        items = Table(
            "core_items",
            metadata,
            Column("id", Integer, primary_key=True),
            Column("name", String(20)),
        )
        with NativeDatabase("sqlite") as database, sqlalchemy_engine(database) as engine:
            with engine.connect() as connection:
                metadata.create_all(connection)
                connection.execute(
                    insert(items),
                    [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
                )
                self.assertEqual(
                    connection.execute(
                        select(items).where(items.c.id > 1)
                    ).fetchall(),
                    [(2, "b")],
                )
                inspector = inspect(connection)
                self.assertEqual(inspector.get_table_names(), ["core_items"])
                self.assertEqual(
                    [
                        (column["name"], str(column["type"]))
                        for column in inspector.get_columns("core_items")
                    ],
                    [("id", "INTEGER"), ("name", "VARCHAR(20)")],
                )

    def test_sqlalchemy_inspector_indexes_and_foreign_keys(self) -> None:
        from sqlalchemy import (
            Column,
            ForeignKey,
            Index,
            Integer,
            MetaData,
            String,
            Table,
            inspect,
        )

        metadata = MetaData()
        Table("parent_items", metadata, Column("id", Integer, primary_key=True))
        child = Table(
            "child_items",
            metadata,
            Column("id", Integer, primary_key=True),
            Column("parent_id", Integer, ForeignKey("parent_items.id")),
            Column("name", String(20)),
        )
        Index("ix_child_items_name", child.c.name)
        with NativeDatabase("sqlite") as database, sqlalchemy_engine(database) as engine:
            with engine.connect() as connection:
                metadata.create_all(connection)
                inspector = inspect(connection)
                self.assertEqual(
                    inspector.get_indexes("child_items"),
                    [
                        {
                            "name": "ix_child_items_name",
                            "column_names": ["name"],
                            "unique": 0,
                            "dialect_options": {},
                        }
                    ],
                )
                self.assertEqual(
                    inspector.get_foreign_keys("child_items"),
                    [
                        {
                            "name": None,
                            "constrained_columns": ["parent_id"],
                            "referred_schema": None,
                            "referred_table": "parent_items",
                            "referred_columns": ["id"],
                            "options": {},
                        }
                    ],
                )

    def test_cli_native_query(self) -> None:
        import json
        from contextlib import redirect_stdout
        from io import StringIO

        from dbsqllikemem.cli import main

        output = StringIO()
        with redirect_stdout(output):
            code = main(["query", "SELECT 1 AS x", "--engine", "native"])
        self.assertEqual(code, 0)
        payload = json.loads(output.getvalue())
        self.assertEqual(payload["rows"], [[1]])

    def test_interceptor_and_plan_history(self) -> None:
        recording = RecordingInterceptor()
        with NativeDatabase("sqlite") as database, sqlalchemy_engine(
            database,
            plan_history=4,
            interceptors=(recording,),
            performance_metrics=True,
        ) as engine:
            with engine.connect() as connection:
                connection.exec_driver_sql("SELECT 1").fetchall()
        executed = [
            event
            for event in recording.events
            if event.kind is EventKind.COMMAND_EXECUTED and event.sql == "SELECT 1"
        ]
        self.assertEqual(len(executed), 1)
        self.assertIsNotNone(executed[0].performance_metrics)


class NativeDbApiMetadataTests(unittest.TestCase):
    def test_cursor_description_rowcount_and_lastrowid(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE identity_t (id INT PRIMARY KEY AUTOINCREMENT, name TEXT)"
            )
            insert_cursor = connection.execute(
                "INSERT INTO identity_t (name) VALUES ('a')"
            )
            self.assertEqual(insert_cursor.lastrowid, 1)
            self.assertEqual(insert_cursor.rowcount, 1)
            select_cursor = connection.execute(
                "SELECT id, name FROM identity_t"
            )
            description = select_cursor.description
            self.assertIsNotNone(description)
            self.assertEqual(description[0][0], "id")
            self.assertEqual(description[1][0], "name")
            self.assertEqual(description[1][3], 255)
            self.assertEqual(select_cursor.rowcount, -1)
            self.assertEqual(select_cursor.fetchall(), [(1, "a")])
            update_cursor = connection.execute(
                "UPDATE identity_t SET name = 'b' WHERE id = 1"
            )
            self.assertEqual(update_cursor.rowcount, 1)

    def test_pragma_table_info_introspection(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE pragma_t (id INT PRIMARY KEY, name VARCHAR(20))"
            )
            rows = connection.execute(
                'PRAGMA main.table_info("pragma_t")'
            ).fetchall()
            self.assertEqual(
                rows,
                [
                    (0, "id", "INTEGER", 1, None, 1),
                    (1, "name", "VARCHAR(20)", 0, None, 0),
                ],
            )
            self.assertEqual(
                connection.execute(
                    'PRAGMA main.table_info("missing_t")'
                ).fetchall(),
                [],
            )
            self.assertEqual(
                connection.execute(
                    'PRAGMA main.table_xinfo("pragma_t")'
                ).fetchall(),
                [
                    (0, "id", "INTEGER", 1, None, 1, 0),
                    (1, "name", "VARCHAR(20)", 0, None, 0, 0),
                ],
            )

    def test_sqlite_master_catalog_and_like_escape(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute("CREATE TABLE catalog_t (id INT PRIMARY KEY, v INT)")
            connection.execute("CREATE INDEX ix_catalog_v ON catalog_t (v)")
            connection.execute("CREATE VIEW catalog_v AS SELECT id FROM catalog_t")
            self.assertEqual(
                connection.execute(
                    "SELECT type, name FROM sqlite_master "
                    "WHERE name NOT LIKE 'sqlite!_%' ESCAPE '!' "
                    "ORDER BY type, name"
                ).fetchall(),
                [
                    ("index", "ix_catalog_v"),
                    ("table", "catalog_t"),
                    ("view", "catalog_v"),
                ],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT name FROM sqlite_master "
                    "WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ESCAPE '\\'"
                ).fetchall(),
                [("catalog_t",)],
            )

    def test_pragma_index_and_foreign_key_metadata(self) -> None:
        with NativeDatabase("sqlite") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE parent_t (id INT PRIMARY KEY)"
            )
            connection.execute(
                "CREATE TABLE child_t (id INT PRIMARY KEY, "
                "parent_id INT, name VARCHAR(20), "
                "FOREIGN KEY (parent_id) REFERENCES parent_t (id) "
                "ON DELETE CASCADE ON UPDATE SET NULL)"
            )
            connection.execute("CREATE INDEX ix_child_name ON child_t (name)")
            self.assertEqual(
                connection.execute(
                    'PRAGMA main.index_list("child_t")'
                ).fetchall(),
                [(0, "ix_child_name", 0, "c", 0)],
            )
            self.assertEqual(
                connection.execute(
                    'PRAGMA main.index_info("ix_child_name")'
                ).fetchall(),
                [(0, 2, "name")],
            )
            self.assertEqual(
                connection.execute(
                    'PRAGMA main.foreign_key_list("child_t")'
                ).fetchall(),
                [
                    (
                        0,
                        0,
                        "parent_t",
                        "parent_id",
                        "id",
                        "SET NULL",
                        "CASCADE",
                        "NONE",
                    )
                ],
            )
            self.assertEqual(
                connection.execute("PRAGMA database_list").fetchall(),
                [(0, "main", "")],
            )


if __name__ == "__main__":
    unittest.main()
