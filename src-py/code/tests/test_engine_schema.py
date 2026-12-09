"""Schema metadata and snapshot scenarios ported from the C# schema suites."""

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
    "firebird",
)


class SchemaMetadataTests(unittest.TestCase):
    def test_table_columns_constraints_and_indexes(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute(
                        "CREATE TABLE parent (id INT PRIMARY KEY)"
                    )
                    connection.execute(
                        "CREATE TABLE child ("
                        "id INT PRIMARY KEY, "
                        "name VARCHAR(20) NOT NULL, "
                        "amount DECIMAL(10, 2), "
                        "parent_id INT REFERENCES parent(id), "
                        "CONSTRAINT uq_child_name UNIQUE (name))"
                    )
                    connection.execute(
                        "CREATE INDEX ix_child_parent ON child(parent_id)"
                    )
                    schema = database.database.get_schema()
                    table = schema.get_table("child")
                    self.assertEqual(
                        tuple(column.name for column in table.primary_key),
                        ("id",),
                    )
                    columns = {column.name.lower(): column for column in table.columns}
                    self.assertEqual(columns["name"].size, 20)
                    self.assertFalse(columns["name"].nullable)
                    self.assertEqual(columns["amount"].decimal_places, 2)
                    self.assertEqual(len(table.foreign_keys), 1)
                    self.assertEqual(
                        tuple(
                            constraint.column_names
                            for constraint in table.unique_constraints
                        ),
                        (("name",),),
                    )
                    self.assertTrue(
                        any(
                            "parent_id" in index.column_names
                            for index in table.indexes
                        )
                    )

    def test_views_sequences_and_schemas(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE source (id INT)")
                    connection.execute(
                        "CREATE VIEW source_view AS SELECT id FROM source"
                    )
                    connection.execute(
                        "CREATE SEQUENCE source_seq START WITH 4 INCREMENT BY 3"
                    )
                    connection.execute("CREATE SCHEMA aux")
                    connection.execute(
                        "CREATE TABLE aux.item (id INT PRIMARY KEY)"
                    )
                    schema = database.database.get_schema()
                    self.assertIsNotNone(schema.try_get_view("source_view"))
                    sequence = database.database.get_sequence("source_seq")
                    self.assertEqual(sequence.start, 4)
                    self.assertEqual(sequence.increment, 3)
                    aux = database.database.get_schema("aux")
                    self.assertIsNotNone(aux.try_get_table("item"))
                    self.assertIn(
                        "aux",
                        tuple(schema.name.lower() for schema in database.database.schemas),
                    )

    def test_row_snapshot_restore(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE snapshot_source (id INT PRIMARY KEY)")
            connection.execute(
                "INSERT INTO snapshot_source VALUES (1), (2)"
            )
            before = database.database.snapshot()
            connection.execute("DELETE FROM snapshot_source")
            connection.execute("INSERT INTO snapshot_source VALUES (9)")
            database.database.restore(before)
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM snapshot_source ORDER BY id"
                ).fetchall(),
                [(1,), (2,)],
            )

    def test_cross_schema_foreign_key(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE SCHEMA sales")
            connection.execute(
                "CREATE TABLE sales.customer (id INT PRIMARY KEY)"
            )
            connection.execute(
                "CREATE TABLE sales.orders ("
                "id INT PRIMARY KEY, "
                "customer_id INT REFERENCES sales.customer(id))"
            )
            orders = database.database.get_schema("sales").get_table("orders")
            self.assertEqual(len(orders.foreign_keys), 1)
            reference = orders.foreign_keys[0]
            self.assertEqual(reference.referenced_table.lower(), "customer")
            self.assertEqual(reference.referenced_schema.lower(), "sales")


if __name__ == "__main__":
    unittest.main()
