"""Check one executable query per provider and several provider-specific rules."""

import unittest

from dbsqllikemem import Column, Database, NotSupportedError, PROVIDERS, connect
from dbsqllikemem.auto import detect_provider


class ProviderTests(unittest.TestCase):
    def test_all_profiles_execute_a_common_parameterized_query(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider.name):
                with Database(provider.name) as database, database.session() as connection:
                    self.assertEqual([(4,)], connection.execute("SELECT ? + 1", (3,)).fetchall())

    def test_sql_server_outputs_top_as_a_row_limit(self):
        with Database("sqlserver", 2022) as database:
            database.add_table("items", Column("id", int), primary_key=("id",))
            database.seed("items", ("id",), [(1,), (2,)])
            with database.session() as connection:
                rows = connection.execute("SELECT TOP 1 id FROM items ORDER BY id DESC").fetchall()
                self.assertEqual([(2,)], rows)

    def test_firebird_and_db2_pagination(self):
        cases = (
            ("firebird", "SELECT FIRST 1 SKIP 1 id FROM items ORDER BY id", [(2,)]),
            ("db2", "SELECT id FROM items ORDER BY id FETCH FIRST 1 ROW ONLY", [(1,)]),
        )
        for provider, query, expected in cases:
            with self.subTest(provider=provider):
                with Database(provider) as database:
                    database.add_table("items", Column("id", int), primary_key=("id",))
                    database.seed("items", ("id",), [(1,), (2,)])
                    with database.session() as connection:
                        self.assertEqual(expected, connection.execute(query).fetchall())

    def test_postgresql_numbered_bindings_and_sequence_scope(self):
        with Database("npgsql", 17) as database:
            database.register_sequence("public.orders", start=5, increment=10)
            with database.session() as connection, database.session() as other:
                self.assertEqual([(2, 1, 2)], connection.execute("SELECT $2, $1, $2", (1, 2)).fetchall())
                self.assertEqual([(5,)], connection.execute("SELECT nextval('public.orders')").fetchall())
                self.assertEqual([(15,)], other.execute("SELECT nextval('public.orders')").fetchall())
                self.assertEqual([(5,)], connection.execute("SELECT currval('public.orders')").fetchall())

    def test_mysql_upsert_uses_values_from_the_attempted_insert(self):
        with Database("mysql", 80) as database:
            database.add_table("items", Column("id", int), Column("name"), primary_key=("id",))
            database.seed("items", ("id", "name"), [(1, "old")])
            with database.session() as connection:
                connection.execute(
                    "INSERT INTO items VALUES (%s, %s) ON DUPLICATE KEY UPDATE name = VALUES(name)",
                    (1, "new"),
                ).close()
                self.assertEqual([("new",)], connection.execute("SELECT name FROM items").fetchall())

    def test_create_alter_and_drop_sequence_using_sql(self):
        with Database("sqlserver", 2022) as database, database.session() as connection:
            connection.execute("CREATE SEQUENCE dbo.orders START WITH 3 INCREMENT BY 5").close()
            self.assertEqual([(3,)], connection.execute("SELECT NEXT VALUE FOR dbo.orders").fetchall())
            self.assertEqual([(8,)], connection.execute("SELECT NEXT VALUE FOR dbo.orders").fetchall())
            connection.execute("ALTER SEQUENCE dbo.orders RESTART WITH 25").close()
            self.assertEqual([(25,)], connection.execute("SELECT NEXT VALUE FOR dbo.orders").fetchall())
            connection.execute("DROP SEQUENCE dbo.orders").close()

    def test_sqlite_version_boundary_rejects_returning(self):
        connection = connect("sqlite", version=324)
        self.addCleanup(connection.close)
        connection.execute("CREATE TABLE test (id INTEGER)").close()
        with self.assertRaises(NotSupportedError):
            connection.execute("INSERT INTO test VALUES (1) RETURNING id")

    def test_auto_ignores_markers_in_literals_and_comments(self):
        self.assertEqual("sqlite", detect_provider("SELECT 'SELECT TOP 1 x' -- ILIKE"))
        self.assertEqual("sqlserver", detect_provider("SELECT TOP 1 id FROM items"))


if __name__ == "__main__":
    unittest.main()
