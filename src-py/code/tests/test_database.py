"""Check shared state, transaction boundaries, parameters and procedures."""

import unittest

from dbsqllikemem import Column, Database, IntegrityError, ProcedureResult, ProgrammingError, connect
from dbsqllikemem.test_tools import DatabaseTestCase


class DatabaseTests(DatabaseTestCase):
    def setUp(self):
        super().setUp()
        self.database.add_table("users", Column("id", int), Column("name", nullable=False), primary_key=("id",))

    def test_committed_fixture_is_shared_and_rolled_back_changes_are_removed(self):
        self.database.seed("users", ("id", "name"), [(1, "Alice")])
        self.connection.execute("INSERT INTO users VALUES (?, ?)", (2, "Bob")).close()
        self.connection.rollback()
        with self.database.session() as second:
            self.assertEqual([(1, "Alice")], second.execute("SELECT id, name FROM users").fetchall())

    def test_named_schema_is_visible_in_existing_sessions(self):
        self.database.add_schema("sales")
        self.database.add_table("orders", Column("id", int), schema="sales")
        self.database.seed("orders", ("id",), [(1,)], schema="sales")
        self.assertEqual([(1,)], self.connection.execute("SELECT id FROM sales.orders").fetchall())

    def test_savepoint_keeps_changes_made_before_it(self):
        self.connection.begin()
        self.connection.execute("INSERT INTO users VALUES (?, ?)", (1, "Alice")).close()
        self.connection.savepoint('after"first')
        self.connection.execute("INSERT INTO users VALUES (?, ?)", (2, "Bob")).close()
        self.connection.rollback_to('after"first')
        self.connection.release('after"first')
        self.connection.commit()
        self.assertEqual([(1,)], self.connection.execute("SELECT id FROM users").fetchall())

    def test_failed_seed_does_not_leave_partial_rows(self):
        with self.assertRaises(IntegrityError):
            self.database.seed("users", ("id", "name"), [(1, "Alice"), (1, "Bob")])
        self.assertEqual([], self.connection.execute("SELECT * FROM users").fetchall())

    def test_fetch_updates_the_plan(self):
        self.database.seed("users", ("id", "name"), [(1, "Alice")])
        cursor = self.connection.execute("SELECT name FROM users WHERE id = :id", {"id": 1})
        self.assertEqual(("Alice",), cursor.fetchone())
        plan = self.connection.last_execution_plan
        self.assertEqual(1, plan.returned_rows)
        self.assertTrue(plan.operations)
        cursor.close()

    def test_registered_procedure_returns_rows_and_out_parameters(self):
        def lookup(connection, user_id, found):
            matches = tuple(connection.execute("SELECT name FROM users WHERE id = ?", (user_id,)).fetchall())
            return ProcedureResult(("name",), matches, (user_id, bool(matches)), len(matches))

        self.database.seed("users", ("id", "name"), [(1, "Alice")])
        self.database.register_procedure("lookup", lookup)
        with self.connection.cursor() as cursor:
            self.assertEqual((1, True), cursor.callproc("lookup", (1, None)))
            self.assertEqual([("Alice",)], cursor.fetchall())
            self.assertEqual(1, cursor.return_value)
            with self.assertRaises(ProgrammingError):
                cursor.callproc("lookup", (1,))

    def test_standalone_connections_are_isolated(self):
        first = connect()
        second = connect()
        self.addCleanup(first.close)
        self.addCleanup(second.close)
        first.execute("CREATE TABLE local_only (id INTEGER)").close()
        tables = second.execute("SELECT name FROM sqlite_schema WHERE type = 'table'").fetchall()
        self.assertEqual([], tables)

    def test_fixture_close_prevents_new_connections(self):
        with Database() as database:
            pass
        with self.assertRaises(ProgrammingError):
            database.connect()


if __name__ == "__main__":
    unittest.main()
