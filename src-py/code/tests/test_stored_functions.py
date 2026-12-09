"""Exercise SQL scalar functions registered on an in-memory database."""

import unittest

from dbsqllikemem import Column, Database, FunctionDef, FunctionParameter, NotSupportedError, ProgrammingError


class StoredFunctionTests(unittest.TestCase):
    def test_schema_resolution_and_defaults_are_shared_by_existing_sessions(self):
        with Database("postgresql", 17) as database, database.session() as connection:
            parameters = (FunctionParameter("amount", "integer"), FunctionParameter("adjustment", "integer", "2"))
            database.add_function(FunctionDef("public.adjust", "$1 + adjustment", parameters, "integer"))
            database.add_function(FunctionDef("sales.adjust", "amount * adjustment", parameters, "integer"))
            with connection.execute("SELECT adjust(%s), sales.adjust(%s, %s)", (40, 14, 3)) as cursor:
                self.assertEqual((42, 42), cursor.fetchone())
            with database.session() as other, other.execute('SELECT "public"."adjust"(10, 5)') as cursor:
                self.assertEqual((15,), cursor.fetchone())

    def test_replacement_invalidates_cached_body_and_default_for_current_sessions(self):
        with Database("sqlserver") as database, database.session() as connection, connection.cursor() as cursor:
            initial = (FunctionParameter("@amount", "INT"), FunctionParameter("@factor", "INT", "2"))
            database.add_function(FunctionDef("dbo.adjust", "@amount * @factor", initial, "INT"))
            self.assertEqual((8,), cursor.execute("SELECT dbo.adjust(@amount)", {"amount": 4}).fetchone())
            new = (FunctionParameter("@amount", "INT"), FunctionParameter("@factor", "INT", "3"))
            database.add_function(FunctionDef("dbo.adjust", "@amount + @factor", new, "INT"))
            self.assertEqual((7,), cursor.execute("SELECT dbo.adjust(@amount)", {"amount": 4}).fetchone())

    def test_nested_functions_read_the_current_transaction_and_bind_arguments_once(self):
        calls = []

        def next_argument():
            calls.append(7)
            return 7

        with Database() as database, database.session() as connection:
            database.add_table("events", Column("id", int))
            database.add_function(FunctionDef("doubled", "value + value", (FunctionParameter("value"),)))
            database.add_function(FunctionDef(
                "lookup",
                "(SELECT id FROM events WHERE events.id = requested)",
                (FunctionParameter("requested"),),
            ))
            database.add_function(FunctionDef("from_event", "doubled(lookup(value))", (FunctionParameter("value"),)))
            connection.create_function("next_argument", 0, next_argument)
            connection.execute("INSERT INTO events VALUES (7)").close()
            with connection.execute("SELECT from_event(next_argument())") as cursor:
                self.assertEqual((14,), cursor.fetchone())
            self.assertEqual([7], calls)
            connection.rollback()
            with connection.execute("SELECT from_event(7)") as cursor:
                self.assertEqual((None,), cursor.fetchone())

    def test_invalid_definition_does_not_replace_registered_function(self):
        with Database() as database, database.session() as connection:
            database.add_function(FunctionDef("one", "1"))
            with self.assertRaises(NotSupportedError):
                database.add_function(FunctionDef("one", "id FROM undefined_table"))
            with self.assertRaises(ProgrammingError):
                database.add_function(FunctionDef("one", "1; SELECT 2"))
            with connection.execute("SELECT one()") as cursor:
                self.assertEqual((1,), cursor.fetchone())
            with self.assertRaisesRegex(ProgrammingError, "expects 0 arguments"):
                connection.execute("SELECT one(15)")
