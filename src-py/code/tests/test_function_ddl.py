"""Compare scalar function DDL syntax and lifecycle with the C# provider contracts."""

import unittest

from dbsqllikemem import BatchCommand, Database, NotSupportedError, OperationalError, ProgrammingError


class FunctionDdlTests(unittest.TestCase):
    def test_create_call_and_drop_match_provider_grammar(self):
        cases = (
            ("mysql", "CREATE FUNCTION adjust(amount INT) RETURNS INT RETURN amount + 2"),
            ("mariadb", "CREATE FUNCTION adjust(amount INT) RETURNS INT RETURN amount + 2"),
            ("db2", "CREATE FUNCTION adjust(amount INT) RETURNS INT RETURN amount + 2"),
            ("firebird", "CREATE FUNCTION adjust(amount INT) RETURNS INT AS BEGIN RETURN amount + 2; END"),
            ("oracle", "CREATE FUNCTION adjust(amount IN NUMBER) RETURN NUMBER IS BEGIN RETURN amount + 2; END"),
            ("sqlserver", "CREATE FUNCTION adjust(@amount INT) RETURNS INT AS BEGIN RETURN @amount + 2; END"),
            ("sqlazure", "CREATE FUNCTION adjust(@amount INT) RETURNS INT AS BEGIN RETURN @amount + 2; END"),
            ("postgresql", "CREATE FUNCTION adjust(amount INT) RETURNS INT AS 'SELECT amount + 2' LANGUAGE SQL"),
        )
        for provider, create in cases:
            with self.subTest(provider=provider), Database(provider) as database, database.session() as connection:
                with connection.execute(create) as cursor:
                    self.assertEqual(0, cursor.rowcount)
                with connection.execute("SELECT adjust(40)") as cursor:
                    self.assertEqual((42,), cursor.fetchone())
                with self.assertRaisesRegex(OperationalError, "already exists"):
                    connection.execute(create)
                connection.execute("DROP FUNCTION adjust(INT)").close()
                connection.execute("DROP FUNCTION IF EXISTS adjust(INT)").close()
                with self.assertRaisesRegex(OperationalError, "does not exist"):
                    connection.execute("DROP FUNCTION adjust")

    def test_provider_and_version_gates_match_the_csharp_mock(self):
        for provider, version in (("sqlite", "3.40"), ("firebird", "2.5")):
            with self.subTest(provider=provider), Database(provider, version) as db, db.session() as connection:
                with self.assertRaisesRegex(NotSupportedError, "CREATE FUNCTION"):
                    connection.execute("CREATE FUNCTION adjust(amount INT) RETURNS INT AS BEGIN RETURN amount; END")
                with self.assertRaisesRegex(NotSupportedError, "DROP FUNCTION"):
                    connection.execute("DROP FUNCTION IF EXISTS adjust")
        for provider in ("mysql", "mariadb", "firebird", "sqlserver", "sqlazure"):
            with self.subTest(provider=provider), Database(provider) as db, db.session() as connection:
                with self.assertRaisesRegex(NotSupportedError, "CREATE OR REPLACE FUNCTION"):
                    connection.execute("CREATE OR REPLACE FUNCTION adjust(amount INT) RETURNS INT RETURN amount")

    def test_standalone_alter_function_matches_the_csharp_unsupported_contract(self):
        with Database("postgresql") as database, database.session() as connection:
            with self.assertRaisesRegex(NotSupportedError, "ALTER FUNCTION"):
                connection.execute("ALTER FUNCTION public.adjust(INTEGER) RENAME TO other")

    def test_postgresql_supports_dollar_quoting_and_both_language_positions(self):
        with Database("postgresql") as db, db.session() as connection:
            connection.execute(
                "CREATE FUNCTION public.adjust(amount INTEGER, addition INTEGER DEFAULT (2 + 1)) "
                "RETURNS INTEGER LANGUAGE SQL AS $body$ SELECT $1 + addition; $body$"
            ).close()
            with connection.execute("SELECT public.adjust(%s)", (40,)) as cursor:
                self.assertEqual((43,), cursor.fetchone())
            connection.execute(
                "CREATE OR REPLACE FUNCTION public.adjust(amount INTEGER) RETURNS INTEGER "
                "AS 'SELECT amount * 2' LANGUAGE SQL"
            ).close()
            with connection.execute("SELECT public.adjust(%s)", (40,)) as cursor:
                self.assertEqual((80,), cursor.fetchone())

    def test_text_batch_keeps_tsql_parameter_references_local_to_the_body(self):
        with Database("sqlserver") as database, database.session() as connection:
            sql = """
                CREATE FUNCTION dbo.adjust(@local_value INT, @increment INT = 2) RETURNS INT AS
                BEGIN
                    RETURN CASE WHEN @local_value > 0 THEN @local_value + @increment ELSE 0 END;
                END;
                SELECT dbo.adjust(@bound_value);
            """
            with connection.execute(sql, {"bound_value": 40}) as cursor:
                self.assertEqual((42,), cursor.fetchone())
                self.assertIsNone(cursor.nextset())
            with connection.execute_batch([
                BatchCommand("DROP FUNCTION dbo.adjust"),
                BatchCommand("CREATE FUNCTION dbo.adjust(@x INT) RETURNS INT AS RETURN @x"),
                BatchCommand("SELECT dbo.adjust(?)", (7,)),
            ]) as cursor:
                self.assertEqual((7,), cursor.fetchone())

    def test_invalid_parameter_declarations_and_procedural_bodies_do_not_install(self):
        with Database("firebird") as database, database.session() as connection:
            with self.assertRaisesRegex(ProgrammingError, "Required parameters"):
                connection.execute(
                    "CREATE FUNCTION bad(x INT DEFAULT 2, y INT) RETURNS INT AS BEGIN RETURN x + y; END"
                )
            with self.assertRaisesRegex(ProgrammingError, "RETURN expression"):
                connection.execute(
                    "CREATE FUNCTION bad(x INT) RETURNS INT AS BEGIN x = x + 1; RETURN x; END"
                )
            with self.assertRaisesRegex(OperationalError, "does not exist"):
                connection.execute("DROP FUNCTION bad")

    def test_replace_and_drop_roll_back_to_the_definitions_at_the_savepoint(self):
        with Database("db2") as database, database.session() as connection:
            connection.execute("CREATE FUNCTION adjust(amount INT) RETURNS INT RETURN amount + 1").close()
            with connection.begin_transaction() as transaction:
                connection.execute("CREATE OR REPLACE FUNCTION adjust(amount INT) RETURNS INT RETURN amount + 2").close()
                transaction.savepoint("first")
                connection.execute("DROP FUNCTION adjust").close()
                connection.execute("CREATE FUNCTION temporary(amount INT) RETURNS INT RETURN amount + 3").close()
                transaction.rollback_to("first")
                with connection.execute("SELECT adjust(40)") as cursor:
                    self.assertEqual((42,), cursor.fetchone())
                with self.assertRaisesRegex(OperationalError, "does not exist"):
                    connection.execute("DROP FUNCTION temporary")
                transaction.rollback()
            with connection.execute("SELECT adjust(40)") as cursor:
                self.assertEqual((41,), cursor.fetchone())

    def test_rollback_releases_the_function_for_other_writers_and_commit_preserves_it(self):
        with Database("postgresql") as database, database.session() as first, database.session() as second:
            definition = "CREATE FUNCTION adjust(amount INT) RETURNS INT AS 'SELECT amount + 1' LANGUAGE SQL"
            with first.begin_transaction() as transaction:
                first.execute(definition).close()
                with self.assertRaisesRegex(OperationalError, "another transaction"):
                    second.execute("DROP FUNCTION adjust")
                transaction.rollback()
            with second.begin_transaction() as transaction:
                second.execute(definition).close()
                transaction.commit()
            with first.execute("SELECT adjust(9)") as cursor:
                self.assertEqual((10,), cursor.fetchone())

    def test_failing_connection_context_restores_dropped_functions(self):
        with Database("postgresql") as database:
            with database.session() as connection:
                connection.execute("CREATE FUNCTION adjust(amount INT) RETURNS INT AS 'SELECT amount + 1' LANGUAGE SQL").close()
            with self.assertRaisesRegex(RuntimeError, "rollback"):
                with database.session() as connection:
                    connection.begin()
                    connection.execute("DROP FUNCTION adjust").close()
                    raise RuntimeError("rollback")
            with database.session() as connection, connection.execute("SELECT adjust(41)") as cursor:
                self.assertEqual((42,), cursor.fetchone())
