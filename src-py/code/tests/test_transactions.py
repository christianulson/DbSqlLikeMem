"""Port transaction and named-savepoint behavior exercised by the C# profiles."""

import unittest

from dbsqllikemem import (
    PROVIDERS,
    Column,
    Database,
    IntegrityError,
    IsolationLevel,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
)


class TransactionTests(unittest.TestCase):
    def test_explicit_handle_keeps_isolation_and_resets_on_commit_across_profiles(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider.name):
                with Database(provider.name) as database:
                    database.add_table("events", Column("id", int), primary_key=("id",))
                    with database.session() as connection:
                        with connection.begin_transaction(IsolationLevel.SERIALIZABLE) as transaction:
                            self.assertEqual(IsolationLevel.SERIALIZABLE, transaction.isolation_level)
                            self.assertEqual(IsolationLevel.SERIALIZABLE, connection.current_isolation_level)
                            connection.execute("INSERT INTO events (id) VALUES (1)").close()
                            transaction.commit()
                        self.assertFalse(transaction.active)
                        self.assertEqual(IsolationLevel.UNSPECIFIED, connection.current_isolation_level)
                    with database.session() as reader:
                        with reader.execute("SELECT id FROM events") as cursor:
                            self.assertEqual([(1,)], cursor.fetchall())

    def test_transaction_close_rolls_back_and_stale_handle_cannot_affect_new_transaction(self):
        with Database() as database, database.session() as connection:
            database.add_table("events", Column("id", int))
            with connection.begin_transaction("repeatable_read") as first:
                connection.execute("INSERT INTO events VALUES (1)").close()
            self.assertFalse(first.active)
            self.assertEqual(IsolationLevel.UNSPECIFIED, connection.current_isolation_level)
            with connection.begin_transaction() as second:
                connection.execute("INSERT INTO events VALUES (2)").close()
                with self.assertRaisesRegex(ProgrammingError, "already ended"):
                    first.commit()
                second.commit()
            with connection.execute("SELECT id FROM events") as cursor:
                self.assertEqual([(2,)], cursor.fetchall())

    def test_release_older_savepoint_preserves_a_more_recent_one(self):
        with Database() as database, database.session() as connection:
            database.add_table("events", Column("id", int))
            with connection.begin_transaction() as transaction:
                connection.execute("INSERT INTO events VALUES (1)").close()
                transaction.savepoint("older")
                connection.execute("INSERT INTO events VALUES (2)").close()
                transaction.savepoint("newer")
                connection.execute("INSERT INTO events VALUES (3)").close()

                transaction.release("Older")
                with self.assertRaisesRegex(OperationalError, "older"):
                    transaction.rollback_to("older")
                transaction.rollback_to("newer")
                transaction.commit()
            with connection.execute("SELECT id FROM events ORDER BY id") as cursor:
                self.assertEqual([(1,), (2,)], cursor.fetchall())

    def test_rollback_to_outer_discards_newer_savepoints_and_keeps_outer(self):
        with Database() as database, database.session() as connection:
            database.add_table("events", Column("id", int))
            with connection.begin_transaction() as transaction:
                transaction.savepoint(" Outer ")
                connection.execute("INSERT INTO events VALUES (1)").close()
                transaction.savepoint("inner")
                connection.execute("INSERT INTO events VALUES (2)").close()

                transaction.rollback_to("OUTER")
                with self.assertRaisesRegex(OperationalError, "inner"):
                    transaction.rollback_to("inner")
                connection.execute("INSERT INTO events VALUES (3)").close()
                transaction.rollback_to("outer")
                transaction.commit()
            with connection.execute("SELECT id FROM events") as cursor:
                self.assertEqual([], cursor.fetchall())

    def test_redefining_a_savepoint_replaces_its_older_position(self):
        with Database() as database, database.session() as connection:
            database.add_table("events", Column("id", int))
            with connection.begin_transaction() as transaction:
                transaction.savepoint("point")
                connection.execute("INSERT INTO events VALUES (1)").close()
                transaction.savepoint("checkpoint")
                transaction.savepoint("POINT")
                connection.execute("INSERT INTO events VALUES (2)").close()

                transaction.rollback_to("checkpoint")
                with self.assertRaisesRegex(OperationalError, "point"):
                    transaction.rollback_to("point")
                transaction.commit()
            with connection.execute("SELECT id FROM events ORDER BY id") as cursor:
                self.assertEqual([(1,)], cursor.fetchall())

    def test_textual_transaction_aliases_over_sql_server_and_azure(self):
        for profile in ("sqlserver", "sqlazure"):
            with self.subTest(profile=profile):
                with Database(profile) as database, database.session() as connection:
                    database.add_table("events", Column("id", int))
                    connection.execute("BEGIN TRAN;").close()
                    connection.execute("INSERT INTO events VALUES (1)").close()
                    connection.execute("SAVE TRANSACTION [point]").close()
                    connection.execute("INSERT INTO events VALUES (2)").close()
                    with connection.execute("RELEASE SAVEPOINT [point]") as released:
                        self.assertEqual(0, released.rowcount)
                    with self.assertRaisesRegex(NotSupportedError, "RELEASE SAVEPOINT"):
                        connection.release("point")
                    connection.execute("ROLLBACK TRANSACTION [point]").close()
                    connection.execute("COMMIT TRAN").close()
                    with connection.execute("SELECT id FROM events") as cursor:
                        self.assertEqual([(1,)], cursor.fetchall())

    def test_start_transaction_rolls_back_temporary_rows_at_initial_savepoint(self):
        with Database("sqlite") as database, database.session() as connection:
            connection.execute("CREATE TEMP TABLE events(id INTEGER)").close()
            connection.execute("-- start\nSTART TRANSACTION;").close()
            connection.execute("INSERT INTO events VALUES (1)").close()
            connection.execute("BEGIN TRANSACTION").close()
            connection.execute("SAVEPOINT checkpoint").close()
            connection.execute("INSERT INTO events VALUES (2)").close()
            connection.execute("ROLLBACK TO SAVEPOINT __tx_begin__").close()
            with self.assertRaisesRegex(OperationalError, "checkpoint"):
                connection.execute("ROLLBACK TO checkpoint")
            connection.execute("COMMIT").close()
            with connection.execute("SELECT id FROM events") as cursor:
                self.assertEqual([], cursor.fetchall())

    def test_native_conflict_rollback_invalidates_handle_and_savepoints(self):
        with Database() as database, database.session() as connection:
            database.add_table("events", Column("id", int), primary_key=("id",))
            transaction = connection.begin_transaction("serializable")
            transaction.savepoint("checkpoint")
            connection.execute("INSERT INTO events VALUES (1)").close()

            with self.assertRaises(IntegrityError):
                connection.execute("INSERT OR ROLLBACK INTO events VALUES (1)")
            self.assertFalse(transaction.active)
            self.assertEqual(IsolationLevel.UNSPECIFIED, connection.current_isolation_level)
            with self.assertRaisesRegex(OperationalError, "No active transaction"):
                connection.rollback_to("checkpoint")

    def test_script_savepoints_keep_native_sqlite_behavior_through_connection_api(self):
        with Database() as database, database.session() as connection:
            database.add_table("events", Column("id", int))
            connection.executescript("SAVEPOINT original; INSERT INTO events VALUES (1);")
            connection.savepoint("later")
            connection.execute("INSERT INTO events VALUES (2)").close()

            connection.rollback_to("original")
            with self.assertRaisesRegex(OperationalError, "later"):
                connection.rollback_to("later")
            connection.release("original")
            self.assertFalse(connection.in_transaction)
            with connection.execute("SELECT id FROM events") as cursor:
                self.assertEqual([], cursor.fetchall())

    def test_reports_active_transaction_and_valid_name_requirements(self):
        for profile in ("sqlite", "sqlserver", "sqlazure"):
            with self.subTest(profile=profile):
                with Database(profile) as database, database.session() as connection:
                    for operation in (connection.savepoint, connection.rollback_to, connection.release):
                        with self.assertRaisesRegex(OperationalError, "No active transaction"):
                            operation("sp1")
                    with connection.begin_transaction():
                        for operation in (connection.savepoint, connection.rollback_to, connection.release):
                            with self.assertRaisesRegex(ValueError, "nonempty"):
                                operation(" ")
