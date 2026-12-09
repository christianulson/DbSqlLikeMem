"""Cover intercepted DB-API commands and transactions through their public entry points."""

import io
import json
import unittest

from dbsqllikemem import BatchCommand, Column, Database, IntegrityError, IsolationLevel, OperationalError, connect
from dbsqllikemem.interception import EventKind, FaultInjectionInterceptor, RecordingInterceptor, TextWriterInterceptor


class InterceptionTests(unittest.TestCase):
    def test_callbacks_can_change_commands_and_unwind_in_reverse_order(self):
        order = []
        history = RecordingInterceptor()

        def rewrite(event):
            order.append(("outer", event.kind))
            if event.kind is EventKind.COMMAND_EXECUTING:
                event.command.sql = "SELECT :id"
                event.command.parameters = {"id": 42}

        def observe(event):
            order.append(("inner", event.kind))
            history(event)

        connection = connect(interceptors=(rewrite, observe))
        try:
            with connection.execute("SELECT ?", (1,)) as cursor:
                self.assertEqual((42,), cursor.fetchone())
        finally:
            connection.close()

        self.assertEqual([
            ("outer", EventKind.CONNECTION_OPENING), ("inner", EventKind.CONNECTION_OPENING),
            ("inner", EventKind.CONNECTION_OPENED), ("outer", EventKind.CONNECTION_OPENED),
            ("outer", EventKind.COMMAND_CREATED), ("inner", EventKind.COMMAND_CREATED),
            ("outer", EventKind.COMMAND_EXECUTING), ("inner", EventKind.COMMAND_EXECUTING),
            ("inner", EventKind.COMMAND_EXECUTED), ("outer", EventKind.COMMAND_EXECUTED),
            ("outer", EventKind.CONNECTION_CLOSING), ("inner", EventKind.CONNECTION_CLOSING),
            ("inner", EventKind.CONNECTION_CLOSED), ("outer", EventKind.CONNECTION_CLOSED),
        ], order)
        before, after = history.events[3:5]
        self.assertEqual(before.operation_id, after.operation_id)
        self.assertEqual(before.connection_id, after.connection_id)
        self.assertEqual("SELECT :id", before.sql)
        self.assertEqual(before.sql, after.sql)
        self.assertIsNone(before.command)
        self.assertGreaterEqual(after.elapsed_ms, 0)

    def test_batch_records_one_operation_and_keeps_iterable_bindings(self):
        history = RecordingInterceptor()
        with Database() as database, database.session(interceptors=(history,)) as connection:
            commands = (
                BatchCommand("SELECT ?", (number,))
                for number in (1, 2)
            )
            with connection.execute_batch(commands) as cursor:
                self.assertEqual([(1,)], cursor.fetchall())
                self.assertTrue(cursor.nextset())
                self.assertEqual([(2,)], cursor.fetchall())
        self.assertEqual(
            [EventKind.COMMAND_CREATED, EventKind.COMMAND_EXECUTING, EventKind.COMMAND_EXECUTED],
            [event.kind for event in history.events if event.kind.value.startswith("command_")],
        )

    def test_command_failures_report_the_original_error_and_omit_bindings_in_json(self):
        history = RecordingInterceptor()
        stream = io.StringIO()
        with Database() as database:
            database.add_table("users", Column("name", str), primary_key=("name",))
            database.seed("users", ("name",), [("private-binding",)])
            with database.session(interceptors=(history, TextWriterInterceptor(stream))) as connection:
                with connection.cursor() as cursor, self.assertRaises(IntegrityError) as raised:
                    cursor.execute("INSERT INTO users VALUES (?)", ("private-binding",))
        events = [event for event in history.events if event.kind is EventKind.COMMAND_FAILED]
        self.assertIs(events[0].exception, raised.exception)
        self.assertNotIn("private-binding", stream.getvalue())
        messages = [json.loads(line) for line in stream.getvalue().splitlines()]
        failure = next(message for message in messages if message["kind"] == "command_failed")
        self.assertEqual("IntegrityError", failure["exception_type"])

    def test_injected_transaction_fault_leaves_data_eligible_for_rollback(self):
        history = RecordingInterceptor()
        fault = FaultInjectionInterceptor(
            lambda event: event.kind is EventKind.TRANSACTION_EXECUTING and event.operation == "commit",
        )
        with Database() as database:
            database.add_table("events", Column("id", int))
            with database.session(interceptors=(history, fault)) as connection:
                with connection.begin_transaction(IsolationLevel.SERIALIZABLE) as transaction:
                    connection.execute("INSERT INTO events VALUES (1)").close()
                    with self.assertRaisesRegex(OperationalError, "Injected commit failure"):
                        transaction.commit()
                    self.assertTrue(transaction.active)
                    transaction.rollback()
                with connection.execute("SELECT id FROM events") as cursor:
                    self.assertEqual([], cursor.fetchall())

        transaction_events = [event for event in history.events if event.kind.value.startswith("transaction_")]
        self.assertEqual([
            (EventKind.TRANSACTION_STARTING, "begin"),
            (EventKind.TRANSACTION_STARTED, "begin"),
            (EventKind.TRANSACTION_EXECUTING, "commit"),
            (EventKind.TRANSACTION_EXECUTING, "rollback"),
            (EventKind.TRANSACTION_EXECUTED, "rollback"),
        ], [(event.kind, event.operation) for event in transaction_events])
        self.assertTrue(all(event.isolation_level == IsolationLevel.SERIALIZABLE for event in transaction_events))

    def test_context_exit_undoes_writes_when_deferred_constraints_fail_at_commit(self):
        history = RecordingInterceptor()
        with Database() as database:
            with self.assertRaises(IntegrityError):
                with database.session(interceptors=(history,)) as connection:
                    connection.executescript("""
                        CREATE TABLE parent (id INTEGER PRIMARY KEY);
                        CREATE TABLE child (
                            parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED
                        );
                    """)
                    connection.execute("INSERT INTO child VALUES (5)").close()
            with database.session() as reader, reader.execute("SELECT parent_id FROM child") as cursor:
                self.assertEqual([], cursor.fetchall())
        ending = [event for event in history.events if event.operation == "commit"]
        self.assertEqual([EventKind.TRANSACTION_EXECUTING, EventKind.TRANSACTION_FAILED], [event.kind for event in ending])
        self.assertEqual(ending[0].operation_id, ending[1].operation_id)
