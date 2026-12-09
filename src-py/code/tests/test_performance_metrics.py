"""Check phase snapshots and their integration with intercepted DB-API commands."""

from contextlib import closing
import io
import json
import unittest

from dbsqllikemem import BatchCommand, Column, Database, IntegrityError, PerformanceSnapshot, connect
from dbsqllikemem.interception import EventKind, RecordingInterceptor, TextWriterInterceptor


class PerformanceMetricsTests(unittest.TestCase):
    def test_fetch_work_updates_the_session_after_the_command_snapshot(self):
        recording = RecordingInterceptor()
        with Database() as database:
            database.add_table("users", Column("id", int), primary_key=("id",))
            database.seed("users", ("id",), [(1,), (2,)])
            with database.session(
                plan_history=1, interceptors=(recording,), performance_metrics=True,
            ) as connection, connection.cursor() as cursor:
                baseline = connection.capture_performance_snapshot()
                cursor.execute("SELECT id FROM users ORDER BY id")
                end_of_execute = connection.capture_performance_snapshot()
                event = next(event for event in recording.events if event.kind is EventKind.COMMAND_EXECUTED)
                self.assertEqual(end_of_execute, event.performance_metrics)
                self.assertEqual(end_of_execute.delta(baseline), event.performance_metrics_delta)
                self.assertEqual({
                    "sql.split", "sql.parse", "sql.bind", "sql.explain", "sql.execute",
                }, set(event.performance_metrics_delta.as_dict()))
                self.assertEqual((1,), cursor.fetchone())
                self.assertEqual([(2,)], cursor.fetchall())
                fetch_delta = connection.capture_performance_snapshot().delta(end_of_execute).as_dict()
                self.assertEqual({"reader.fetch"}, set(fetch_delta))
                self.assertEqual(2, fetch_delta["reader.fetch"]["hits"])
                self.assertGreaterEqual(fetch_delta["reader.fetch"]["elapsed_ns"], 0)
                self.assertEqual(2, connection.last_execution_plan.returned_rows)
                self.assertNotIn("reader.fetch", end_of_execute.as_dict())

            with database.session(performance_metrics=True) as another_connection:
                self.assertEqual(PerformanceSnapshot(), another_connection.capture_performance_snapshot())

    def test_failed_executemany_reports_attempted_bindings_and_serializable_delta(self):
        recording = RecordingInterceptor()
        stream = io.StringIO()
        consumed = []

        def ids():
            for user_id in (2, 1, 3):
                consumed.append(user_id)
                yield (user_id, "private binding")

        with Database() as database:
            database.add_table("users", Column("id", int), Column("label"), primary_key=("id",))
            database.seed("users", ("id", "label"), [(1, "original")])
            with database.session(
                interceptors=(recording, TextWriterInterceptor(stream)), performance_metrics=True,
            ) as connection:
                connection.execute("SELECT 1").close()
                with connection.cursor() as batch_cursor, self.assertRaises(IntegrityError):
                    batch_cursor.executemany("INSERT INTO users VALUES (?, ?)", ids())
                connection.rollback()
        failure = next(event for event in recording.events if event.kind is EventKind.COMMAND_FAILED)
        delta = failure.performance_metrics_delta.as_dict()
        self.assertEqual([2, 1], consumed)
        self.assertEqual(2, delta["sql.bind"]["hits"])
        self.assertEqual(1, delta["sql.executemany"]["hits"])
        self.assertEqual(3, failure.performance_metrics.as_dict()["sql.bind"]["hits"])
        messages = [json.loads(line) for line in stream.getvalue().splitlines()]
        logged_failure = next(message for message in messages if message["kind"] == "command_failed")
        self.assertEqual(delta, logged_failure["performance_metrics_delta"])
        self.assertNotIn("private binding", stream.getvalue())

    def test_batch_delta_includes_work_for_its_nested_commands(self):
        recording = RecordingInterceptor()
        with closing(connect(interceptors=(recording,), performance_metrics=True)) as connection:
            with connection.execute_batch([BatchCommand("SELECT 1"), BatchCommand("SELECT 2")]) as cursor:
                self.assertEqual([(1,)], cursor.fetchall())
                self.assertTrue(cursor.nextset())
                self.assertEqual([(2,)], cursor.fetchall())
        executed = [event for event in recording.events if event.kind is EventKind.COMMAND_EXECUTED]
        self.assertEqual(1, len(executed))
        delta = executed[0].performance_metrics_delta.as_dict()
        self.assertEqual(1, delta["batch.execute"]["hits"])
        self.assertEqual(2, delta["sql.execute"]["hits"])
        self.assertEqual(2, delta["reader.fetch"]["hits"])

    def test_disabled_metrics_are_empty_and_omitted_from_events(self):
        recording = RecordingInterceptor()
        stream = io.StringIO()
        with closing(connect(interceptors=(recording, TextWriterInterceptor(stream)))) as connection:
            with connection.execute("SELECT 1") as cursor:
                self.assertEqual((1,), cursor.fetchone())
            self.assertEqual(PerformanceSnapshot(), connection.capture_performance_snapshot())
        event = next(event for event in recording.events if event.kind is EventKind.COMMAND_EXECUTED)
        self.assertIsNone(event.performance_metrics)
        self.assertIsNone(event.performance_metrics_delta)
        self.assertNotIn("performance_metrics", stream.getvalue())
