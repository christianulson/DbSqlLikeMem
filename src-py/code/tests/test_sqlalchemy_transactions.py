"""Cover SQLAlchemy savepoint creation before its first write."""

import importlib.util
import unittest

from dbsqllikemem import Column, Database
from dbsqllikemem.integrations import sqlalchemy_engine
from dbsqllikemem.interception import EventKind, RecordingInterceptor


@unittest.skipUnless(importlib.util.find_spec("sqlalchemy") is not None, "requires the SQLAlchemy extra")
class SqlAlchemyTransactionTests(unittest.TestCase):
    def test_releasing_first_nested_transaction_does_not_commit_parent(self):
        with Database() as database:
            database.add_table("events", Column("id", int))
            with sqlalchemy_engine(database) as engine, engine.connect() as connection:
                with connection.begin_nested():
                    connection.exec_driver_sql("INSERT INTO events VALUES (1)")
                connection.rollback()
            with database.session() as reader, reader.execute("SELECT id FROM events") as cursor:
                self.assertEqual([], cursor.fetchall())

    def test_interceptors_are_reused_for_each_driver_connection(self):
        recording = RecordingInterceptor()
        with Database() as database, sqlalchemy_engine(
            database, interceptors=iter([recording]), performance_metrics=True,
        ) as engine:
            for _ in range(2):
                with engine.connect() as connection:
                    self.assertEqual(1, connection.exec_driver_sql("SELECT 1").scalar_one())
        executed = [
            event for event in recording.events
            if event.kind is EventKind.COMMAND_EXECUTED and event.sql == "SELECT 1"
        ]
        self.assertEqual(2, len(executed))
        self.assertNotEqual(executed[0].connection_id, executed[1].connection_id)
        for event in executed:
            self.assertEqual(1, event.performance_metrics_delta.as_dict()["sql.execute"]["hits"])
