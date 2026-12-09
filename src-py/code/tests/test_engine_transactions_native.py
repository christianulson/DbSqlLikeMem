"""Native DB-API transaction scenarios across every provider profile."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import IsolationLevel, NativeDatabase
from dbsqllikemem.engine import errors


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


class NativeTransactionTests(unittest.TestCase):
    def test_commit_and_rollback(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE events (id INT PRIMARY KEY)")
                    connection.commit()
                    connection.begin()
                    connection.execute("INSERT INTO events VALUES (1)")
                    connection.rollback()
                    self.assertEqual(
                        connection.execute("SELECT id FROM events").fetchall(), []
                    )
                    connection.begin()
                    connection.execute("INSERT INTO events VALUES (2)")
                    connection.commit()
                    self.assertEqual(
                        connection.execute("SELECT id FROM events").fetchall(), [(2,)]
                    )

    def test_savepoint_rollback_and_release(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE events (id INT PRIMARY KEY)")
                    connection.commit()
                    connection.begin()
                    connection.execute("INSERT INTO events VALUES (1)")
                    connection.savepoint("outer")
                    connection.execute("INSERT INTO events VALUES (2)")
                    connection.savepoint("inner")
                    connection.execute("INSERT INTO events VALUES (3)")
                    connection.rollback_to("inner")
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM events ORDER BY id"
                        ).fetchall(),
                        [(1,), (2,)],
                    )
                    if database.dialect.supports_release_savepoint:
                        connection.release("inner")
                    connection.rollback_to("outer")
                    self.assertEqual(
                        connection.execute("SELECT id FROM events").fetchall(), [(1,)]
                    )
                    connection.commit()
                    self.assertEqual(
                        connection.execute("SELECT id FROM events").fetchall(), [(1,)]
                    )

    def test_savepoint_redefinition_and_release(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE events (id INT PRIMARY KEY)")
                    connection.commit()
                    connection.begin()
                    connection.execute("INSERT INTO events VALUES (1)")
                    connection.savepoint("point")
                    connection.execute("INSERT INTO events VALUES (2)")
                    connection.savepoint("POINT")
                    connection.execute("INSERT INTO events VALUES (3)")
                    connection.rollback_to("point")
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM events ORDER BY id"
                        ).fetchall(),
                        [(1,), (2,)],
                    )
                    if database.dialect.supports_release_savepoint:
                        connection.release("point")
                    connection.commit()
                    self.assertEqual(
                        connection.execute(
                            "SELECT id FROM events ORDER BY id"
                        ).fetchall(),
                        [(1,), (2,)],
                    )

    def test_transaction_handle_and_isolation(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    connection.execute("CREATE TABLE events (id INT PRIMARY KEY)")
                    connection.commit()
                    with connection.begin_transaction(
                        IsolationLevel.SERIALIZABLE
                    ) as transaction:
                        self.assertEqual(transaction.isolation, IsolationLevel.SERIALIZABLE)
                        self.assertEqual(
                            connection.current_isolation_level,
                            IsolationLevel.SERIALIZABLE,
                        )
                        connection.execute("INSERT INTO events VALUES (1)")
                        transaction.rollback()
                    self.assertEqual(
                        connection.execute("SELECT id FROM events").fetchall(), []
                    )
                    with connection.begin_transaction(
                        IsolationLevel.READ_COMMITTED
                    ) as transaction:
                        connection.execute("INSERT INTO events VALUES (2)")
                        transaction.commit()
                    self.assertEqual(
                        connection.execute("SELECT id FROM events").fetchall(), [(2,)]
                    )

    def test_close_rolls_back_active_transaction(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database:
                    connection = database.connect()
                    connection.execute("CREATE TABLE events (id INT PRIMARY KEY)")
                    connection.commit()
                    connection.begin()
                    connection.execute("INSERT INTO events VALUES (1)")
                    connection.close()
                    with database.session() as second:
                        self.assertEqual(
                            second.execute("SELECT id FROM events").fetchall(), []
                        )

    def test_textual_transaction_aliases(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE events (id INT PRIMARY KEY)")
            connection.commit()
            connection.execute("BEGIN TRANSACTION")
            connection.execute("INSERT INTO events VALUES (1)")
            connection.execute("SAVEPOINT point")
            connection.execute("INSERT INTO events VALUES (2)")
            connection.execute("ROLLBACK TO SAVEPOINT point")
            connection.execute("COMMIT TRANSACTION")
            self.assertEqual(
                connection.execute("SELECT id FROM events").fetchall(), [(1,)]
            )

    def test_temporary_tables_are_connection_scoped(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database:
                    first = database.connect()
                    second = database.connect()
                    try:
                        first.execute("CREATE TEMPORARY TABLE temp_items (id INT)")
                        first.execute("INSERT INTO temp_items VALUES (1)")
                        second.execute("CREATE TEMPORARY TABLE temp_items (id INT)")
                        second.execute("INSERT INTO temp_items VALUES (2)")
                        self.assertEqual(
                            first.execute("SELECT id FROM temp_items").fetchall(),
                            [(1,)],
                        )
                        self.assertEqual(
                            second.execute("SELECT id FROM temp_items").fetchall(),
                            [(2,)],
                        )
                    finally:
                        first.close()
                    self.assertEqual(
                        second.execute("SELECT id FROM temp_items").fetchall(),
                        [(2,)],
                    )
                    second.close()

    def test_savepoint_argument_and_capability_rules(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database:
                    connection = database.connect()
                    try:
                        connection.begin()
                        connection.execute("CREATE TABLE events (id INT PRIMARY KEY)")
                        connection.savepoint("point")
                        for action in (
                            lambda: connection.savepoint(" "),
                            lambda: connection.rollback_to(" "),
                        ):
                            with self.assertRaises(ValueError) as blank:
                                action()
                            self.assertIn("savepointName", str(blank.exception))
                        with self.assertRaises(errors.ProgrammingError) as missing:
                            connection.rollback_to("unknown")
                        self.assertIn("Savepoint", str(missing.exception))
                        if provider in {"sqlserver", "sqlazure", "oracle"}:
                            with self.assertRaises(errors.NotSupportedError):
                                connection.release("point")
                        else:
                            connection.release("point")
                        connection.rollback()
                    finally:
                        connection.close()


if __name__ == "__main__":
    unittest.main()
