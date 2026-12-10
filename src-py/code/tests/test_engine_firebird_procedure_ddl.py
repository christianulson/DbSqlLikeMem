"""Firebird procedure and trigger DDL scenarios ported from the C# mock."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase
from dbsqllikemem.engine.errors import TableNotFoundError


class FirebirdProcedureDdlTests(unittest.TestCase):
    def test_create_or_alter_procedure_registers_and_calls(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE OR ALTER PROCEDURE sp_echo(IN tenantId INT) BEGIN END"
            )
            procedure = database.database.get_procedure("sp_echo")
            self.assertEqual(("tenantId",), tuple(
                parameter.name for parameter in procedure.required_in
            ))
            cursor = connection.execute("CALL sp_echo(10)")
            self.assertEqual((10,), cursor.procedure_parameters)
            self.assertEqual(0, cursor.rowcount)

    def test_create_or_alter_procedure_allows_defaulted_input(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE OR ALTER PROCEDURE sp_echo(IN tenantId INT = 1) BEGIN END"
            )
            procedure = database.database.get_procedure("sp_echo")
            self.assertEqual((), tuple(procedure.required_in))
            self.assertEqual(1, len(procedure.optional_in))
            self.assertEqual("tenantId", procedure.optional_in[0].name)
            self.assertEqual(1, procedure.optional_in[0].default)
            cursor = connection.execute("CALL sp_echo")
            self.assertEqual((), cursor.procedure_parameters)
            self.assertEqual(0, cursor.rowcount)
            self.assertEqual(
                (5,), connection.execute("CALL sp_echo(5)").procedure_parameters
            )

    def test_alter_procedure_replaces_signature(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE PROCEDURE sp_echo(IN tenantId INT) BEGIN END"
            )
            connection.execute(
                "ALTER PROCEDURE sp_echo(IN tenantId INT, IN suffix INT) BEGIN END"
            )
            procedure = database.database.get_procedure("sp_echo")
            self.assertEqual(
                ("tenantId", "suffix"),
                tuple(parameter.name for parameter in procedure.required_in),
            )
            self.assertEqual(
                (10, 20),
                connection.execute("CALL sp_echo(10, 20)").procedure_parameters,
            )

    def test_recreate_procedure_replaces_signature(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE PROCEDURE sp_echo(IN tenantId INT) BEGIN END"
            )
            connection.execute(
                "RECREATE PROCEDURE sp_echo(IN tenantId INT, IN suffix INT) BEGIN END"
            )
            procedure = database.database.get_procedure("sp_echo")
            self.assertEqual(
                ("tenantId", "suffix"),
                tuple(parameter.name for parameter in procedure.required_in),
            )
            self.assertEqual(
                (10, 20),
                connection.execute("CALL sp_echo(10, 20)").procedure_parameters,
            )

    def test_drop_procedure_removes_definition(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE PROCEDURE sp_echo(IN tenantId INT) BEGIN END"
            )
            connection.execute("DROP PROCEDURE IF EXISTS sp_echo")
            with self.assertRaises(TableNotFoundError):
                connection.execute("CALL sp_echo(10)")
            connection.execute("DROP PROCEDURE IF EXISTS sp_echo")

    def test_drop_procedure_rolls_back_with_transaction(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute(
                "CREATE PROCEDURE sp_tx(IN tenantId INT) BEGIN END"
            )
            connection.commit()
            connection.begin()
            connection.execute("DROP PROCEDURE IF EXISTS sp_tx")
            with self.assertRaises(TableNotFoundError):
                connection.execute("CALL sp_tx(10)")
            connection.rollback()
            self.assertEqual(
                (10,), connection.execute("CALL sp_tx(10)").procedure_parameters
            )

    def test_create_or_alter_trigger_registers_and_inserts(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute(
                "CREATE OR ALTER TRIGGER trg_users_ai AFTER INSERT ON users "
                "BEGIN END"
            )
            triggers = database.database.get_table("users").triggers
            self.assertEqual(("trg_users_ai",), tuple(
                trigger.name for trigger in triggers
            ))
            self.assertEqual(("AFTER",), tuple(
                trigger.timing for trigger in triggers
            ))
            cursor = connection.execute(
                "INSERT INTO users VALUES (3, 'Carol')"
            )
            self.assertEqual(1, cursor.rowcount)
            self.assertEqual(
                [(3, "Carol")],
                connection.execute("SELECT id, name FROM users").fetchall(),
            )

    def test_alter_trigger_replaces_event(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute(
                "CREATE TRIGGER trg_users_ai AFTER INSERT ON users BEGIN END"
            )
            connection.execute(
                "ALTER TRIGGER trg_users_ai BEFORE INSERT ON users BEGIN END"
            )
            triggers = database.database.get_table("users").triggers
            self.assertEqual(("BEFORE",), tuple(
                trigger.timing for trigger in triggers
            ))
            self.assertEqual(1, connection.execute(
                "INSERT INTO users VALUES (3, 'Carol')"
            ).rowcount)
            self.assertEqual(1, len(
                connection.execute("SELECT id FROM users").fetchall()
            ))

    def test_recreate_trigger_replaces_event(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute(
                "CREATE TRIGGER trg_users_ai AFTER INSERT ON users BEGIN END"
            )
            connection.execute(
                "RECREATE TRIGGER trg_users_ai BEFORE INSERT ON users BEGIN END"
            )
            triggers = database.database.get_table("users").triggers
            self.assertEqual(("BEFORE",), tuple(
                trigger.timing for trigger in triggers
            ))
            self.assertEqual(1, connection.execute(
                "INSERT INTO users VALUES (3, 'Carol')"
            ).rowcount)

    def test_drop_trigger_removes_definition(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute(
                "CREATE TRIGGER trg_users_ai AFTER INSERT ON users BEGIN END"
            )
            connection.execute("DROP TRIGGER IF EXISTS trg_users_ai")
            self.assertEqual(
                (),
                tuple(database.database.get_table("users").triggers),
            )
            self.assertEqual(1, connection.execute(
                "INSERT INTO users VALUES (3, 'Carol')"
            ).rowcount)

    def test_drop_trigger_rolls_back_with_transaction(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute(
                "CREATE TRIGGER trg_tx AFTER INSERT ON users BEGIN END"
            )
            connection.commit()
            connection.begin()
            connection.execute("DROP TRIGGER IF EXISTS trg_tx")
            self.assertEqual(
                (),
                tuple(database.database.get_table("users").triggers),
            )
            connection.rollback()
            self.assertEqual(
                ("trg_tx",),
                tuple(
                    trigger.name
                    for trigger in database.database.get_table("users").triggers
                ),
            )
            self.assertEqual(1, connection.execute(
                "INSERT INTO users VALUES (3, 'Carol')"
            ).rowcount)

    def test_drop_trigger_rolls_back_trigger_execution(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
            connection.execute("CREATE TABLE audit_log (id INT)")
            connection.execute(
                "CREATE TRIGGER trg_tx AFTER INSERT ON users "
                "BEGIN INSERT INTO audit_log VALUES (NEW.id); END"
            )
            connection.commit()
            connection.begin()
            connection.execute("DROP TRIGGER IF EXISTS trg_tx")
            connection.execute("INSERT INTO users VALUES (1, 'Ana')")
            self.assertEqual(
                [], connection.execute("SELECT id FROM audit_log").fetchall()
            )
            connection.rollback()
            connection.execute("INSERT INTO users VALUES (2, 'Bia')")
            self.assertEqual(
                [(2,)], connection.execute("SELECT id FROM audit_log").fetchall()
            )


if __name__ == "__main__":
    unittest.main()
