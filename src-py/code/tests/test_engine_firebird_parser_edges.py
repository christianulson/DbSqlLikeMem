"""Firebird parser edge cases: trailing defaults and ROWS ranges."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ParseError, UnsupportedFeatureError


class FirebirdParserEdgeTests(unittest.TestCase):
    def test_procedure_default_before_required_is_rejected(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            with self.assertRaises(ParseError) as failure:
                connection.execute(
                    "CREATE OR ALTER PROCEDURE sp_echo("
                    "IN tenantId INT = 1, IN suffix INT) BEGIN END"
                )
            self.assertIn(
                "default values must be trailing", str(failure.exception)
            )

    def test_function_default_before_required_is_rejected(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            with self.assertRaises(ParseError) as failure:
                connection.execute(
                    "CREATE FUNCTION fn_users("
                    "baseValue INT DEFAULT 1, incrementValue INT) "
                    "RETURNS INT AS BEGIN RETURN baseValue; END"
                )
            self.assertIn(
                "default values must be trailing", str(failure.exception)
            )

    def test_rows_range_selects_inclusive_window(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT)")
            connection.execute(
                "INSERT INTO users VALUES (1), (2), (3), (4), (5)"
            )
            self.assertEqual(
                [(2,), (3,), (4,)],
                connection.execute(
                    "SELECT id FROM users ORDER BY id ROWS 2 TO 4"
                ).fetchall(),
            )
            self.assertEqual(
                [(1,), (2,), (3,)],
                connection.execute(
                    "SELECT id FROM users ORDER BY id ROWS 3"
                ).fetchall(),
            )

    def test_create_sequence_owned_by_is_rejected(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            with self.assertRaises(UnsupportedFeatureError) as failure:
                connection.execute(
                    "CREATE SEQUENCE seq_users START WITH 1 "
                    "INCREMENT BY 1 OWNED BY public.users.id"
                )
            self.assertIn("OWNED BY", str(failure.exception))

    def test_first_skip_row_limit(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT)")
            connection.execute(
                "INSERT INTO users VALUES (1), (2), (3), (4)"
            )
            self.assertEqual(
                [(2,), (3,)],
                connection.execute(
                    "SELECT FIRST 2 SKIP 1 id FROM users ORDER BY id"
                ).fetchall(),
            )

    def test_order_by_nulls_modifier(self) -> None:
        with NativeDatabase("firebird") as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT, name VARCHAR(10))")
            connection.execute(
                "INSERT INTO users VALUES (1, 'b'), (2, NULL), (3, 'a')"
            )
            self.assertEqual(
                [(2,), (3,), (1,)],
                connection.execute(
                    "SELECT id FROM users ORDER BY name NULLS FIRST"
                ).fetchall(),
            )
            self.assertEqual(
                [(3,), (1,), (2,)],
                connection.execute(
                    "SELECT id FROM users ORDER BY name NULLS LAST"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
