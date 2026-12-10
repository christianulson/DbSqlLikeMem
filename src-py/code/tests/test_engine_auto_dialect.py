"""Auto dialect shared syntax scenarios."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import unittest

from dbsqllikemem.engine import NativeDatabase, ProgrammingError


class AutoDialectSyntaxTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute(
            "CREATE TABLE users (id INT, name VARCHAR(20))"
        )
        connection.execute(
            "INSERT INTO users VALUES (1, 'Robert'), (2, 'Rupert')"
        )

    def test_top_and_fetch_first_pagination(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT TOP 1 id FROM users ORDER BY id"
                ).fetchall(),
            )
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT id FROM users ORDER BY id "
                    "FETCH FIRST 1 ROWS ONLY"
                ).fetchall(),
            )

    def test_insert_select_top(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            connection.execute("CREATE TABLE target (id INT)")
            connection.execute(
                "INSERT INTO target SELECT TOP 1 id FROM users ORDER BY id"
            )
            self.assertEqual(
                [(1,)],
                connection.execute("SELECT id FROM target").fetchall(),
            )

    def test_ilike_and_member_of(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT id FROM users WHERE name ILIKE 'rob%'"
                ).fetchall(),
            )
            self.assertEqual(
                [(1, 0)],
                connection.execute(
                    "SELECT 'a' MEMBER OF ('[\"a\",\"b\"]'), "
                    "'z' MEMBER OF ('[\"a\",\"b\"]')"
                ).fetchall(),
            )

    def test_shared_date_add_families(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            expected = datetime(2024, 1, 12)
            for sql in (
                "SELECT DATE_ADD('2024-01-10', INTERVAL 2 DAY)",
                "SELECT DATEADD(DAY, 2, '2024-01-10')",
                "SELECT TIMESTAMPADD(DAY, 2, '2024-01-10')",
            ):
                with self.subTest(sql=sql):
                    self.assertEqual(
                        [(expected,)],
                        connection.execute(sql).fetchall(),
                    )

    def test_shared_json_functions_and_returning_number(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self.assertEqual(
                [("acme",)],
                connection.execute(
                    "SELECT JSON_EXTRACT("
                    "'{\"tenant\":\"acme\"}', '$.tenant')"
                ).fetchall(),
            )
            self.assertEqual(
                [("acme",)],
                connection.execute(
                    "SELECT JSON_VALUE("
                    "'{\"tenant\":\"acme\"}', '$.tenant')"
                ).fetchall(),
            )
            self.assertEqual(
                [(Decimal(42),)],
                connection.execute(
                    "SELECT JSON_VALUE("
                    "'{\"tenantId\":42}', '$.tenantId' RETURNING NUMBER)"
                ).fetchall(),
            )

    def test_shared_string_aggregate_families(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20))"
            )
            connection.execute(
                "INSERT INTO users VALUES "
                "(1, 'Ana'), (2, 'Bia'), (3, 'Caio')"
            )
            self.assertEqual(
                [("Ana|Bia|Caio",)],
                connection.execute(
                    "SELECT GROUP_CONCAT(name, '|') FROM users"
                ).fetchall(),
            )
            self.assertEqual(
                [("Ana|Bia|Caio",)],
                connection.execute(
                    "SELECT GROUP_CONCAT(DISTINCT name ORDER BY name "
                    "SEPARATOR '|') FROM users"
                ).fetchall(),
            )
            self.assertEqual(
                [("Ana|Bia|Caio",)],
                connection.execute(
                    "SELECT STRING_AGG(name, '|') FROM users"
                ).fetchall(),
            )
            self.assertEqual(
                [("Caio|Bia|Ana",)],
                connection.execute(
                    "SELECT LISTAGG(name, '|') WITHIN GROUP "
                    "(ORDER BY name DESC) FROM users"
                ).fetchall(),
            )

    def test_sql_calc_found_rows_batch(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            cursor = connection.execute(
                "SELECT SQL_CALC_FOUND_ROWS name FROM users "
                "ORDER BY id LIMIT 1; SELECT FOUND_ROWS();"
            )
            self.assertEqual([("Robert",)], cursor.fetchall())
            self.assertTrue(cursor.nextset())
            self.assertEqual([(2,)], cursor.fetchall())

    def test_scalar_openjson_subset(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self.assertEqual(
                [('{"tenant":"acme","region":"sa"}',)],
                connection.execute(
                    "SELECT OPENJSON("
                    "'{\"tenant\":\"acme\",\"region\":\"sa\"}')"
                ).fetchall(),
            )
            self.assertEqual(
                [(None,)],
                connection.execute("SELECT OPENJSON(NULL)").fetchall(),
            )

    def test_conditional_and_null_substitute_helpers(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self.assertEqual(
                [("yes", "no", "fallback", "fallback", "fallback", None)],
                connection.execute(
                    "SELECT IF(1 = 1, 'yes', 'no'), "
                    "IIF(1 = 0, 'yes', 'no'), "
                    "IFNULL(NULL, 'fallback'), "
                    "ISNULL(NULL, 'fallback'), "
                    "NVL(NULL, 'fallback'), "
                    "NULLIF('same', 'same')"
                ).fetchall(),
            )

    def test_dml_returning(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(3, "Returning Auto")],
                connection.execute(
                    "INSERT INTO users (id, name) VALUES "
                    "(3, 'Returning Auto') "
                    "RETURNING id, name AS user_name"
                ).fetchall(),
            )
            self.assertEqual(
                [(3, "Returning Updated")],
                connection.execute(
                    "UPDATE users SET name = 'Returning Updated' "
                    "WHERE id = 3 RETURNING id, name"
                ).fetchall(),
            )
            self.assertEqual(
                [(3,)],
                connection.execute(
                    "DELETE FROM users WHERE id = 3 RETURNING id"
                ).fetchall(),
            )

    def test_alter_table_add_column_and_not_null_gate(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            connection.execute("ALTER TABLE users ADD COLUMN age INT")
            self.assertEqual(
                [(1, None), (2, None)],
                connection.execute(
                    "SELECT id, age FROM users ORDER BY id"
                ).fetchall(),
            )
            with self.assertRaises(ProgrammingError):
                connection.execute(
                    "ALTER TABLE users ADD COLUMN required INT NOT NULL"
                )

    def test_sysdate_and_bracket_identifiers(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            row = connection.execute("SELECT SYSDATE FROM users").fetchone()
            self.assertIsInstance(row[0], datetime)
            self.assertEqual(
                [("Robert",)],
                connection.execute(
                    "SELECT [name] FROM users WHERE [id] = 1"
                ).fetchall(),
            )
            self.assertEqual(
                [
                    (
                        '{"users": [{"User": {"Id": 1, '
                        '"Name": "Robert"}}, {"User": {"Id": 2, '
                        '"Name": "Rupert"}}]}',
                    )
                ],
                connection.execute(
                    "SELECT id AS [User.Id], name AS [User.Name] "
                    "FROM users ORDER BY id FOR JSON PATH, ROOT('users')"
                ).fetchall(),
            )

    def test_sequence_and_changes_helpers(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            connection.execute(
                "CREATE SEQUENCE seq_x START WITH 10 INCREMENT BY 5"
            )
            self.assertEqual(
                [(10,)],
                connection.execute(
                    "SELECT NEXT VALUE FOR seq_x"
                ).fetchall(),
            )
            self.assertEqual(
                [(10,)],
                connection.execute(
                    "SELECT PREVIOUS VALUE FOR seq_x"
                ).fetchall(),
            )
            connection.execute("CREATE TABLE t (id INT)")
            connection.execute("INSERT INTO t VALUES (1), (2)")
            connection.execute("UPDATE t SET id = id + 1")
            self.assertEqual(
                [(2,)],
                connection.execute("SELECT CHANGES()").fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
