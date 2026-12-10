"""MySQL UPDATE ... FROM ... JOIN dialect-gate scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, UnsupportedFeatureError

UPDATE_SQL = (
    "UPDATE u SET u.total = s.total FROM users u "
    "JOIN (SELECT userid, SUM(amount) AS total FROM orders "
    "GROUP BY userid) s ON s.userid = u.id"
)


class MySqlUpdateFromJoinTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute(
            "CREATE TABLE users (id INT, total DECIMAL(10,2))"
        )
        connection.execute("INSERT INTO users VALUES (1, NULL)")
        connection.execute(
            "CREATE TABLE orders (userid INT, amount DECIMAL(10,2))"
        )
        connection.execute("INSERT INTO orders VALUES (1, 10)")

    def test_mysql_and_mariadb_reject_update_from_join(self) -> None:
        for provider in ("mysql", "mariadb"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    self._seed(connection)
                    with self.assertRaises(UnsupportedFeatureError) as failure:
                        connection.execute(UPDATE_SQL)
                    self.assertIn(
                        "UPDATE ... FROM ... JOIN", str(failure.exception)
                    )
                    self.assertEqual(
                        [(None,)],
                        connection.execute(
                            "SELECT total FROM users"
                        ).fetchall(),
                    )

    def test_postgres_and_sqlserver_accept_update_from_join(self) -> None:
        for provider in ("postgresql", "sqlserver", "sqlazure"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    self._seed(connection)
                    self.assertEqual(1, connection.execute(UPDATE_SQL).rowcount)
                    self.assertEqual(
                        [(10,)],
                        connection.execute(
                            "SELECT total FROM users"
                        ).fetchall(),
                    )


if __name__ == "__main__":
    unittest.main()
