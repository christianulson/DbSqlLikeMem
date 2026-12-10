"""Oracle temporal keywords, CONVERT and collection cardinality."""

from __future__ import annotations

from datetime import date, datetime
import unittest

from dbsqllikemem.engine import NativeDatabase


class OracleTemporalAndConvertTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
        connection.execute(
            "INSERT INTO users VALUES (1, 'Ana'), (2, 'Bob')"
        )

    def test_sysdate_in_projection_and_where(self) -> None:
        with NativeDatabase("oracle", version="19") as database, database.session() as connection:
            self._seed(connection)
            row = connection.execute(
                "SELECT SYSDATE, SYSTEMDATE, CURRENT_DATE, CURRENT_TIMESTAMP "
                "FROM users WHERE SYSDATE IS NOT NULL AND id = 1"
            ).fetchone()
            self.assertIsInstance(row[0], datetime)
            self.assertIsInstance(row[1], datetime)
            self.assertIsInstance(row[2], date)
            self.assertIsInstance(row[3], datetime)

    def test_convert_returns_source_text(self) -> None:
        with NativeDatabase("oracle", version="19") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [("ABC", "ABC")],
                connection.execute(
                    "SELECT CONVERT('ABC', 'AL32UTF8'), "
                    "CONVERT('ABC', 'AL32UTF8', 'UTF8') "
                    "FROM users WHERE id = 1"
                ).fetchall(),
            )

    def test_cardinality_of_collect(self) -> None:
        with NativeDatabase("oracle", version="19") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(2, ["Ana", "Bob"])],
                connection.execute(
                    "SELECT CARDINALITY(COLLECT(name)), COLLECT(name) "
                    "FROM users"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
