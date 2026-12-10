"""MySQL JSON aggregate version-gate scenarios."""

from __future__ import annotations

import json
import unittest

from dbsqllikemem.engine import NativeDatabase, UnsupportedFeatureError


class MySqlJsonAggregateTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute("CREATE TABLE users (id INT, name VARCHAR(20))")
        connection.execute(
            "INSERT INTO users VALUES (201, 'Ana'), (202, 'Bia')"
        )

    def test_json_aggregates_reject_mysql_55(self) -> None:
        with NativeDatabase("mysql", version="5.5") as database, database.session() as connection:
            self._seed(connection)
            for sql in (
                "SELECT JSON_OBJECTAGG(id, name) FROM users",
                "SELECT JSON_ARRAYAGG(name) FROM users",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(UnsupportedFeatureError):
                        connection.execute(sql)

    def test_json_objectagg_from_mysql_56(self) -> None:
        with NativeDatabase("mysql", version="5.6") as database, database.session() as connection:
            self._seed(connection)
            value = connection.execute(
                "SELECT JSON_OBJECTAGG(id, name) FROM users"
            ).fetchone()[0]
            self.assertEqual(
                {"201": "Ana", "202": "Bia"},
                json.loads(value),
            )

    def test_json_arrayagg_from_mysql_56(self) -> None:
        with NativeDatabase("mysql", version="5.6") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                '["Ana","Bia"]',
                connection.execute(
                    "SELECT JSON_ARRAYAGG(name) FROM users"
                ).fetchone()[0],
            )

    def test_json_aggregates_remain_available_on_mysql_84(self) -> None:
        with NativeDatabase("mysql", version="8.4") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                {"201": "Ana", "202": "Bia"},
                json.loads(
                    connection.execute(
                        "SELECT JSON_OBJECTAGG(id, name) FROM users"
                    ).fetchone()[0]
                ),
            )
            self.assertEqual(
                '["Ana","Bia"]',
                connection.execute(
                    "SELECT JSON_ARRAYAGG(name) FROM users"
                ).fetchone()[0],
            )


if __name__ == "__main__":
    unittest.main()
