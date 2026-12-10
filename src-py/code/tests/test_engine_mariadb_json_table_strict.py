"""MariaDB JSON_TABLE strict root/nested path scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ProgrammingError


class MariaDbJsonTableStrictTests(unittest.TestCase):
    def test_strict_root_path_missing_throws(self) -> None:
        with NativeDatabase("mariadb", version="10.6") as database, database.session() as connection:
            with self.assertRaises(ProgrammingError) as failure:
                connection.execute(
                    "SELECT jt.Id FROM JSON_TABLE("
                    "'[{\"id\":1}]', 'strict $.items[*]' COLUMNS("
                    "Id INT PATH '$.id')) jt"
                ).fetchall()
            self.assertIn("strict path", str(failure.exception))

    def test_correlated_strict_root_path_missing_throws(self) -> None:
        with NativeDatabase("mariadb", version="10.6") as database, database.session() as connection:
            connection.execute("CREATE TABLE orders (id INT, tags TEXT)")
            connection.execute(
                "INSERT INTO orders VALUES "
                "(1001, '[{\"items\":[{\"id\":1}]}]'), "
                "(1002, '[{\"id\":2}]')"
            )
            with self.assertRaises(ProgrammingError) as failure:
                connection.execute(
                    "SELECT o.id, jt.item_id FROM orders o, "
                    "JSON_TABLE(o.tags, 'strict $.items[*]' COLUMNS("
                    "item_id INT PATH '$.id')) jt "
                    "ORDER BY o.id, jt.item_id"
                ).fetchall()
            self.assertIn("strict path", str(failure.exception))

    def test_nested_strict_missing_returns_null_complement(self) -> None:
        with NativeDatabase("mariadb", version="10.6") as database, database.session() as connection:
            connection.execute("CREATE TABLE orders (id INT, tags TEXT)")
            connection.execute(
                "INSERT INTO orders VALUES "
                "(801, '[{\"id\":1,\"tags\":[{\"name\":\"vip\"}]},"
                "{\"id\":2}]')"
            )
            self.assertEqual(
                [(801, 1, None), (801, 2, None)],
                connection.execute(
                    "SELECT o.id, jt.item_id, jt.tag_name "
                    "FROM orders o, JSON_TABLE(o.tags, '$[*]' COLUMNS("
                    "item_id INT PATH '$.id', "
                    "NESTED PATH 'strict $.tags[*]' COLUMNS("
                    "tag_name VARCHAR(20) PATH '$'))) jt "
                    "ORDER BY o.id, jt.item_id"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
