"""MariaDB JSON_TABLE NESTED PATH scenarios ported from the C# tests."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ProgrammingError


class MariaDbJsonTableNestedTests(unittest.TestCase):
    def test_json_table_ordinality_and_typed_paths(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            self.assertEqual(
                [(1, 1, "Ana"), (2, 2, "Bia")],
                connection.execute(
                    "SELECT jt.ord, jt.id, jt.name FROM JSON_TABLE("
                    "'[{\"id\":1,\"name\":\"Ana\"},"
                    "{\"id\":2,\"name\":\"Bia\"}]', "
                    "'$[*]' COLUMNS("
                    "ord FOR ORDINALITY, "
                    "id INT PATH '$.id', "
                    "name VARCHAR(50) PATH '$.name')) jt "
                    "ORDER BY jt.ord"
                ).fetchall(),
            )

    def test_correlated_nested_path_expands_rows(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE orders (id INT, tags TEXT)"
            )
            connection.execute(
                "INSERT INTO orders VALUES "
                "(301, '[{\"id\":1,\"tags\":[\"vip\",\"new\"]},"
                "{\"id\":2,\"tags\":[\"beta\"]}]'), "
                "(302, '[{\"id\":3,\"tags\":[]}]')"
            )
            self.assertEqual(
                [
                    (301, 1, 1, "vip"),
                    (301, 1, 2, "new"),
                    (301, 2, 1, "beta"),
                    (302, 3, None, None),
                ],
                connection.execute(
                    "SELECT o.id AS OrderId, jt.id AS ItemId, "
                    "jt.tag_ord AS TagOrd, jt.tag AS Tag "
                    "FROM orders o, JSON_TABLE(o.tags, '$[*]' COLUMNS("
                    "id INT PATH '$.id', "
                    "NESTED PATH '$.tags[*]' COLUMNS("
                    "tag_ord FOR ORDINALITY, "
                    "tag VARCHAR(20) PATH '$'))) jt "
                    "ORDER BY o.id, jt.id, jt.tag_ord"
                ).fetchall(),
            )

    def test_nested_default_on_empty(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE orders (id INT, tags TEXT)"
            )
            connection.execute(
                "INSERT INTO orders VALUES "
                "(501, '[{\"id\":1,\"tags\":[{\"name\":\"vip\"},{}]},"
                "{\"id\":2,\"tags\":[{\"name\":\"beta\"}]}]')"
            )
            self.assertEqual(
                [
                    (501, 1, 1, "vip"),
                    (501, 1, 2, "fallback"),
                    (501, 2, 1, "beta"),
                ],
                connection.execute(
                    "SELECT o.id AS OrderId, jt.id AS ItemId, "
                    "jt.tag_ord AS TagOrd, jt.tag_name AS TagName "
                    "FROM orders o, JSON_TABLE(o.tags, '$[*]' COLUMNS("
                    "id INT PATH '$.id', "
                    "NESTED PATH '$.tags[*]' COLUMNS("
                    "tag_ord FOR ORDINALITY, "
                    "tag_name VARCHAR(20) PATH '$.name' "
                    "DEFAULT 'fallback' ON EMPTY))) jt "
                    "ORDER BY o.id, jt.id, jt.tag_ord"
                ).fetchall(),
            )

    def test_root_default_on_empty_with_nested(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE orders (id INT, tags TEXT)"
            )
            connection.execute(
                "INSERT INTO orders VALUES "
                "(801, '[{\"tags\":[{\"name\":\"vip\"},"
                "{\"name\":\"new\"}]}]'), "
                "(802, '[{\"id\":2,\"tags\":[{\"name\":\"beta\"}]}]')"
            )
            self.assertEqual(
                [
                    (801, 0, 1, "vip"),
                    (801, 0, 2, "new"),
                    (802, 2, 1, "beta"),
                ],
                connection.execute(
                    "SELECT o.id AS OrderId, jt.item_id AS ItemId, "
                    "jt.tag_ord AS TagOrd, jt.tag_name AS TagName "
                    "FROM orders o, JSON_TABLE(o.tags, '$[*]' COLUMNS("
                    "item_id INT PATH '$.id' DEFAULT '0' ON EMPTY, "
                    "NESTED PATH '$.tags[*]' COLUMNS("
                    "tag_ord FOR ORDINALITY, "
                    "tag_name VARCHAR(20) PATH '$.name'))) jt "
                    "ORDER BY o.id, jt.item_id, jt.tag_ord"
                ).fetchall(),
            )

    def test_root_ordinality_and_exists(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE orders (id INT, tags TEXT)"
            )
            connection.execute(
                "INSERT INTO orders VALUES "
                "(951, '[{\"id\":1,\"tag\":\"vip\"},{\"id\":2}]')"
            )
            self.assertEqual(
                [(951, 1, 1, 1), (951, 2, 2, 0)],
                connection.execute(
                    "SELECT o.id AS OrderId, jt.row_ord AS RowOrd, "
                    "jt.item_id AS ItemId, jt.has_tag AS HasTag "
                    "FROM orders o, JSON_TABLE(o.tags, '$[*]' COLUMNS("
                    "row_ord FOR ORDINALITY, "
                    "item_id INT PATH '$.id', "
                    "has_tag INT EXISTS PATH '$.tag')) jt "
                    "ORDER BY o.id, jt.row_ord"
                ).fetchall(),
            )

    def test_sibling_nested_paths_with_default_on_error(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE orders (id INT, tags TEXT)"
            )
            connection.execute(
                "INSERT INTO orders VALUES "
                "(991, '[{\"id\":1,\"tags\":[{\"name\":\"vip\"},{}],"
                "\"metrics\":[{\"value\":{\"x\":1}},{\"value\":42}]},"
                "{\"id\":2,\"tags\":[{\"name\":\"new\"}],"
                "\"metrics\":[{\"value\":7}]}]')"
            )
            self.assertEqual(
                [
                    (991, 1, None, None, 1, 99),
                    (991, 1, None, None, 2, 42),
                    (991, 1, 1, "vip", None, None),
                    (991, 1, 2, "fallback", None, None),
                    (991, 2, None, None, 1, 7),
                    (991, 2, 1, "new", None, None),
                ],
                connection.execute(
                    "SELECT o.id AS OrderId, jt.item_id AS ItemId, "
                    "jt.tag_ord AS TagOrd, jt.tag_name AS TagName, "
                    "jt.metric_ord AS MetricOrd, jt.tag_value AS TagValue "
                    "FROM orders o, JSON_TABLE(o.tags, 'strict $[*]' COLUMNS("
                    "item_id INT PATH '$.id', "
                    "NESTED PATH '$.tags[*]' COLUMNS("
                    "tag_ord FOR ORDINALITY, "
                    "tag_name VARCHAR(20) PATH '$.name' "
                    "DEFAULT 'fallback' ON EMPTY), "
                    "NESTED PATH '$.metrics[*]' COLUMNS("
                    "metric_ord FOR ORDINALITY, "
                    "tag_value INT PATH '$.value' "
                    "DEFAULT '99' ON ERROR))) jt "
                    "ORDER BY o.id, jt.item_id, jt.tag_ord, jt.metric_ord"
                ).fetchall(),
            )

    def test_null_outer_document_skips_rows(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE orders (id INT, tags TEXT)"
            )
            connection.execute(
                "INSERT INTO orders VALUES (981, NULL), "
                "(982, '[{\"id\":2,\"tags\":[{\"name\":\"beta\"}]}]')"
            )
            self.assertEqual(
                [(982, 2, 1, "beta")],
                connection.execute(
                    "SELECT o.id AS OrderId, jt.item_id AS ItemId, "
                    "jt.tag_ord AS TagOrd, jt.tag_name AS TagName "
                    "FROM orders o, JSON_TABLE(o.tags, '$[*]' COLUMNS("
                    "item_id INT PATH '$.id', "
                    "NESTED PATH '$.tags[*]' COLUMNS("
                    "tag_ord FOR ORDINALITY, "
                    "tag_name VARCHAR(20) PATH '$.name'))) jt "
                    "ORDER BY o.id, jt.item_id, jt.tag_ord"
                ).fetchall(),
            )


    def test_nested_error_on_empty_raises(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE orders (id INT, tags TEXT)"
            )
            connection.execute(
                "INSERT INTO orders VALUES "
                "(601, '[{\"id\":1,\"tags\":[{}]}]')"
            )
            with self.assertRaises(ProgrammingError) as failure:
                connection.execute(
                    "SELECT o.id AS OrderId, jt.item_id AS ItemId, "
                    "jt.tag_name AS TagName "
                    "FROM orders o, JSON_TABLE(o.tags, '$[*]' COLUMNS("
                    "item_id INT PATH '$.id', "
                    "NESTED PATH '$.tags[*]' COLUMNS("
                    "tag_name VARCHAR(20) PATH '$.name' "
                    "ERROR ON EMPTY))) jt ORDER BY o.id, jt.item_id"
                ).fetchall()
            self.assertIn("tag_name", str(failure.exception))

    def test_nested_error_on_error_raises(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE orders (id INT, tags TEXT)"
            )
            connection.execute(
                "INSERT INTO orders VALUES "
                "(701, '[{\"id\":1,\"tags\":[{\"value\":"
                "{\"name\":\"vip\"}},{\"value\":42}]}]')"
            )
            with self.assertRaises(ProgrammingError) as failure:
                connection.execute(
                    "SELECT o.id AS OrderId, jt.item_id AS ItemId, "
                    "jt.tag_ord AS TagOrd, jt.tag_value AS TagValue "
                    "FROM orders o, JSON_TABLE(o.tags, '$[*]' COLUMNS("
                    "item_id INT PATH '$.id', "
                    "NESTED PATH '$.tags[*]' COLUMNS("
                    "tag_ord FOR ORDINALITY, "
                    "tag_value INT PATH '$.value' "
                    "ERROR ON ERROR))) jt ORDER BY o.id, jt.item_id"
                ).fetchall()
            self.assertIn("tag_value", str(failure.exception))

    def test_null_on_empty_and_default_on_error(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            self.assertEqual(
                [(None,)],
                connection.execute(
                    "SELECT jt.title FROM JSON_TABLE("
                    "'[{\"id\":1}]', '$[*]' COLUMNS("
                    "title VARCHAR(50) PATH '$.title' "
                    "NULL ON EMPTY DEFAULT 'fallback' ON ERROR)) jt"
                ).fetchall(),
            )
            self.assertEqual(
                [(99,)],
                connection.execute(
                    "SELECT jt.title FROM JSON_TABLE("
                    "'[{\"title\":{\"x\":1}}]', '$[*]' COLUMNS("
                    "title INT PATH '$.title' "
                    "DEFAULT '99' ON ERROR)) jt"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
