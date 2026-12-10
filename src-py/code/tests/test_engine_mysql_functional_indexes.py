"""MySQL functional-index scenarios ported from the C# compatibility tests."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ParseError


class MySqlFunctionalIndexTests(unittest.TestCase):
    def test_upper_functional_index_creates_and_finds(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE documents (id INT PRIMARY KEY, title VARCHAR(200))"
            )
            connection.execute(
                "CREATE INDEX idx_upper_title ON documents ((UPPER(title)))"
            )
            table = database.database.get_table("documents")
            index = table.try_get_index("idx_upper_title")
            self.assertIsNotNone(index)
            self.assertEqual(1, len(index.expressions))
            connection.execute(
                "INSERT INTO documents VALUES (1, 'Hello World')"
            )
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT id FROM documents WHERE UPPER(title) = 'HELLO WORLD'"
                ).fetchall(),
            )

    def test_concat_functional_index_creates_and_evaluates(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE users ("
                "id INT PRIMARY KEY, first_name VARCHAR(20), last_name VARCHAR(20))"
            )
            connection.execute(
                "CREATE INDEX idx_full_name ON users "
                "((CONCAT(first_name, ' ', last_name)))"
            )
            table = database.database.get_table("users")
            index = table.try_get_index("idx_full_name")
            self.assertIsNotNone(index)
            self.assertEqual(1, len(index.expressions))
            connection.execute(
                "INSERT INTO users VALUES (1, 'John', 'Doe')"
            )
            self.assertEqual(
                [("John Doe",)],
                connection.execute(
                    "SELECT CONCAT(first_name, ' ', last_name) FROM users"
                ).fetchall(),
            )

    def test_json_path_array_functional_index_creates(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE test_entities ("
                "id BINARY(16) PRIMARY KEY, entities JSON, "
                "content JSON NOT NULL, timestamp_utc DATETIME(6) NOT NULL)"
            )
            connection.execute(
                "CREATE INDEX idx_entities ON test_entities "
                "((CAST(entities->'$[*].name' AS CHAR(255) ARRAY)))"
            )
            table = database.database.get_table("test_entities")
            index = table.try_get_index("idx_entities")
            self.assertIsNotNone(index)
            self.assertEqual(1, len(index.expressions))

    def test_json_extract_array_functional_index_creates(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE test_entities (id INT PRIMARY KEY, entities JSON)"
            )
            connection.execute(
                "CREATE INDEX idx_entities ON test_entities "
                "((CAST(json_extract(entities, _utf8mb4'$[*].name') "
                "AS CHAR(255) ARRAY)))"
            )
            table = database.database.get_table("test_entities")
            self.assertIsNotNone(table.try_get_index("idx_entities"))
            connection.execute(
                "INSERT INTO test_entities VALUES (1, '{\"name\":\"Alice\"}')"
            )
            self.assertEqual(
                [(["Alice"],)],
                connection.execute(
                    "SELECT CAST(json_extract(entities, _utf8mb4'$.name') "
                    "AS CHAR(255) ARRAY) FROM test_entities"
                ).fetchall(),
            )

    def test_json_extract_scalar_cast_functional_index_creates(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE test_entities (id INT PRIMARY KEY, entities JSON)"
            )
            connection.execute(
                "CREATE INDEX idx_entities ON test_entities "
                "((CAST(json_extract(entities, _utf8mb4'$.name') AS CHAR(255))))"
            )
            table = database.database.get_table("test_entities")
            self.assertIsNotNone(table.try_get_index("idx_entities"))
            connection.execute(
                "INSERT INTO test_entities VALUES (1, '{\"name\":\"Alice\"}')"
            )
            self.assertEqual(
                [("Alice",)],
                connection.execute(
                    "SELECT CAST(json_extract(entities, _utf8mb4'$.name') "
                    "AS CHAR(255)) FROM test_entities"
                ).fetchall(),
            )

    def test_charset_introducer_array_functional_index_creates(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE episodic_memories "
                "(id INT PRIMARY KEY, entities VARCHAR(200))"
            )
            connection.execute(
                "CREATE INDEX ix_entities_name ON episodic_memories "
                "((cast(json_extract(`entities`, _cp850'$[*].name') "
                "as char(255) array)))"
            )
            table = database.database.get_table("episodic_memories")
            self.assertIsNotNone(table.try_get_index("ix_entities_name"))

    def test_version_84_creates_functional_index(self) -> None:
        with NativeDatabase("mysql", version="8.4") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE test (id INT PRIMARY KEY, name VARCHAR(100))"
            )
            connection.execute(
                "CREATE INDEX ix_upper ON test ((UPPER(name)))"
            )
            table = database.database.get_table("test")
            self.assertIsNotNone(table.try_get_index("ix_upper"))

    def test_array_cast_is_mysql_specific(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE documents (id INT PRIMARY KEY, title VARCHAR(100))"
            )
            with self.assertRaises(ParseError):
                connection.execute(
                    "CREATE INDEX idx_upper ON documents "
                    "((CAST(title AS CHAR(255) ARRAY)))"
                )


if __name__ == "__main__":
    unittest.main()
