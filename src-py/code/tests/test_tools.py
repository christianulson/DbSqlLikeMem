"""Check CSV import and Python fixture generation from SQLite metadata."""

from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from dbsqllikemem import Column, Database
from dbsqllikemem.csv_reader import load_csv
from dbsqllikemem.generator import generate_fixture



class ToolTests(unittest.TestCase):
    def test_csv_import_is_atomic_for_invalid_records(self):
        with TemporaryDirectory() as directory, Database() as database:
            path = Path(directory) / "items.csv"
            path.write_text("id,label\n1,first\n2,second,extra\n", encoding="utf-8")
            database.add_table("items", Column("id", int), Column("label"))
            with self.assertRaises(ValueError):
                load_csv(database, path, "items", converters={"id": int})
            with database.session() as connection:
                self.assertEqual([], connection.execute("SELECT id FROM items").fetchall())

    def test_generator_recreates_schema_and_rows(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "source.sqlite"
            with closing(sqlite3.connect(path)) as origin, origin:
                origin.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
                origin.execute("CREATE TABLE child (id INTEGER REFERENCES parent(id))")
                origin.execute("INSERT INTO parent VALUES (1)")
                origin.execute("INSERT INTO child VALUES (1)")


            module = {}
            exec(compile(generate_fixture(path, include_rows=True), "<generated fixture>", "exec"), module)
            with module["create_database"]() as database, database.session() as connection:
                self.assertEqual([(1,)], connection.execute("SELECT id FROM child").fetchall())


if __name__ == "__main__":
    unittest.main()
