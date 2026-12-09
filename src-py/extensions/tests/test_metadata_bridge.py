"""Check the SQLite Explorer bridge response and stdin connection flow."""

from contextlib import closing, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from dbsqllikemem_metadata_bridge import main


class MetadataBridgeTests(unittest.TestCase):
    def test_lists_objects_from_an_ado_net_connection_string_on_stdin(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "source;fixture.sqlite"
            with closing(sqlite3.connect(path)) as sqlite, sqlite:
                sqlite.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
                sqlite.execute("CREATE TABLE child (id INTEGER REFERENCES parent(id))")
                sqlite.execute("CREATE VIEW child_ids AS SELECT id FROM child")

            output = StringIO()
            arguments = ["--operation", "list-objects", "--database-type", "sqlite", "--connection-string-stdin"]
            with patch("sys.stdin", StringIO(f'Data Source="{path}";Mode=ReadOnly')), redirect_stdout(output):
                self.assertEqual(0, main(arguments))

            payload = json.loads(output.getvalue())
            self.assertTrue(payload["success"])
            objects = {obj["name"]: obj for obj in payload["objects"]}
            self.assertEqual("Table", objects["child"]["objectType"])
            self.assertEqual("parent", objects["child"]["foreignKeys"][0]["referencedTable"])
            self.assertEqual("View", objects["child_ids"]["objectType"])

    def test_renders_a_fixture_for_the_native_engine(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "source.sqlite"
            with closing(sqlite3.connect(path)) as sqlite, sqlite:
                sqlite.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT)")
                sqlite.execute("INSERT INTO orders VALUES (1, 'sample')")

            output = StringIO()
            arguments = [
                "--operation",
                "render-fixture",
                "--database-type",
                "sqlite",
                "--connection-string",
                str(path),
                "--engine",
                "native",
            ]
            with redirect_stdout(output):
                self.assertEqual(0, main(arguments))

            payload = json.loads(output.getvalue())
            self.assertTrue(payload["success"])
            self.assertEqual("native", payload["engine"])
            module: dict = {}
            exec(compile(payload["fixture"], "<fixture>", "exec"), module)
            with module["create_database"]() as database, database.session() as connection:
                self.assertEqual("NativeDatabase", type(database).__name__)
                self.assertEqual(
                    connection.execute("SELECT label FROM orders").fetchall(),
                    [("sample",)],
                )
