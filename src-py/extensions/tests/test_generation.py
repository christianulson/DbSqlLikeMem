"""Port the Explorer's planning, filename and template scenarios."""

from contextlib import closing, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from dbsqllikemem import Database
from dbsqllikemem_explorer_core.cli import main
from dbsqllikemem_explorer_core.generation import ObjectMapping, build_plan, write_plan
from dbsqllikemem_explorer_core.sqlite_metadata import SchemaObject


class GenerationTests(unittest.TestCase):
    def test_reports_missing_mapping_before_rendering_any_selected_objects(self):
        selected = (
            SchemaObject("main", "orders", "Table", ("CREATE TABLE orders(id INT)",)),
            SchemaObject("main", "order_ids", "View", ("CREATE VIEW order_ids AS SELECT id FROM orders",)),
        )
        plan = build_plan(selected, {"table": ObjectMapping(Path("."))}, database_type="sqlite", database_name="sample")
        self.assertEqual(("View",), plan.missing_mappings)
        self.assertEqual((), plan.files)
        with self.assertRaisesRegex(ValueError, "Missing mappings"):
            write_plan(plan)

    def test_applies_filename_and_content_tokens_case_insensitively(self):
        selected = (SchemaObject("sales", "order_items", "Table", ()),)
        mapping = ObjectMapping(
            Path("."), "{schema}.{namepascal}.py",
            "# {{ClassName}} {{OBJECTNAME}} {{Namespace}} {{DatabaseName}}\n", "fixtures",
        )
        plan = build_plan(selected, {"Table": mapping}, database_type="sqlite", database_name="sample")
        artifact, = plan.files
        self.assertEqual("sales.OrderItems.py", artifact.path.name)
        self.assertIn("# DBSqlLikeMem:Object=order_items", artifact.content)
        self.assertIn("# OrderItemsTableFactory order_items fixtures sample", artifact.content)

    def test_rejects_destinations_that_escape_or_collide(self):
        selected = (SchemaObject("first", "events", "Table", ()), SchemaObject("second", "events", "Table", ()))
        for pattern, message in (("../{name}.py", "Invalid generated file"), ("{name}.py", "Multiple objects")):
            with self.subTest(pattern=pattern), self.assertRaisesRegex(ValueError, message):
                mapping = ObjectMapping(Path("."), pattern)
                build_plan(selected, {"Table": mapping}, database_type="sqlite", database_name="sample")

    def test_explorer_plans_and_writes_an_object_factory_with_its_index_and_trigger(self):
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            source = folder / "source.sqlite"
            output = folder / "fixtures"
            with closing(sqlite3.connect(source)) as connection, connection:
                connection.executescript(
                    "CREATE TABLE orders (id INTEGER PRIMARY KEY, label TEXT);"
                    "CREATE INDEX orders_by_label ON orders(label);"
                    "CREATE TRIGGER normalize_order AFTER INSERT ON orders "
                    "BEGIN UPDATE orders SET label = upper(label) WHERE id = new.id; END;"
                    "CREATE VIEW order_ids AS SELECT id FROM orders;"
                )
            options = [str(source), "--output", str(output), "--object", "orders"]
            with redirect_stdout(StringIO()) as preview:
                self.assertEqual(0, main(["plan", *options]))
                expected = json.loads(preview.getvalue())["files"]
            self.assertFalse(output.exists())
            with redirect_stdout(StringIO()) as result:
                self.assertEqual(0, main(["generate", *options]))
                self.assertEqual(expected, json.loads(result.getvalue())["files"])
            artifact, = (Path(path) for path in expected)
            factory = {}
            exec(compile(artifact.read_bytes(), str(artifact), "exec"), factory)
            with Database() as database, database.session() as connection:
                factory["create"](connection)
                connection.execute("INSERT INTO orders VALUES (1, 'sample')").close()
                with connection.execute("SELECT label FROM orders") as cursor:
                    self.assertEqual([("SAMPLE",)], cursor.fetchall())
                with connection.execute("SELECT name FROM pragma_index_list('orders')") as cursor:
                    self.assertEqual([("orders_by_label",)], cursor.fetchall())

    def test_generates_table_and_view_factories_that_run_on_the_native_engine(self):
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            source = folder / "source.sqlite"
            output = folder / "fixtures"
            with closing(sqlite3.connect(source)) as connection, connection:
                connection.executescript(
                    "CREATE TABLE products (id INTEGER PRIMARY KEY, label TEXT);"
                    "CREATE VIEW product_names AS SELECT label FROM products;"
                )
            options = [
                str(source),
                "--output",
                str(output),
                "--object",
                "products",
                "--object",
                "product_names",
            ]
            with redirect_stdout(StringIO()) as preview:
                self.assertEqual(0, main(["plan", *options]))
                expected = json.loads(preview.getvalue())["files"]
            self.assertEqual(2, len(expected))
            with redirect_stdout(StringIO()):
                self.assertEqual(0, main(["generate", *options]))
            factories = {}
            for path in expected:
                artifact = Path(path)
                factory = {}
                exec(compile(artifact.read_bytes(), str(artifact), "exec"), factory)
                factories[artifact.name] = factory
            table_factory = next(
                factory for name, factory in factories.items() if "Products" in name
            )
            view_factory = next(
                factory for name, factory in factories.items() if "ProductNames" in name
            )
            with Database(engine="native") as database, database.session() as connection:
                table_factory["create"](connection)
                connection.execute("INSERT INTO products VALUES (1, 'sample')").close()
                view_factory["create"](connection)
                with connection.execute("SELECT label FROM product_names") as cursor:
                    self.assertEqual([("sample",)], cursor.fetchall())
