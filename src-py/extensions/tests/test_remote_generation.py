"""Exercise remote Explorer selection, planning and generated object definitions."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from dbsqllikemem import Column, Database, OperationalError, ProcedureError
from dbsqllikemem.catalog_generator import apply_catalog_object
from dbsqllikemem_explorer_core.catalog import CatalogError, CatalogReference
from dbsqllikemem_explorer_core.cli import main
from dbsqllikemem_explorer_core.generation import ObjectMapping, REMOTE_TEMPLATE, build_plan
from dbsqllikemem_explorer_core.remote_generation import read_remote_definitions


def _column(name="id"):
    return {"columnname": name, "datatype": "integer", "ordinal": 1, "isnullable": "NO"}


class FixtureCatalog:
    provider = "postgresql"

    def __init__(self, objects):
        self.objects = tuple(objects)
        self.read = []

    def references(self, database):
        return self.objects

    def table_metadata(self, reference, **options):
        self.read.append(reference)
        assert options == {"include_triggers": False, "include_index_expressions": True}
        return {
            "object_columns": [_column()],
            "primary_key": [],
            "foreign_keys": [],
            "indexes": [] if reference.kind == "View" else [
                {"indexname": "by_id", "columnname": "id", "seq": 1},
            ],
        }

    def sequence_metadata(self, reference):
        self.read.append(reference)
        return [{"startvalue": 4, "currentvalue": 10, "incrementby": 2}]

    def query(self, key, **parameters):
        self.read.append((key, parameters))
        if key == "routine_metadata":
            return []
        return [
            {"parametername": "level", "datatype": "integer", "ordinal": 3, "parametermode": "IN", "defaultvalue": "1"},
            {"parametername": "amount", "datatype": "integer", "ordinal": 2, "parametermode": "INOUT"},
            {"parametername": "result", "datatype": "integer", "ordinal": 4, "parametermode": "OUT"},
            {"parametername": "code", "datatype": "integer", "ordinal": 0, "parametermode": "RETURN"},
            {"parametername": "identifier", "datatype": "integer", "ordinal": 1, "parametermode": "IN"},
        ]


def _factory(definition):
    mapping = ObjectMapping(Path("."), template=REMOTE_TEMPLATE)
    plan = build_plan([definition], {definition.object_type: mapping}, database_type="postgresql", database_name="demo")
    module = {}
    exec(compile(plan.files[0].content, "<generated object>", "exec"), module)
    return module


class RemoteGenerationTests(unittest.TestCase):
    def test_independent_tables_in_one_schema_can_share_the_source_index_name(self):
        first = CatalogReference("sales", "orders", "Table")
        second = CatalogReference("sales", "items", "Table")
        ignored = CatalogReference("private", "events", "Table")
        reader = FixtureCatalog([first, second, ignored])
        first_definition, = read_remote_definitions(reader, objects=("sales.orders",), version="17")
        second_definition, = read_remote_definitions(reader, objects=("items",), schemas=("sales",))
        self.assertEqual([first, second], reader.read)
        with Database("postgresql", "17") as database, database.session() as connection:
            _factory(first_definition)["create"](connection)
            _factory(second_definition)["create"](connection)
            connection.execute("INSERT INTO sales.items VALUES (12)").close()
            with connection.execute("SELECT id FROM sales.items") as cursor:
                self.assertEqual([(12,)], cursor.fetchall())
            with connection.execute("SELECT name FROM sales.sqlite_schema WHERE type = 'index'") as cursor:
                self.assertEqual({"idx_6_orders_by_id", "idx_5_items_by_id"}, {name for name, in cursor.fetchall()})

    def test_view_sequence_and_procedure_factories_use_mock_contracts(self):
        view = CatalogReference("sales", "order_numbers", "View")
        sequence = CatalogReference("sales", "numbers", "Sequence")
        procedure = CatalogReference("sales", "calculate", "Procedure")
        reader = FixtureCatalog([view, sequence, procedure])
        templates = {obj.object_type: _factory(obj) for obj in read_remote_definitions(reader)}
        with Database("postgresql") as database, database.session() as connection:
            for module in templates.values():
                module["create"](connection)
            self.assertIn("view exposed as a table", templates["View"]["FIXTURE_NOTES"][0])
            self.assertEqual(12, connection.next_value("sales.numbers"))
            self.assertEqual(14, connection.next_value("sales.numbers"))
            connection.execute("INSERT INTO sales.order_numbers VALUES (9)").close()
            with connection.execute("SELECT id FROM sales.order_numbers") as cursor:
                self.assertEqual([(9,)], cursor.fetchall())
            with connection.cursor() as cursor:
                result = cursor.callproc("sales.calculate", {"identifier": 3, "amount": 7, "result": None, "code": None})
                self.assertEqual((3, 7, 0, 0), result)
                with self.assertRaisesRegex(ProcedureError, "Missing IN parameter"):
                    cursor.callproc("sales.calculate", {"identifier": 3, "result": None})

    def test_function_factory_compiles_the_catalog_expression_and_optional_parameters(self):
        reference = CatalogReference("sales", "adjust", "Function")
        reader = FixtureCatalog([reference])
        metadata = [{"bodysql": "SELECT $1 + increment;", "returntypesql": "integer"}]
        parameters = [
            {"parametername": "return", "unnamedparameter": True, "datatype": "integer", "ordinal": 1, "parametermode": "IN"},
            {"parametername": "increment", "datatype": "integer", "ordinal": 2, "parametermode": "IN", "defaultvalue": "2"},
        ]
        with patch.object(reader, "query", side_effect=[metadata, parameters]):
            definition, = read_remote_definitions(reader, objects=("sales.adjust",), version="17")
        factory = _factory(definition)["create"]
        with Database("postgresql", "17") as database, database.session() as connection:
            factory(connection)
            with connection.execute("SELECT sales.adjust(%s), sales.adjust(%s, %s)", (40, 40, 3)) as cursor:
                self.assertEqual((42, 43), cursor.fetchone())

    def test_procedural_function_body_is_rejected_with_object_context(self):
        reference = CatalogReference("sales", "adjust", "Function")
        reader = FixtureCatalog([reference])
        metadata = [{"bodysql": "BEGIN SET counter = 5; RETURN 8; END", "returntypesql": "integer"}]
        with patch.object(reader, "query", side_effect=[metadata, []]):
            with self.assertRaisesRegex(CatalogError, r"'sales[.]adjust' [(]Function[)]"):
                read_remote_definitions(reader)

    def test_apply_preserves_an_outer_transaction_when_object_ddl_fails(self):
        with Database("postgresql") as database:
            database.add_table("existing", Column("id", int))
            with database.session() as connection:
                with connection.begin_transaction() as transaction:
                    connection.execute("INSERT INTO existing VALUES (1)").close()
                    with self.assertRaises(OperationalError):
                        apply_catalog_object(connection, "postgresql", (), (
                            "CREATE TABLE new_object(id INTEGER)",
                            "CREATE INDEX index_failure ON new_object(undefined_column)",
                        ), ())
                    self.assertTrue(transaction.active)
                    with connection.execute("SELECT name FROM sqlite_schema WHERE name = 'new_object'") as cursor:
                        self.assertEqual([], cursor.fetchall())
                    with connection.execute("SELECT id FROM existing") as cursor:
                        self.assertEqual([(1,)], cursor.fetchall())
                    transaction.rollback()

    def test_cli_reads_credentials_from_stdin_and_previews_before_writing(self):
        reader = FixtureCatalog([CatalogReference("sales", "items", "Table")])
        definitions = read_remote_definitions(reader, objects=("sales.items",))
        credentials = "Host=live.example;Database=demo;Password=sample-secret"
        with TemporaryDirectory() as directory:
            output = Path(directory) / "fixtures"
            argv = ["--provider", "npgsql", "--schema", "sales", "--object", "sales.items",
                    "--output", str(output), "--connection-string-stdin"]
            with patch("dbsqllikemem_explorer_core.cli.load_remote_definitions", return_value=("demo", definitions)) as read:
                with patch("sys.stdin", StringIO(credentials + "\r\n")), redirect_stdout(StringIO()) as preview:
                    self.assertEqual(0, main(["plan", *argv]))
                read.assert_called_once_with(
                    "postgresql", credentials, database_name="", version=None, schemas=["sales"], objects=["sales.items"],
                )
                paths = json.loads(preview.getvalue())["files"]
                self.assertFalse(output.exists())
                with patch("sys.stdin", StringIO(credentials)), redirect_stdout(StringIO()) as generated:
                    self.assertEqual(0, main(["generate", *argv]))
                self.assertEqual(paths, json.loads(generated.getvalue())["files"])
                artifact, = map(Path, paths)
                self.assertNotIn("sample-secret", artifact.read_text(encoding="utf-8"))

    def test_metadata_error_names_the_object_and_leaves_the_output_directory_absent(self):
        reader = FixtureCatalog([CatalogReference("sales", "orders", "Table")])
        native = Mock()
        with TemporaryDirectory() as directory, redirect_stderr(StringIO()) as failure:
            output = Path(directory) / "fixtures"
            with (
                patch("sys.stdin", StringIO("Host=demo")),
                patch("dbsqllikemem_explorer_core.remote_generation.connect_catalog", return_value=(native, "format", "demo")),
                patch("dbsqllikemem_explorer_core.remote_generation.CatalogReader", return_value=reader),
                patch.object(reader, "table_metadata", side_effect=CatalogError("private driver details")),
            ):
                self.assertEqual(1, main([
                    "generate", "--provider", "postgresql", "--connection-string-stdin", "--output", str(output),
                ]))
            self.assertEqual("Could not generate a fixture for 'sales.orders' (Table)", failure.getvalue().strip())
            self.assertFalse(output.exists())
            native.close.assert_called_once_with()
