"""Cover remote fixture generation with local catalog data."""

from contextlib import redirect_stdout
from io import StringIO
import unittest
from unittest.mock import patch

from dbsqllikemem import IntegrityError
from dbsqllikemem.catalog_generator import render_catalog_fixture
from dbsqllikemem.cli import main
from dbsqllikemem_explorer_core.catalog import CatalogError, CatalogReference


def _column(name, datatype, ordinal, **metadata):
    return {"columnname": name, "datatype": datatype, "ordinal": ordinal, "isnullable": "NO", **metadata}


def _table(columns, primary_key=(), indexes=(), foreign_keys=()):
    return {
        "object_columns": list(columns),
        "primary_key": [{"columnname": name} for name in primary_key],
        "indexes": list(indexes),
        "foreign_keys": list(foreign_keys),
    }


class FixtureCatalog:
    def __init__(self, provider, tables=None, sequences=None):
        self.provider = provider
        self.tables = {} if tables is None else tables
        self.sequences = {} if sequences is None else sequences
        self.read_tables = []

    def references(self, _database_name):
        return (*self.tables, *self.sequences)

    def table_metadata(self, reference, *, include_triggers, include_index_expressions):
        assert not include_triggers and include_index_expressions
        self.read_tables.append(reference)
        return self.tables[reference]

    def sequence_metadata(self, reference):
        return [self.sequences[reference]]

def _load(source):
    definitions = {}
    exec(compile(source, "<catalog fixture>", "exec"), definitions)
    return definitions


class CatalogGeneratorTests(unittest.TestCase):
    def test_preserves_catalog_order_nullable_defaults_identity_and_generated_values(self):
        items = CatalogReference("public", "items", "Table")
        reader = FixtureCatalog("postgresql", {items: _table(
            (
                _column("quantity", "integer", 3, defaultvalue="2"),
                _column("price", "numeric", 4),
                _column("id", "bigint", 1, isidentity="YES"),
                _column("label", "text", 2, defaultvalue="'catalog'"),
                _column("total", "numeric", 5, columngenerated="quantity * price"),
                _column("note", "text", 6, isnullable="YES"),
            ),
            ("id",),
        )})
        module = _load(render_catalog_fixture(reader, version=17, schemas=("public",)))
        self.assertEqual((), module["SCHEMAS"])
        self.assertEqual((), module["FIXTURE_NOTES"])
        with module["create_database"]() as database, database.session() as connection:
            connection.execute("INSERT INTO public.items (price) VALUES (5)").close()
            with connection.execute("SELECT id, label, quantity, total, note FROM public.items") as cursor:
                self.assertEqual([(1, "catalog", 2, 10, None)], cursor.fetchall())

    def test_table_wide_indexes_and_composite_foreign_keys_in_an_attached_schema(self):
        customers = CatalogReference("sales", "customer", "Table")
        orders = CatalogReference("sales", "orders", "Table")
        reader = FixtureCatalog("postgresql", {
            customers: _table(
                (_column("tenant", "integer", 1), _column("id", "integer", 2)), ("tenant", "id"),
            ),
            orders: _table(
                (_column("tenant", "integer", 1), _column("customer_id", "integer", 2), _column("reference", "text", 3)),
                indexes=(
                    {"indexname": "reference_key", "columnname": "reference", "seq": 2, "isunique": "YES"},
                    {"indexname": "reference_key", "columnname": "tenant", "seq": 1, "isunique": "YES"},
                ),
                foreign_keys=(
                    {"constraintname": "customer_key", "columnname": "customer_id", "refcolumn": "id",
                     "refschema": "sales", "reftable": "customer", "seq": 2},
                    {"constraintname": "customer_key", "columnname": "tenant", "refcolumn": "tenant",
                     "refschema": "sales", "reftable": "customer", "seq": 1},
                ),
            ),
        })
        module = _load(render_catalog_fixture(reader, schemas=("sales",)))
        self.assertEqual(("sales",), module["SCHEMAS"])
        sql = "\n".join(module["SCHEMA_DDL"])
        self.assertIn('FOREIGN KEY ("tenant", "customer_id") REFERENCES "customer" ("tenant", "id")', sql)
        self.assertIn('CREATE UNIQUE INDEX "sales"."reference_key" ON "orders" ("tenant", "reference")', sql)
        with module["create_database"]() as database, database.session() as connection:
            connection.execute("INSERT INTO sales.customer VALUES (1, 11)").close()
            connection.execute("INSERT INTO sales.orders VALUES (1, 11, 'first')").close()
            with self.assertRaises(IntegrityError):
                connection.execute("INSERT INTO sales.orders VALUES (2, 11, 'absent')")
            with self.assertRaises(IntegrityError):
                connection.execute("INSERT INTO sales.orders VALUES (1, 11, 'first')")

    def test_remote_sequences_keep_the_next_value_and_match_unqualified_defaults(self):
        record = CatalogReference("public", "entry", "Table")
        sequence = CatalogReference("public", "entry_ids", "Sequence")
        reader = FixtureCatalog(
            "postgresql",
            {record: _table((_column("id", "bigint", 1, defaultvalue="nextval('entry_ids'::regclass)"),), ("id",))},
            {sequence: {"startvalue": 7, "currentvalue": 11, "incrementby": 2}},
        )
        namespace = _load(render_catalog_fixture(reader))
        self.assertEqual((('"public"."entry_ids"', 13, 2),), namespace["SEQUENCES"])
        with namespace["create_database"]() as database, database.session() as connection:
            connection.execute("INSERT INTO public.entry DEFAULT VALUES").close()
            self.assertEqual(15, connection.next_value("public.entry_ids"))
            with connection.execute("SELECT id FROM entry") as cursor:
                self.assertEqual([(13,)], cursor.fetchall())

    def test_mysql_literal_defaults_and_enum_constraints(self):
        item = CatalogReference("sample", "items", "Table")
        reader = FixtureCatalog("mysql", {item: _table((
            _column("label", "varchar", 1, defaultvalue="  unquoted value "),
            _column("state", "enum", 2, columntype="enum('open','closed')", defaultvalue="open"),
        ))})
        namespace = _load(render_catalog_fixture(reader))
        with namespace["create_database"]() as database, database.session() as connection:
            connection.execute("INSERT INTO sample.items (state) VALUES ('closed')").close()
            with connection.execute("SELECT label, state FROM sample.items") as cursor:
                self.assertEqual([("  unquoted value ", "closed")], cursor.fetchall())
            with self.assertRaises(IntegrityError):
                connection.execute("INSERT INTO sample.items (state) VALUES ('other')")

    def test_selection_skips_unrequested_details_and_reports_cross_schema_constraints(self):
        selected = CatalogReference("accounting", "journal", "Table")
        other = CatalogReference("directory", "people", "Table")
        reader = FixtureCatalog("sqlserver", {
            selected: _table(
                (_column("person", "int", 1),),
                foreign_keys=[{"columnname": "person", "refschema": "directory", "reftable": "people", "refcolumn": "id"}],
            ),
            other: _table((_column("id", "int", 1),)),
        })
        source = render_catalog_fixture(reader, objects=("accounting.journal",))
        namespace = _load(source)
        self.assertEqual([selected], reader.read_tables)
        self.assertIn("cross-schema foreign key", namespace["FIXTURE_NOTES"][0])
        self.assertEqual(1, len(namespace["SCHEMA_DDL"]))
        with self.assertRaisesRegex(CatalogError, "not found"):
            render_catalog_fixture(reader, objects=("absent",))

    def test_cli_passes_credentials_on_stdin_and_writes_only_generated_source(self):
        args = ["generate", "--provider", "npgsql", "--schema", "public", "--object", "users",
                "--version", "17", "--connection-string-stdin"]
        connection_string = "Host=example;Database=fake;Password=example-value"
        with patch("sys.stdin", StringIO(connection_string + "\n")), redirect_stdout(StringIO()) as output:
            with patch("dbsqllikemem.cli.generate_remote_fixture", return_value="# generated source\n") as generator:
                self.assertEqual(0, main(args))
        generator.assert_called_once_with(
            "postgresql", connection_string, database_name="", version="17", schemas=["public"], objects=["users"],
        )
        self.assertEqual("# generated source\n", output.getvalue())
