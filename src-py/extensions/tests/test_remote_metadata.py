"""Verify the metadata bridge's protocol and bindings without a server."""

from contextlib import redirect_stdout
from io import StringIO
import json
import unittest
from unittest.mock import Mock, patch

from dbsqllikemem_explorer_core.catalog import CatalogReader, _bind_query
from dbsqllikemem_explorer_core.catalogs import CATALOGS
from dbsqllikemem_metadata_bridge import main
from dbsqllikemem_metadata_bridge.connectors import connect_catalog, connection_options


class QueryConnection:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.requests = []
        self.closed = False

    def cursor(self):
        connection = self

        class Cursor:
            def execute(self, sql, parameters=()):
                connection.requests.append((sql, parameters))
                result = next(connection.responses)
                if isinstance(result, Exception):
                    raise result
                columns, self.rows = result
                self.description = [(column,) for column in columns]

            def fetchall(self):
                return self.rows

            def close(self):
                pass

        return Cursor()

    def close(self):
        self.closed = True


class RemoteMetadataTests(unittest.TestCase):
    def test_all_remote_profiles_register_the_complete_catalog(self):
        self.assertEqual(
            {"mysql", "mariadb", "sqlserver", "sqlazure", "postgresql", "oracle", "firebird", "db2"},
            CATALOGS.keys(),
        )
        required = {
            "list_objects",
            "object_columns",
            "primary_key",
            "indexes",
            "foreign_keys",
            "triggers",
            "sequence_metadata",
            "routine_metadata",
            "routine_parameters",
        }
        for provider, queries in CATALOGS.items():
            with self.subTest(provider=provider):
                self.assertLessEqual(required, set(queries))

    def test_query_binding_preserves_repeated_values_and_literal_percent(self):
        sql = "SELECT * FROM T WHERE a = @schemaName OR b = :schemaName AND name LIKE 't%';"
        args = {"schemaName": "scope"}
        result = _bind_query(sql, args, "format")
        self.assertEqual(("SELECT * FROM T WHERE a = %s OR b = %s AND name LIKE 't%%'", ("scope", "scope")), result)
        self.assertEqual(("SELECT * FROM T WHERE a = :1 OR b = :2 AND name LIKE 't%'", ("scope", "scope")),
                         _bind_query(sql, args, "numeric"))
        self.assertEqual(("SELECT * FROM T WHERE a = ? OR b = ? AND name LIKE 't%'", ("scope", "scope")),
                         _bind_query(sql, args, "qmark"))

    def test_driver_options_preserve_credentials_and_pass_database_to_catalog(self):
        driver = Mock()
        text = 'Server=localhost;Database=fake_catalog;Uid=reader;Pwd="a;b""c";SslMode=None;'
        with patch("dbsqllikemem_metadata_bridge.connectors.import_module", return_value=driver):
            _, style, database = connect_catalog("mysql", text, "fallback")
        self.assertEqual(("format", "fake_catalog"), (style, database))
        driver.connect.assert_called_once_with(
            user="reader", password='a;b"c', host="localhost", database="fake_catalog", ssl_disabled=True,
        )
        self.assertEqual("value};with-semicolon", connection_options("PWD={value}};with-semicolon};")["pwd"])

    def test_mysql_catalog_reads_columns_and_foreign_keys_with_exact_names(self):
        connection = QueryConnection([
            (("SCHEMANAME", "OBJECTNAME", "OBJECTTYPE"), [("sample", "child;table", "Table")]),
            (("ColumnName", "DataType", "Ordinal", "IsNullable"), [("z|label", "varchar", 2, "YES"), ("id", "int", 1, "NO")]),
            (("ColumnName",), [("id",)]),
            (("IndexName",), []),
            (("ColumnName", "RefTable", "RefColumn"), [("z|label", "parent;table", "id")]),
            (("TriggerName",), []),
        ])
        child, = CatalogReader(connection, "mysql", "format").list_objects("sample")
        self.assertEqual(("sample", "sample"), connection.requests[0][1])
        self.assertEqual(("sample", "child;table"), connection.requests[1][1])
        self.assertEqual(["id", "z|label"], [col["name"] for col in child["columns"]])
        self.assertEqual({"name": "z|label", "referencedSchema": "sample", "referencedTable": "parent;table"},
                         child["foreignKeys"][0])

    def test_postgres_function_escapes_default_fragments_for_the_explorer_protocol(self):
        connection = QueryConnection([
            (("SchemaName", "ObjectName", "ObjectType"), [("public", "total", "Function")]),
            (("ReturnTypeSql", "BodySql"), [("integer", "BEGIN RETURN x + 1; END;")]),
            (("ParameterName", "DataType", "Ordinal", "ParameterMode", "DefaultValue"),
             [("x|y", "integer", 1, "IN", "a;b,c")]),
        ])
        routine, = CatalogReader(connection, "postgresql", "format").list_objects()
        self.assertEqual(r"x\|y|integer|0|0|0|0|a\;b\,c", routine["parameters"])
        self.assertEqual("x + 1", routine["bodySql"])
        self.assertEqual("integer", routine["returnTypeSql"])

    def test_mariadb_old_catalog_reads_sequence_ddl_and_skips_duplicate_listing(self):
        connection = QueryConnection([
            (("SchemaName", "ObjectName", "ObjectType"), [("scope", "sequence_a", "Sequence")] * 2),
            RuntimeError(1109, "missing INFORMATION_SCHEMA.SEQUENCES"),
            (("Table", "Create Table"), [("sequence_a", "CREATE SEQUENCE `sequence_a` START WITH 7 INCREMENT BY 3")]),
        ])
        sequence, = CatalogReader(connection, "mariadb", "format").list_objects("scope")
        self.assertEqual(("SHOW CREATE SEQUENCE `scope`.`sequence_a`", ()), connection.requests[2])
        self.assertEqual({"startValue": "7", "incrementBy": "3"}, sequence["sequenceMetadata"])

    def test_detail_failure_names_the_object_without_returning_driver_secrets(self):
        connection = QueryConnection([
            (("SchemaName", "ObjectName", "ObjectType"), [("APP", "V_CUSTOMER", "View")]),
            RuntimeError("driver echoed password"),
        ])
        args = ["--operation", "list-objects", "--database-type", "oracle", "--connection-string-stdin"]
        with patch("sys.stdin", StringIO("Data Source=fake;Pwd=secret")), redirect_stdout(StringIO()) as output:
            with patch("dbsqllikemem_metadata_bridge.connect_catalog", return_value=(connection, "numeric", "")):
                self.assertEqual(1, main(args))
        self.assertTrue(connection.closed)
        self.assertEqual({"success": False, "message": "Could not load metadata for 'APP.V_CUSTOMER' (View)"},
                         json.loads(output.getvalue()))

    def test_connection_check_resolves_sql_azure_alias_and_does_not_query(self):
        connection = QueryConnection([])
        args = ["--operation", "test-connection", "--database-type", "azuresql", "--connection-string-stdin"]
        with patch("sys.stdin", StringIO("Server=example")), redirect_stdout(StringIO()) as output:
            with patch("dbsqllikemem_metadata_bridge.connect_catalog", return_value=(connection, "qmark", "")) as connect:
                self.assertEqual(0, main(args))
        self.assertEqual({"success": True}, json.loads(output.getvalue()))
        connect.assert_called_once_with("sqlazure", "Server=example", "")
        self.assertEqual([], connection.requests)
        self.assertTrue(connection.closed)
