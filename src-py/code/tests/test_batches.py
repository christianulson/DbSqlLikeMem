"""Port mixed batches, result ordering and T-SQL row-count inspection."""

from contextlib import redirect_stdout
from io import StringIO
import json
import unittest

from dbsqllikemem import (
    BatchCommand, Column, Database, OperationalError, ProcedureDef, ProcedureParameter, ProgrammingError, get_provider,
)
from dbsqllikemem.batches import split_statements
from dbsqllikemem.cli import main


class BatchTests(unittest.TestCase):
    def test_text_batch_keeps_result_order_and_shared_named_values(self):
        with Database() as database:
            database.add_table("items", Column("id", int), Column("name"))
            database.seed("items", ("id", "name"), [(1, "old")])
            with database.session(plan_history=8) as connection:
                command = (
                    "SELECT name FROM items WHERE id = :Wanted; "
                    "UPDATE items SET name = @replacement WHERE id = :wanted; "
                    "SELECT name FROM items WHERE id = :WANTED;"
                )
                with connection.execute(command, {"WANTED": 1, "replacement": "new"}) as cursor:
                    self.assertEqual(1, cursor.rowcount)
                    self.assertEqual("name", cursor.description[0][0])
                    self.assertEqual([("old",)], cursor.fetchall())
                    self.assertTrue(cursor.nextset())
                    self.assertEqual([("new",)], cursor.fetchall())
                    self.assertIsNone(cursor.nextset())
                    self.assertIsNone(cursor.description)
                self.assertEqual([1, 0, 1], [plan.returned_rows for plan in connection.execution_plans])

    def test_positional_bindings_ignore_strings_comments_and_empty_statements(self):
        with Database() as database, database.session() as connection:
            sql = "SELECT 'semi;?''literal', ?; ; -- ; not a ?\n SELECT ? AS value; /* ; ? */"
            with connection.execute(sql, (41, 42)) as cursor:
                self.assertEqual([("semi;?'literal", 41)], cursor.fetchall())
                self.assertTrue(cursor.nextset())
                self.assertEqual([(42,)], cursor.fetchall())
                self.assertIsNone(cursor.nextset())

    def test_numbered_markers_reuse_batch_wide_parameters(self):
        with Database("postgresql") as database, database.session() as connection:
            with connection.execute("SELECT $2 AS second; SELECT $1 AS first, $2 AS repeated", (5, 6)) as cursor:
                self.assertEqual([(6,)], cursor.fetchall())
                self.assertTrue(cursor.nextset())
                self.assertEqual([(5, 6)], cursor.fetchall())

    def test_nextset_discards_rows_and_preserves_an_empty_select(self):
        with Database() as database, database.session() as connection:
            with connection.execute("SELECT 1 AS first UNION ALL SELECT 2; SELECT 3 AS empty WHERE 1 = 0; SELECT 4") as cursor:
                self.assertEqual((1,), cursor.fetchone())
                self.assertTrue(cursor.nextset())
                self.assertEqual("empty", cursor.description[0][0])
                self.assertEqual([], cursor.fetchall())
                self.assertTrue(cursor.nextset())
                self.assertEqual([(4,)], cursor.fetchall())

    def test_separate_commands_keep_their_bindings_and_returning_results(self):
        with Database() as database:
            database.add_table("items", Column("id", int), Column("name"))
            with database.session() as connection:
                commands = [
                    BatchCommand("INSERT INTO items VALUES (?, ?) RETURNING name", (1, "first")),
                    BatchCommand("INSERT INTO items VALUES (:id, :name); SELECT name FROM items WHERE id = :id",
                                 {"id": 2, "name": "second"}),
                    BatchCommand("SELECT count(*) FROM items"),
                ]
                with connection.execute_batch(commands) as cursor:
                    self.assertEqual(2, cursor.rowcount)
                    self.assertEqual([("first",)], cursor.fetchall())
                    self.assertTrue(cursor.nextset())
                    self.assertEqual([("second",)], cursor.fetchall())
                    self.assertTrue(cursor.nextset())
                    self.assertEqual([(2,)], cursor.fetchall())
                    self.assertIsNone(cursor.nextset())

    def test_call_outputs_feed_later_statements_in_the_same_text_batch(self):
        with Database() as database, database.session() as connection:
            database.add_procedure(ProcedureDef("sp_default", out_params=(ProcedureParameter("total", int),)))
            with connection.execute("CALL sp_default(@total); SELECT @total AS total", {"total": None}) as cursor:
                self.assertEqual((0,), cursor.procedure_parameters)
                self.assertEqual([(0,)], cursor.fetchall())
                self.assertIsNone(cursor.nextset())

    def test_missing_shared_parameter_is_reported_before_the_first_write(self):
        with Database() as database:
            database.add_table("items", Column("id", int))
            with database.session() as connection:
                with self.assertRaisesRegex(ProgrammingError, "missing"):
                    connection.execute("INSERT INTO items VALUES (:id); SELECT :missing", {"id": 1})
                with connection.execute("SELECT count(*) FROM items") as cursor:
                    self.assertEqual([(0,)], cursor.fetchall())

    def test_batch_failure_keeps_explicit_transaction_under_caller_control(self):
        with Database() as database:
            database.add_table("items", Column("id", int))
            with database.session() as connection:
                with self.assertRaises(OperationalError):
                    connection.execute("BEGIN; INSERT INTO items VALUES (1); SELECT * FROM absent; COMMIT;")
                self.assertTrue(connection.in_transaction)
                connection.rollback()
                with connection.execute("SELECT count(*) FROM items") as cursor:
                    self.assertEqual([(0,)], cursor.fetchall())

    def test_rowcount_reads_last_select_and_resets_after_transaction_controls(self):
        for provider in ("sqlserver", "sqlazure"):
            with self.subTest(provider=provider):
                with Database(provider) as database:
                    database.add_table("items", Column("id", int))
                    database.seed("items", ("id",), [(1,), (2,)])
                    with database.session() as connection:
                        sql = (
                            "SELECT id FROM items ORDER BY id; SELECT @@ROWCOUNT;"
                            "SELECT ROWCOUNT(); UPDATE items SET id = 3 WHERE id = 2;"
                            "SELECT @@ROWCOUNT; COMMIT; SELECT @@ROWCOUNT"
                        )
                        with connection.execute(sql) as cursor:
                            actual = [cursor.fetchall()]
                            while cursor.nextset():
                                actual.append(cursor.fetchall())
                            self.assertEqual([[(1,), (2,)], [(2,)], [(2,)], [(1,)], [(0,)]], actual)
                            self.assertEqual(1, cursor.rowcount)

    def test_tsql_ddl_only_batch_has_indeterminate_affected_rows(self):
        with Database("sqlserver") as database, database.session() as connection:
            with connection.execute("CREATE TABLE first_table(id INT); CREATE TABLE second_table(id INT);") as cursor:
                self.assertEqual(-1, cursor.rowcount)
                self.assertIsNone(cursor.description)

    def test_rowcount_is_available_before_the_first_cursor_is_consumed(self):
        with Database("sqlserver") as database, database.session() as connection:
            with connection.execute("SELECT 1 UNION ALL SELECT 2") as rows:
                with connection.execute("SELECT @@ROWCOUNT") as counter:
                    self.assertEqual([(2,)], counter.fetchall())
                self.assertEqual([(1,), (2,)], rows.fetchall())

    def test_native_sqlite_trigger_semicolons_remain_in_one_statement(self):
        with Database() as database, database.session() as connection:
            sql = (
                "CREATE TABLE items(id INTEGER, name TEXT);"
                "CREATE TRIGGER edit_item AFTER INSERT ON items BEGIN "
                "UPDATE items SET name = upper(name) WHERE id = new.id; "
                "UPDATE items SET name = name || ';end' WHERE id = new.id; END;"
                "INSERT INTO items VALUES (1, 'sample'); SELECT name FROM items;"
            )
            with connection.execute(sql) as cursor:
                self.assertEqual([("SAMPLE;end",)], cursor.fetchall())

    def test_splitter_preserves_compound_firebird_block_and_escaped_mysql_strings(self):
        firebird = (
            "EXECUTE BLOCK AS BEGIN "
            "x = CASE WHEN 1 = 1 THEN 2 ELSE 3 END; "
            "BEGIN x = 4; END "
            "END; SELECT 7"
        )
        self.assertEqual(2, len(split_statements(firebird, get_provider("firebird"))))
        mysql = r"SELECT 'it\'s; text' AS value; # ; ? ignored" + "\nSELECT 3"
        first, second = split_statements(mysql, get_provider("mysql"))
        self.assertIn("s; text", first)
        self.assertTrue(second.endswith("SELECT 3"))

    def test_cli_returns_all_result_sets_for_text_batches(self):
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(0, main(["query", "SELECT 1; SELECT 2"]))
        payload = json.loads(output.getvalue())
        self.assertEqual([[1]], payload["rows"])
        self.assertEqual([[[1]], [[2]]], payload["result_sets"])
