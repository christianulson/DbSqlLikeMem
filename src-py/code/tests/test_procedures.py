"""Port the shared C# procedure signature and provider-specific binding scenarios."""

from datetime import datetime
from decimal import Decimal
import unittest
from uuid import UUID

from dbsqllikemem import (
    PROVIDERS,
    Database,
    ParameterDirection,
    ProcedureArgument,
    ProcedureDef,
    ProcedureError,
    ProcedureParameter,
    ProcedureResult,
)


class ProcedureSignatureTests(unittest.TestCase):
    def test_validates_and_populates_outputs_across_profiles(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider.name):
                with Database(provider.name) as database, database.session() as connection, connection.cursor() as cursor:
                    database.add_procedure(ProcedureDef(
                        "sp_demo",
                        required_in=(ProcedureParameter("tenantId", int),),
                        optional_in=(ProcedureParameter("note"),),
                        out_params=(
                            ProcedureParameter("resultCode", int),
                            ProcedureParameter("token", UUID),
                            ProcedureParameter("active", bool),
                            ProcedureParameter("expiresAt", datetime),
                            ProcedureParameter("message"),
                            ProcedureParameter("balance", Decimal),
                        ),
                        return_param=ProcedureParameter("resultCode", int),
                    ))
                    args = {
                        "message": None, "@tenantid": 10, "TOKEN": None, "expiresAt": None,
                        "active": None, "resultCode": None, "balance": None,
                        "status": ProcedureArgument("status", direction=ParameterDirection.RETURN_VALUE),
                    }
                    actual = cursor.callproc("SP_DEMO", args)
                    self.assertEqual(("", 10, UUID(int=0), datetime.min, False, 0, Decimal(0), 0), actual)
                    self.assertIs(type(actual[6]), Decimal)
                    self.assertEqual(actual, cursor.procedure_parameters)
                    self.assertEqual(0, cursor.return_value)
                    self.assertEqual(0, cursor.rowcount)

    def test_input_output_keeps_initial_value_and_optional_input_can_be_omitted(self):
        effective_at = datetime(2024, 1, 2, 3, 4, 5)
        with Database("postgresql") as database, database.session() as connection, connection.cursor() as cursor:
            database.add_procedure(ProcedureDef(
                "sp_demo",
                required_in=(ProcedureParameter("effectiveAt", datetime),),
                optional_in=(ProcedureParameter("note"),),
                out_params=(ProcedureParameter("effectiveAt", datetime), ProcedureParameter("message")),
            ))
            self.assertEqual((
                effective_at, "initialized",
            ), cursor.callproc("sp_demo", {
                "effectiveAt": effective_at,
                "message": "initialized",
            }))

    def test_reports_native_codes_for_missing_null_and_incompatible_bindings(self):
        with Database("sqlserver") as database, database.session() as connection, connection.cursor() as cursor:
            database.add_procedure(ProcedureDef(
                "sp_demo", required_in=(ProcedureParameter("tenantId", int),),
                out_params=(ProcedureParameter("resultCode", int),),
            ))
            cases = (
                ("missing", (), 1305),
                ("sp_demo", {"resultCode": None}, 1318),
                ("sp_demo", {"tenantId": 7}, 1318),
                ("sp_demo", {"tenantId": None, "resultCode": None}, 1048),
                ("sp_demo", {
                    "tenantId": ProcedureArgument("tenantId", direction=ParameterDirection.OUTPUT),
                    "resultCode": None,
                }, 1414),
                ("sp_demo", {
                    "tenantId": ProcedureArgument("tenantId", direction=ParameterDirection.RETURN_VALUE),
                    "resultCode": None,
                }, 1414),
                ("sp_demo", {"tenantId": 7, "resultCode": ProcedureArgument("resultCode")}, 1414),
            )
            for procname, args, code in cases:
                with self.subTest(procname=procname, args=args):
                    with self.assertRaises(ProcedureError) as failure:
                        cursor.callproc(procname, args)
                    self.assertEqual(code, failure.exception.error_code)

    def test_sqlite_call_accepts_input_only_output_binding_and_returns_empty_reader(self):
        with Database("sqlite") as database, database.session() as connection:
            database.add_procedure(ProcedureDef(
                "sp_ping",
                required_in=(ProcedureParameter("p_id", int),),
                out_params=(ProcedureParameter("resultCode", int),),
                return_param=ProcedureParameter("ret", int),
            ))
            with connection.execute("-- procedure\nCALL `sp_ping`(@p_id, @resultCode, @ret);", (
                ProcedureArgument("p_id", 11),
                ProcedureArgument("resultCode"),
                ProcedureArgument("ret"),
            )) as cursor:
                self.assertEqual((11, 0, None), cursor.procedure_parameters)
                self.assertIsNone(cursor.return_value)
                self.assertEqual(0, cursor.rowcount)
                self.assertEqual((), cursor.description)
                self.assertEqual([], cursor.fetchall())

    def test_text_call_works_with_positional_parameters_and_a_qualified_name(self):
        with Database("mysql") as database, database.session(plan_history=2) as connection:
            database.add_procedure(ProcedureDef(
                "app.sp_status",
                required_in=(ProcedureParameter("id", int),),
                out_params=(ProcedureParameter("result", int),),
                return_param=ProcedureParameter("status", int),
            ))
            with connection.execute("CALL `app`.`sp_status`(?, ?, ?)", (9, None, None)) as cursor:
                self.assertEqual((9, 0, 0), cursor.procedure_parameters)
                self.assertEqual(0, cursor.return_value)
                self.assertEqual(0, connection.last_execution_plan.affected_rows)
                cursor.execute("SELECT 1")
                self.assertIsNone(cursor.procedure_parameters)
                self.assertIsNone(cursor.return_value)

    def test_text_calls_take_values_from_bindings_like_the_csharp_mock(self):
        with Database("mysql") as database, database.session() as connection:
            database.add_procedure(ProcedureDef("sp_ping", required_in=(ProcedureParameter("id", int),)))
            with connection.execute("CALL sp_ping(1 + (2 * 3))", {"id": 71}) as cursor:
                self.assertEqual((71,), cursor.procedure_parameters)
            with self.assertRaises(ProcedureError) as failure:
                connection.execute("CALL sp_ping(1 + (2 * 3))")
            self.assertEqual(1318, failure.exception.error_code)

    def test_duplicate_binding_names_use_last_value_as_in_the_csharp_parameter_lookup(self):
        with Database("mysql") as database, database.session() as connection, connection.cursor() as cursor:
            database.add_procedure(ProcedureDef("sp_demo", out_params=(ProcedureParameter("total", int),)))
            actual = cursor.callproc("sp_demo", (
                ProcedureArgument("total", direction=ParameterDirection.OUTPUT),
                ProcedureArgument("@TOTAL", direction=ParameterDirection.OUTPUT),
            ))
            self.assertEqual((None, 0), actual)

    def test_callback_keeps_positional_contract_and_result_rows(self):
        with Database() as database, database.session() as connection, connection.cursor() as cursor:
            database.register_procedure(
                "lookup", lambda _, query: ProcedureResult(("value",), ((query,),), return_value=7),
            )
            self.assertEqual(("hello",), cursor.callproc("lookup", ("hello",)))
            self.assertEqual(("hello",), cursor.procedure_parameters)
            self.assertEqual(7, cursor.return_value)
            self.assertEqual([("hello",)], cursor.fetchall())
