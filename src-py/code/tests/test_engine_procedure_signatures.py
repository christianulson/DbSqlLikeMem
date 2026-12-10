"""Native ports of the C# stored-procedure signature scenarios."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import unittest
from uuid import UUID

from dbsqllikemem import PROVIDERS
from dbsqllikemem.engine import NativeDatabase
from dbsqllikemem.engine.errors import TableNotFoundError
from dbsqllikemem.engine.routines import (
    ParameterDirection,
    ProcedureArgument,
    ProcedureDef,
    ProcedureError,
    ProcedureParameter,
)

GUID_UNSUPPORTED = {"oracle", "firebird", "db2"}
DATETIMEOFFSET_UNSUPPORTED = {"firebird"}


class ProcedureSignatureTests(unittest.TestCase):
    def test_required_in_and_out_contract(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider.name):
                with NativeDatabase(provider.name) as database:
                    database.add_procedure(
                        ProcedureDef(
                            "sp_demo",
                            required_in=(ProcedureParameter("tenantId", int),),
                            optional_in=(ProcedureParameter("note"),),
                            out_params=(ProcedureParameter("resultCode", int),),
                            return_param=ProcedureParameter("resultCode", int),
                        )
                    )
                    with database.session() as connection:
                        with connection.cursor() as cursor:
                            actual = cursor.callproc(
                                "sp_demo",
                                {"tenantId": 10, "resultCode": None},
                            )
                            self.assertEqual((10, 0), actual)
                            self.assertEqual(0, cursor.rowcount)
                            self.assertIsNone(cursor.return_value)

    def test_mixed_typed_output_defaults_respect_provider_guid_support(self) -> None:
        for provider in PROVIDERS:
            token_type = str if provider.name in GUID_UNSUPPORTED else UUID
            expected_token = "" if provider.name in GUID_UNSUPPORTED else UUID(int=0)
            with self.subTest(provider=provider.name):
                with NativeDatabase(provider.name) as database:
                    database.add_procedure(
                        ProcedureDef(
                            "sp_demo",
                            required_in=(ProcedureParameter("tenantId", int),),
                            optional_in=(ProcedureParameter("note"),),
                            out_params=(
                                ProcedureParameter("resultCode", int),
                                ProcedureParameter("token", token_type),
                                ProcedureParameter("isActive", bool),
                                ProcedureParameter("expiresAt", datetime),
                                ProcedureParameter("message"),
                            ),
                            return_param=ProcedureParameter("resultCode", int),
                        )
                    )
                    with database.session() as connection:
                        with connection.cursor() as cursor:
                            actual = cursor.callproc(
                                "sp_demo",
                                {
                                    "tenantId": 10,
                                    "note": "hello",
                                    "resultCode": None,
                                    "token": None,
                                    "isActive": None,
                                    "expiresAt": None,
                                    "message": None,
                                },
                            )
                            self.assertEqual(
                                (10, "hello", 0, expected_token, False, datetime.min, ""),
                                actual,
                            )

    def test_guid_input_output_is_preserved_or_rejected_by_provider(self) -> None:
        token = UUID("11111111-2222-3333-4444-555555555555")
        for provider in PROVIDERS:
            with self.subTest(provider=provider.name):
                with NativeDatabase(provider.name) as database:
                    database.add_procedure(
                        ProcedureDef(
                            "sp_demo",
                            required_in=(
                                ProcedureParameter("tenantId", int),
                                ProcedureParameter("token", UUID),
                            ),
                            out_params=(ProcedureParameter("token", UUID),),
                        )
                    )
                    with database.session() as connection:
                        with connection.cursor() as cursor:
                            if provider.name in GUID_UNSUPPORTED:
                                with self.assertRaises(ValueError):
                                    cursor.callproc(
                                        "sp_demo",
                                        (
                                            ProcedureArgument("tenantId", 10),
                                            ProcedureArgument(
                                                "token",
                                                token,
                                                ParameterDirection.INPUT_OUTPUT,
                                            ),
                                        ),
                                    )
                            else:
                                actual = cursor.callproc(
                                    "sp_demo",
                                    (
                                        ProcedureArgument("tenantId", 10),
                                        ProcedureArgument(
                                            "token",
                                            token,
                                            ParameterDirection.INPUT_OUTPUT,
                                        ),
                                    ),
                                )
                                self.assertEqual((10, token), actual)

    def test_datetimeoffset_input_output_is_preserved_or_rejected(self) -> None:
        scheduled_at = datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        for provider in PROVIDERS:
            with self.subTest(provider=provider.name):
                with NativeDatabase(provider.name) as database:
                    database.add_procedure(
                        ProcedureDef(
                            "sp_demo",
                            required_in=(
                                ProcedureParameter("tenantId", int),
                                ProcedureParameter("scheduledAt", datetime),
                            ),
                            out_params=(ProcedureParameter("scheduledAt", datetime),),
                        )
                    )
                    with database.session() as connection:
                        with connection.cursor() as cursor:
                            if provider.name in DATETIMEOFFSET_UNSUPPORTED:
                                with self.assertRaises(ValueError):
                                    cursor.callproc(
                                        "sp_demo",
                                        (
                                            ProcedureArgument("tenantId", 10),
                                            ProcedureArgument(
                                                "scheduledAt",
                                                scheduled_at,
                                                ParameterDirection.INPUT_OUTPUT,
                                            ),
                                        ),
                                    )
                            else:
                                actual = cursor.callproc(
                                    "sp_demo",
                                    (
                                        ProcedureArgument("tenantId", 10),
                                        ProcedureArgument(
                                            "scheduledAt",
                                            scheduled_at,
                                            ParameterDirection.INPUT_OUTPUT,
                                        ),
                                    ),
                                )
                                self.assertEqual((10, scheduled_at), actual)

    def test_scalar_input_output_values_are_preserved(self) -> None:
        effective_at = datetime(2024, 1, 2, 3, 4, 5)
        payload = bytes((1, 2, 3, 4))
        for provider in PROVIDERS:
            with self.subTest(provider=provider.name):
                with NativeDatabase(provider.name) as database:
                    database.add_procedure(
                        ProcedureDef(
                            "sp_demo",
                            required_in=(
                                ProcedureParameter("tenantId", int),
                                ProcedureParameter("effectiveAt", datetime),
                            ),
                            out_params=(
                                ProcedureParameter("effectiveAt", datetime),
                                ProcedureParameter("balance", Decimal),
                                ProcedureParameter("isActive", bool),
                                ProcedureParameter("message"),
                                ProcedureParameter("tag"),
                                ProcedureParameter("bigCounter", int),
                                ProcedureParameter("ratio", float),
                                ProcedureParameter("payload", bytes),
                                ProcedureParameter("label"),
                            ),
                        )
                    )
                    expected = (
                        ProcedureArgument("tenantId", 10),
                        ProcedureArgument(
                            "effectiveAt",
                            effective_at,
                            ParameterDirection.INPUT_OUTPUT,
                        ),
                        ProcedureArgument(
                            "balance",
                            Decimal("123.45"),
                            ParameterDirection.INPUT_OUTPUT,
                        ),
                        ProcedureArgument(
                            "isActive", True, ParameterDirection.INPUT_OUTPUT
                        ),
                        ProcedureArgument(
                            "message", "hello", ParameterDirection.INPUT_OUTPUT
                        ),
                        ProcedureArgument(
                            "tag", "ABCDE", ParameterDirection.INPUT_OUTPUT
                        ),
                        ProcedureArgument(
                            "bigCounter",
                            1234567890123,
                            ParameterDirection.INPUT_OUTPUT,
                        ),
                        ProcedureArgument(
                            "ratio", 12.5, ParameterDirection.INPUT_OUTPUT
                        ),
                        ProcedureArgument(
                            "payload", payload, ParameterDirection.INPUT_OUTPUT
                        ),
                        ProcedureArgument(
                            "label", "ansi", ParameterDirection.INPUT_OUTPUT
                        ),
                    )
                    with database.session() as connection:
                        with connection.cursor() as cursor:
                            actual = cursor.callproc("sp_demo", expected)
                            self.assertEqual(
                                (
                                    10,
                                    effective_at,
                                    Decimal("123.45"),
                                    True,
                                    "hello",
                                    "ABCDE",
                                    1234567890123,
                                    12.5,
                                    payload,
                                    "ansi",
                                ),
                                actual,
                            )

    def test_missing_null_and_incompatible_bindings(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider.name):
                with NativeDatabase(provider.name) as database:
                    database.add_procedure(
                        ProcedureDef(
                            "sp_demo",
                            required_in=(ProcedureParameter("tenantId", int),),
                            out_params=(ProcedureParameter("resultCode", int),),
                        )
                    )
                    with database.session() as connection:
                        with connection.cursor() as cursor:
                            with self.assertRaises(ProcedureError) as absent:
                                cursor.callproc("sp_demo", {"resultCode": None})
                            self.assertEqual(1318, absent.exception.error_code)
                            with self.assertRaises(ProcedureError) as null:
                                cursor.callproc(
                                    "sp_demo",
                                    {"tenantId": None, "resultCode": None},
                                )
                            self.assertEqual(1048, null.exception.error_code)
                            with self.assertRaises(ProcedureError) as wrong_in:
                                cursor.callproc(
                                    "sp_demo",
                                    {
                                        "tenantId": ProcedureArgument(
                                            "tenantId",
                                            direction=ParameterDirection.OUTPUT,
                                        ),
                                        "resultCode": None,
                                    },
                                )
                            self.assertEqual(1414, wrong_in.exception.error_code)
                            if provider.name == "sqlite":
                                self.assertEqual(
                                    (7, 0),
                                    cursor.callproc(
                                        "sp_demo",
                                        {
                                            "tenantId": 7,
                                            "resultCode": ProcedureArgument(
                                                "resultCode"
                                            ),
                                        },
                                    ),
                                )
                            else:
                                with self.assertRaises(
                                    ProcedureError
                                ) as wrong_out:
                                    cursor.callproc(
                                        "sp_demo",
                                        {
                                            "tenantId": 7,
                                            "resultCode": ProcedureArgument(
                                                "resultCode"
                                            ),
                                        },
                                    )
                                self.assertEqual(
                                    1414, wrong_out.exception.error_code
                                )
                            with self.assertRaises(TableNotFoundError) as unknown:
                                cursor.callproc("sp_missing", ())
                            self.assertEqual(1305, unknown.exception.code)

    def test_call_statement_validates_registered_procedure(self) -> None:
        for provider in PROVIDERS:
            with self.subTest(provider=provider.name):
                with NativeDatabase(provider.name) as database:
                    database.add_procedure(
                        ProcedureDef(
                            "sp_demo",
                            required_in=(ProcedureParameter("tenantId", int),),
                        )
                    )
                    with database.session() as connection:
                        cursor = connection.execute(
                            "CALL sp_demo(?)", (10,)
                        )
                        self.assertEqual((10,), cursor.procedure_parameters)
                        self.assertEqual(0, cursor.rowcount)


if __name__ == "__main__":
    unittest.main()
