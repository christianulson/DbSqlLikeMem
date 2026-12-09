"""Cover provider scalar function registration through DB-API."""

import unittest

from dbsqllikemem import Database, NotSupportedError, OperationalError
from dbsqllikemem.integrations import SqlFunction


class ScalarFunctionTests(unittest.TestCase):
    def test_mariadb_uses_utf8_and_binary_inputs_and_supports_seeded_crc32c(self):
        with Database("mariadb", "10.8") as database:
            names = {function.name: function.return_type_sql for function in database.scalar_functions}
            self.assertEqual({"CRC32C": "BIGINT", "LENGTHB": "BIGINT"}, names)
            for _ in range(2):
                with database.session() as connection:
                    with connection.execute(
                        "SELECT LENGTHB(%s), LENGTHB(%s), LENGTHB(NULL), CRC32C(%s), CRC32C(CRC32C(%s), %s)",
                        ("é", b"\x00\xff", "123456789", "1234", "56789"),
                    ) as cursor:
                        self.assertEqual((2, 2, None, 3808858755, 3808858755), cursor.fetchone())

                    with connection.execute("SELECT CRC32C(NULL), CRC32C(23, NULL), CRC32C(NULL, %s)", ("123456789",)) as cursor:
                        self.assertEqual((None, None, 3808858755), cursor.fetchone())

    def test_version_gate_applies_to_calls_and_allows_the_same_name_as_a_table(self):
        with Database("mariadb", "10.6") as database, database.session() as connection:
            self.assertNotIn("CRC32C", {function.name for function in database.scalar_functions})
            with self.assertRaisesRegex(NotSupportedError, "CRC32C requires mariadb 10.8"):
                connection.execute("SELECT COALESCE(crc32c(%s), 0)", ("123456789",))
            connection.execute("CREATE TABLE crc32c (value INTEGER)").close()
            with connection.execute("SELECT 'crc32c(', LENGTHB(%s) FROM (SELECT 1) AS source", ("é",)) as cursor:
                self.assertEqual(("crc32c(", 2), cursor.fetchone())

    def test_firebird_binary_functions_keep_provider_values_and_nulls(self):
        with Database("firebird") as database, database.session() as connection:
            with connection.execute(
                "SELECT HEX(?), HEX_ENCODE(?), HEX(-1), UNHEX('f'), HEX_DECODE('f'), HEX_DECODE('no'), "
                "HEX_DECODE(' f a') FROM RDB$DATABASE",
                ("ÿ", b"\x00\xff"),
            ) as cursor:
                self.assertEqual(
                    ("c3bf", "00ff", "FFFFFFFFFFFFFFFF", b"\x0f", None, None, b"\x0f\x0a"),
                    cursor.fetchone(),
                )

            with connection.execute(
                """
                SELECT BASE64_ENCODE(?), BASE64_DECODE(?), BASE64_DECODE('bad!'),
                       MD5('abc'), HEX(NULL), HEX_DECODE('') FROM RDB$DATABASE
                """,
                (b"\x00\xff", "A P 8 ="),
            ) as cursor:
                self.assertEqual(("AP8=", b"\x00\xff", None, "900150983cd24fb0d6963f7d28e17f72", None, b""), cursor.fetchone())

    def test_existing_sql_function_can_still_register_optional_arguments_per_session(self):
        with Database() as database, database.session() as connection, database.session() as other:
            SqlFunction("apply_rate", lambda amount, rate=2: amount * rate).register(connection)
            with connection.execute("SELECT apply_rate(5), apply_rate(5, 3)") as cursor:
                self.assertEqual((10, 15), cursor.fetchone())
            with self.assertRaisesRegex(OperationalError, "no such function"):
                other.execute("SELECT apply_rate(5)")
