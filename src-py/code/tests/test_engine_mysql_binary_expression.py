"""MySQL BINARY expression scenarios from JsonFunctionsCompatibilityTests."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class MySqlBinaryExpressionTests(unittest.TestCase):
    def test_binary_json_unquote_filters_case_sensitively(self) -> None:
        with NativeDatabase("mysql", version="5.7") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE moments (moment_id VARCHAR(10), "
                "metadata_json VARCHAR(100))"
            )
            connection.execute(
                "INSERT INTO moments VALUES "
                "('m1', '{\"tenant_id\":\"t1\"}'), "
                "('m2', '{\"tenant_id\":\"t2\"}'), "
                "('m3', '{\"tenant_id\":\"T1\"}')"
            )
            self.assertEqual(
                [("m1",)],
                connection.execute(
                    "SELECT moment_id FROM moments WHERE "
                    "BINARY JSON_UNQUOTE(JSON_EXTRACT("
                    "metadata_json, '$.tenant_id')) = BINARY 't1' "
                    "ORDER BY moment_id"
                ).fetchall(),
            )

    def test_plain_json_unquote_remains_case_insensitive(self) -> None:
        with NativeDatabase("mysql", version="5.7") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE moments (moment_id VARCHAR(10), "
                "metadata_json VARCHAR(100))"
            )
            connection.execute(
                "INSERT INTO moments VALUES "
                "('m1', '{\"tenant_id\":\"t1\"}'), "
                "('m3', '{\"tenant_id\":\"T1\"}')"
            )
            self.assertEqual(
                [("m1",), ("m3",)],
                connection.execute(
                    "SELECT moment_id FROM moments WHERE "
                    "JSON_UNQUOTE(JSON_EXTRACT("
                    "metadata_json, '$.tenant_id')) = 't1' "
                    "ORDER BY moment_id"
                ).fetchall(),
            )

    def test_binary_comparison_is_case_sensitive(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            self.assertEqual(
                (False, True),
                connection.execute(
                    "SELECT BINARY 'a' = BINARY 'A', "
                    "BINARY 'a' = BINARY 'a'"
                ).fetchone(),
            )


if __name__ == "__main__":
    unittest.main()
