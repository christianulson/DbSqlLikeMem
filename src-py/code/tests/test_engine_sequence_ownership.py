"""Sequence OWNED BY provider scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, UnsupportedFeatureError


class SequenceOwnershipTests(unittest.TestCase):
    def test_postgresql_tracks_and_updates_ownership(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute(
                "CREATE SEQUENCE seq_users START WITH 1 INCREMENT BY 1 "
                "OWNED BY public.users.id"
            )
            self.assertEqual(
                "public.users.id",
                database.database.get_sequence("seq_users").owned_by,
            )
            connection.execute(
                "ALTER SEQUENCE seq_users OWNED BY public.accounts.id"
            )
            self.assertEqual(
                "public.accounts.id",
                database.database.get_sequence("seq_users").owned_by,
            )

    def test_postgresql_owned_by_none_clears_ownership(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute(
                "CREATE SEQUENCE seq_users OWNED BY users.id"
            )
            connection.execute(
                "ALTER SEQUENCE seq_users OWNED BY NONE"
            )
            self.assertIsNone(
                database.database.get_sequence("seq_users").owned_by
            )

    def test_sqlserver_and_sqlazure_reject_ownership(self) -> None:
        for provider in ("sqlserver", "sqlazure"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    with self.assertRaises(UnsupportedFeatureError) as create:
                        connection.execute(
                            "CREATE SEQUENCE seq_orders START WITH 10 "
                            "INCREMENT BY 5 OWNED BY sales.users.id"
                        )
                    self.assertIn("OWNED BY", str(create.exception))
                    connection.execute(
                        "CREATE SEQUENCE seq_plain START WITH 1"
                    )
                    with self.assertRaises(UnsupportedFeatureError) as alter:
                        connection.execute(
                            "ALTER SEQUENCE seq_plain OWNED BY sales.users.id"
                        )
                    self.assertIn("OWNED BY", str(alter.exception))

    def test_other_providers_reject_ownership(self) -> None:
        for provider in ("oracle", "db2", "firebird", "mariadb"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    with self.assertRaises(UnsupportedFeatureError) as failure:
                        connection.execute(
                            "CREATE SEQUENCE seq_orders START WITH 1 "
                            "INCREMENT BY 1 OWNED BY sales.users.id"
                        )
                    self.assertIn("OWNED BY", str(failure.exception))


if __name__ == "__main__":
    unittest.main()
