"""Auto dialect exposure of Firebird function families."""

from __future__ import annotations

from datetime import timedelta
import hashlib
import unittest

from dbsqllikemem.engine import NativeDatabase


class AutoDialectFirebirdFunctionTests(unittest.TestCase):
    def test_dateadd_hash_and_crypt_hash(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            current = connection.execute(
                "SELECT CURRENT_TIMESTAMP FROM RDB$DATABASE"
            ).fetchone()[0]
            next_day = connection.execute(
                "SELECT DATEADD(1 DAY TO CURRENT_TIMESTAMP) FROM RDB$DATABASE"
            ).fetchone()[0]
            self.assertEqual(current.date() + timedelta(days=1), next_day.date())
            self.assertGreaterEqual(next_day, current)

            self.assertEqual(
                [(37304528,)],
                connection.execute(
                    "SELECT HASH('Firebird' USING CRC32) FROM RDB$DATABASE"
                ).fetchall(),
            )
            self.assertEqual(
                [(hashlib.sha256(b"Firebird").digest(),)],
                connection.execute(
                    "SELECT CRYPT_HASH('Firebird' USING SHA256) "
                    "FROM RDB$DATABASE"
                ).fetchall(),
            )

    def test_gen_id_and_firebird_scalars(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            connection.execute(
                "CREATE SEQUENCE seq_orders START WITH 10 INCREMENT BY 10"
            )
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT GEN_ID(seq_orders, 1) FROM RDB$DATABASE"
                ).fetchall(),
            )
            self.assertEqual(
                [(9, 1)],
                connection.execute(
                    "SELECT MAXVALUE(1, 9, 4), MINVALUE(1, 9, 4) "
                    "FROM RDB$DATABASE"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
