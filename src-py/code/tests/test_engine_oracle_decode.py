"""Oracle conditional DECODE semantics."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class OracleDecodeTests(unittest.TestCase):
    def test_decode_returns_matching_result_or_default(self) -> None:
        with NativeDatabase("oracle", version="19") as database, database.session() as connection:
            self.assertEqual(
                [(2, "miss", None)],
                connection.execute(
                    "SELECT DECODE('b', 'a', 1, 'b', 2, 0), "
                    "DECODE('B', 'A', 'match', 'miss'), "
                    "DECODE('x', 'y')"
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
