"""Auto dialect normalization of Oracle-style ROWNUM predicates."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, UnknownColumnError


class AutoDialectRowNumTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute("CREATE TABLE t (id INT, name VARCHAR(20))")
        connection.execute(
            "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')"
        )

    def test_simple_rownum_limit(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT id FROM t WHERE ROWNUM <= 2 ORDER BY id"
                ).fetchall(),
            )
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT id FROM t WHERE ROWNUM < 3 ORDER BY id"
                ).fetchall(),
            )

    def test_rownum_with_and_keeps_remaining_predicate(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(2,), (3,)],
                connection.execute(
                    "SELECT id FROM t "
                    "WHERE ROWNUM <= 2 AND id > 1 ORDER BY id"
                ).fetchall(),
            )
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT id FROM t "
                    "WHERE id > 0 AND ROWNUM <= 2 ORDER BY id"
                ).fetchall(),
            )

    def test_rownum_tightens_top_limit(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT TOP 3 id FROM t "
                    "WHERE ROWNUM <= 2 ORDER BY id"
                ).fetchall(),
            )
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT TOP 1 id FROM t "
                    "WHERE ROWNUM <= 2 ORDER BY id"
                ).fetchall(),
            )

    def test_unsafe_or_predicate_is_not_rewritten(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            with self.assertRaises(UnknownColumnError):
                connection.execute(
                    "SELECT id FROM t WHERE ROWNUM <= 2 OR id = 3"
                ).fetchall()

    def test_rownum_with_offset_is_not_rewritten(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            with self.assertRaises(UnknownColumnError):
                connection.execute(
                    "SELECT id FROM t WHERE ROWNUM <= 2 "
                    "ORDER BY id OFFSET 1 ROWS"
                ).fetchall()

    def test_parameterized_rownum_limit(self) -> None:
        with NativeDatabase("auto") as database, database.session() as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT id FROM t WHERE ROWNUM <= ? ORDER BY id",
                    (2,),
                ).fetchall(),
            )


if __name__ == "__main__":
    unittest.main()
