"""LIKE escape semantics across provider dialects."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase, ProgrammingError


class LikeEscapeTests(unittest.TestCase):
    def test_mysql_default_backslash_escape(self) -> None:
        for provider in ("mysql", "mariadb"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    self.assertEqual(
                        [("Jo\\_%",)],
                        connection.execute("SELECT 'Jo\\_%'").fetchall(),
                    )
                    self.assertEqual(
                        [(True,)],
                        connection.execute(
                            "SELECT 'Jo_n' LIKE 'Jo\\_%'"
                        ).fetchall(),
                    )
                    self.assertEqual(
                        [(False,)],
                        connection.execute(
                            "SELECT 'Joan' LIKE 'Jo\\_%'"
                        ).fetchall(),
                    )

    def test_ansi_dialects_have_no_default_escape(self) -> None:
        for provider in ("postgresql", "sqlite"):
            with self.subTest(provider=provider):
                with NativeDatabase(provider) as database, database.session() as connection:
                    self.assertEqual(
                        [(False,)],
                        connection.execute(
                            "SELECT 'Jo_n' LIKE 'Jo\\_%'"
                        ).fetchall(),
                    )

    def test_explicit_escape_character(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            self.assertEqual(
                [(True, False)],
                connection.execute(
                    "SELECT 'Jo_n' LIKE 'Jo#_%' ESCAPE '#', "
                    "'Joan' LIKE 'Jo#_%' ESCAPE '#'"
                ).fetchall(),
            )

    def test_multi_character_escape_is_rejected(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            with self.assertRaises(ProgrammingError) as failure:
                connection.execute(
                    "SELECT 'Jo_n' LIKE 'Jo##_%' ESCAPE '##'"
                )
            self.assertIn("single character", str(failure.exception))


if __name__ == "__main__":
    unittest.main()
