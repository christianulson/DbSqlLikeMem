"""MySQL partition pruning scenarios ported from the C# MySqlMockTests."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase


class MySqlPartitionPruningTests(unittest.TestCase):
    def _seed(self, connection) -> None:
        connection.execute(
            "CREATE TABLE archive_events ("
            "Id INT NOT NULL, TenantId INT NOT NULL, CreatedAt DATETIME NOT NULL, "
            "PRIMARY KEY (Id, TenantId)) "
            "PARTITION BY RANGE (YEAR(CreatedAt)) ("
            "PARTITION p2024 VALUES LESS THAN (2025), "
            "PARTITION pmax VALUES LESS THAN MAXVALUE)"
        )
        connection.execute(
            "INSERT INTO archive_events VALUES "
            "(1, 10, '2024-10-01'), (2, 20, '2026-10-01')"
        )

    def test_maxvalue_partition_routes_and_filters(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            self._seed(connection)
            table = database.database.get_table("archive_events")
            self.assertEqual(("p2024", "pmax"), table.partition_names)
            self.assertEqual(
                [(2,)],
                connection.execute(
                    "SELECT Id FROM archive_events PARTITION (pmax) ORDER BY Id"
                ).fetchall(),
            )
            connection.execute(
                "INSERT INTO archive_events VALUES (3, 30, '2030-01-01')"
            )
            self.assertEqual(
                "pmax",
                table.row_partition(len(table.rows) - 1),
            )

    def test_year_equality_prunes_rows(self) -> None:
        with NativeDatabase("mysql") as database, database.session(plan_history=2) as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT Id FROM archive_events "
                    "WHERE YEAR(CreatedAt) = 2024 ORDER BY Id"
                ).fetchall(),
            )
            self.assertEqual(
                ("p2024",),
                connection.last_execution_plan.partitions_read,
            )

    def test_year_between_prunes_rows(self) -> None:
        with NativeDatabase("mysql") as database, database.session(plan_history=2) as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT Id FROM archive_events "
                    "WHERE YEAR(CreatedAt) BETWEEN 2024 AND 2024 ORDER BY Id"
                ).fetchall(),
            )
            self.assertEqual(
                ("p2024",),
                connection.last_execution_plan.partitions_read,
            )
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT Id FROM archive_events "
                    "WHERE YEAR(CreatedAt) BETWEEN 2024 AND 2026 ORDER BY Id"
                ).fetchall(),
            )
            self.assertEqual(
                ("p2024", "pmax"),
                connection.last_execution_plan.partitions_read,
            )

    def test_year_comparison_prunes_rows(self) -> None:
        with NativeDatabase("mysql") as database, database.session(plan_history=2) as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT Id FROM archive_events "
                    "WHERE YEAR(CreatedAt) >= 2024 "
                    "AND YEAR(CreatedAt) < 2025 ORDER BY Id"
                ).fetchall(),
            )
            self.assertEqual(
                ("p2024",),
                connection.last_execution_plan.partitions_read,
            )
            self.assertEqual(
                [(2,)],
                connection.execute(
                    "SELECT Id FROM archive_events "
                    "WHERE YEAR(CreatedAt) >= 2025 ORDER BY Id"
                ).fetchall(),
            )
            self.assertEqual(
                ("pmax",),
                connection.last_execution_plan.partitions_read,
            )

    def test_extract_year_between_and_comparison(self) -> None:
        with NativeDatabase("mysql") as database, database.session(plan_history=2) as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT Id FROM archive_events "
                    "WHERE EXTRACT(YEAR FROM CreatedAt) BETWEEN 2024 AND 2026 "
                    "ORDER BY Id"
                ).fetchall(),
            )
            self.assertEqual(
                ("p2024", "pmax"),
                connection.last_execution_plan.partitions_read,
            )
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT Id FROM archive_events "
                    "WHERE EXTRACT(YEAR FROM CreatedAt) >= 2024 "
                    "AND EXTRACT(YEAR FROM CreatedAt) < 2025 ORDER BY Id"
                ).fetchall(),
            )
            self.assertEqual(
                ("p2024",),
                connection.last_execution_plan.partitions_read,
            )

    def test_reversed_year_comparison(self) -> None:
        with NativeDatabase("mysql") as database, database.session(plan_history=2) as connection:
            self._seed(connection)
            self.assertEqual(
                [(1,), (2,)],
                connection.execute(
                    "SELECT Id FROM archive_events "
                    "WHERE 2024 <= EXTRACT(YEAR FROM CreatedAt) ORDER BY Id"
                ).fetchall(),
            )
            self.assertEqual(
                ("p2024", "pmax"),
                connection.last_execution_plan.partitions_read,
            )

    def test_or_predicates_union_partitions(self) -> None:
        with NativeDatabase("mysql") as database, database.session(plan_history=2) as connection:
            self._seed(connection)
            for predicate, expected in (
                ("YEAR(CreatedAt) = 2024 OR YEAR(CreatedAt) = 2026", [(1,), (2,)]),
                (
                    "YEAR(CreatedAt) = 2024 OR "
                    "YEAR(CreatedAt) BETWEEN 2025 AND 2026",
                    [(1,), (2,)],
                ),
                ("YEAR(CreatedAt) = 2024 OR YEAR(CreatedAt) IN (2026)", [(1,), (2,)]),
                (
                    "(YEAR(CreatedAt) = 2024 OR "
                    "YEAR(CreatedAt) BETWEEN 2025 AND 2025)",
                    [(1,)],
                ),
            ):
                with self.subTest(predicate=predicate):
                    self.assertEqual(
                        expected,
                        connection.execute(
                            "SELECT Id FROM archive_events "
                            f"WHERE {predicate} ORDER BY Id"
                        ).fetchall(),
                    )
                    self.assertEqual(
                        ("p2024", "pmax"),
                        connection.last_execution_plan.partitions_read,
                    )

    def test_not_between_uses_complement(self) -> None:
        with NativeDatabase("mysql") as database, database.session(plan_history=2) as connection:
            self._seed(connection)
            self.assertEqual(
                [(2,)],
                connection.execute(
                    "SELECT Id FROM archive_events "
                    "WHERE YEAR(CreatedAt) NOT BETWEEN 2024 AND 2024 ORDER BY Id"
                ).fetchall(),
            )
            self.assertEqual(
                ("pmax",),
                connection.last_execution_plan.partitions_read,
            )


if __name__ == "__main__":
    unittest.main()
