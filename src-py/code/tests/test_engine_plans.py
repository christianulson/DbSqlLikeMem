"""Execution plan metadata and performance metric scenarios."""

from __future__ import annotations

import unittest

from dbsqllikemem.engine import NativeDatabase
from dbsqllikemem.engine.connection import ExecutionPlan


class ExecutionPlanTests(unittest.TestCase):
    def test_plan_history_and_select_star_warning(self) -> None:
        with NativeDatabase("mysql") as database, database.session(
            plan_history=8, performance_metrics=True
        ) as connection:
            connection.execute("CREATE TABLE plan_t (id INT PRIMARY KEY, v INT)")
            connection.execute(
                "INSERT INTO plan_t VALUES (1, 10), (2, 20), (3, 30)"
            )
            connection.execute("SELECT * FROM plan_t WHERE id = 2").fetchall()
            plan = connection.last_execution_plan
            self.assertIsNotNone(plan)
            self.assertEqual(plan.input_tables, ("plan_t",))
            self.assertEqual(plan.returned_rows, 1)
            self.assertEqual(plan.actual_rows, 1)
            self.assertEqual(plan.estimated_rows_read, 3)
            self.assertIn("SELECT_STAR", plan.warnings)
            self.assertTrue(plan.recommendations)
            self.assertGreater(plan.estimated_cost, 0)
            self.assertGreaterEqual(plan.rows_per_ms, 0)
            self.assertEqual(connection.execution_plans[-1].sql, plan.sql)
            self.assertLessEqual(len(connection.execution_plans), 8)
            metrics = connection.capture_performance_snapshot().as_dict()
            self.assertIn("parse", metrics)
            self.assertIn("execute", metrics)

    def test_plan_rows_for_dml(self) -> None:
        with NativeDatabase("postgresql") as database, database.session(
            plan_history=4
        ) as connection:
            connection.execute("CREATE TABLE plan_dml (id INT PRIMARY KEY, v INT)")
            connection.execute("INSERT INTO plan_dml VALUES (1, 10)")
            insert_plan = connection.last_execution_plan
            self.assertEqual(insert_plan.affected_rows, 1)
            connection.execute("UPDATE plan_dml SET v = 20 WHERE id = 1")
            update_plan = connection.last_execution_plan
            self.assertEqual(update_plan.affected_rows, 1)
            connection.execute("DELETE FROM plan_dml WHERE id = 1")
            delete_plan = connection.last_execution_plan
            self.assertEqual(delete_plan.affected_rows, 1)

    def test_partition_pruning_plan(self) -> None:
        with NativeDatabase("mysql") as database, database.session(
            plan_history=8
        ) as connection:
            connection.execute(
                "CREATE TABLE partition_t (id INT, year INT) "
                "PARTITION BY RANGE (year) ("
                "PARTITION p2024 VALUES LESS THAN (2025), "
                "PARTITION p2025 VALUES LESS THAN (2026))"
            )
            connection.execute(
                "INSERT INTO partition_t VALUES (1, 2024), (2, 2025)"
            )
            connection.execute(
                "SELECT id, year FROM partition_t WHERE year = 2025"
            ).fetchall()
            self.assertEqual(
                connection.last_execution_plan.partitions_read, ("p2025",)
            )
            connection.execute(
                "SELECT id, year FROM partition_t WHERE year >= 2024"
            ).fetchall()
            self.assertEqual(
                connection.last_execution_plan.partitions_read,
                ("p2024", "p2025"),
            )


    def test_plan_warning_variants(self) -> None:
        with NativeDatabase("postgresql") as database, database.session(
            plan_history=8
        ) as connection:
            connection.execute("CREATE TABLE warn_t (id INT, v INT)")
            connection.execute("INSERT INTO warn_t VALUES (1, 10), (2, 20)")
            connection.execute("SELECT id FROM warn_t").fetchall()
            self.assertEqual(
                connection.last_execution_plan.warnings, ("TABLE_SCAN",)
            )
            connection.execute(
                "SELECT id FROM warn_t ORDER BY id"
            ).fetchall()
            self.assertEqual(
                connection.last_execution_plan.warnings,
                ("TABLE_SCAN", "SORT_WITHOUT_LIMIT"),
            )
            connection.execute("UPDATE warn_t SET v = v + 1")
            self.assertEqual(
                connection.last_execution_plan.warnings,
                ("UNBOUNDED_MUTATION",),
            )
            connection.execute("DELETE FROM warn_t")
            self.assertEqual(
                connection.last_execution_plan.warnings,
                ("UNBOUNDED_MUTATION",),
            )
            connection.execute("SELECT id FROM warn_t WHERE id = 1").fetchall()
            self.assertEqual(connection.last_execution_plan.warnings, ())
            self.assertEqual(connection.last_execution_plan.recommendations, ())

    def test_plan_metadata_scores_and_summaries(self) -> None:
        clean = ExecutionPlan("SELECT 1", "SELECT 1", (), 1.0, 0)
        self.assertEqual(clean.metadata_version, 1)
        self.assertEqual(clean.risk_score, 0)
        self.assertEqual(clean.quality_grade, "A")
        self.assertEqual(clean.noise_score, 0)
        self.assertIsNone(clean.primary_warning)
        self.assertEqual(clean.warning_summary, "")
        self.assertEqual(clean.top_actions, ())

        one = ExecutionPlan(
            "SELECT * FROM t",
            "SELECT * FROM t",
            (),
            1.0,
            1,
            warnings=("SELECT_STAR",),
            recommendations=("Select only the required columns",),
        )
        self.assertEqual(one.risk_score, 30)
        self.assertEqual(one.quality_grade, "B")
        self.assertEqual(one.primary_warning, "SELECT_STAR")
        self.assertEqual(one.warning_summary, "SELECT_STAR")
        self.assertEqual(one.primary_cause_group, "ProjectionShape")
        self.assertEqual(one.performance_band, "Fast")
        self.assertEqual(
            one.flags,
            "hasWarnings:true;hasIndexRecommendations:true",
        )
        self.assertRegex(one.correlation_id, r"^[0-9a-f]{32}$")
        self.assertEqual(
            one.delta_from(clean),
            "riskDelta:+30;elapsedMsDelta:+0",
        )
        self.assertEqual(
            one.recommendation_summary, "Select only the required columns"
        )
        self.assertEqual(
            one.top_actions, ("Select only the required columns",)
        )

        many = ExecutionPlan(
            "SELECT * FROM t",
            "SELECT * FROM t",
            (),
            1.0,
            1,
            warnings=("A", "B", "C", "D"),
            recommendations=("r1", "r2", "r3", "r4"),
        )
        self.assertEqual(many.risk_score, 100)
        self.assertEqual(many.quality_grade, "D")
        self.assertEqual(many.primary_warning, "A")
        self.assertEqual(many.warning_summary, "A, B, C, D")
        self.assertEqual(many.top_actions, ("r1", "r2", "r3"))

        slow = ExecutionPlan(
            "SELECT * FROM t",
            "SELECT * FROM t",
            (),
            50.0,
            1,
        )
        self.assertEqual(slow.quality_grade, "C")
    def test_formatted_plan_metadata_lines(self) -> None:
        plan = ExecutionPlan(
            "SELECT * FROM plan_t",
            "SELECT * FROM plan_t",
            (),
            12.5,
            3,
            returned_rows=3,
            input_tables=("plan_t",),
            estimated_rows_read=120,
            selectivity_pct=2.5,
            warnings=("TABLE_SCAN", "SELECT_STAR"),
            recommendations=("Add a WHERE clause", "Select only columns"),
        )
        text = plan.format_text()
        self.assertEqual(str(plan), text)
        for line in (
            "- InputTables: plan_t",
            "- EstimatedRowsRead: 120",
            "- ActualRows: 3",
            "- SelectivityPct: 2.50",
            "- PlanMetadataVersion: 1",
            f"- PlanCorrelationId: {plan.correlation_id}",
            "- PlanFlags: hasWarnings:true;hasIndexRecommendations:true",
            "- PlanPerformanceBand: Moderate",
            "- PlanRiskScore: 60",
            "- PlanQualityGrade: D",
            "- PlanWarningSummary: TABLE_SCAN, SELECT_STAR",
            "- PlanPrimaryWarning: TABLE_SCAN",
            "- PlanPrimaryCauseGroup: MissingFilter",
            "- PlanTopActions: Add a WHERE clause;Select only columns",
        ):
            self.assertIn(line, text)
        text_pt = plan.format_text("pt")
        for line in (
            "- TabelasEntrada: plan_t",
            "- LinhasEstimadasLidas: 120",
            "- LinhasReais: 3",
            "- VersaoMetadadosPlano: 1",
            f"- IdCorrelacaoPlano: {plan.correlation_id}",
            "- BandaDesempenhoPlano: Moderate",
            "- ScoreRiscoPlano: 60",
            "- NotaQualidadePlano: D",
            "- ResumoAlertasPlano: TABLE_SCAN, SELECT_STAR",
            "- AlertaPrimarioPlano: TABLE_SCAN",
            "- GrupoCausaPrimariaPlano: MissingFilter",
            "- AcoesPrioritariasPlano: Add a WHERE clause;Select only columns",
        ):
            self.assertIn(line, text_pt)
        localized = {
            "es": ("TablasEntrada", "- PuntuacionRiesgoPlan: 60"),
            "fr": ("TablesEntree", "- ScoreRisquePlan: 60"),
            "it": ("TabelleIngresso", "- PunteggioRischioPiano: 60"),
            "de": ("Eingabetabellen", "- PlanRisikoScore: 60"),
        }
        for locale, (input_label, risk_line) in localized.items():
            with self.subTest(locale=locale):
                localized_text = plan.format_text(locale)
                self.assertIn(f"- {input_label}: plan_t", localized_text)
                self.assertIn(risk_line, localized_text)
        self.assertEqual(plan.format_text("xx"), text)

    def test_plan_delta_severity_and_warning_counts(self) -> None:
        previous = ExecutionPlan(
            "SELECT * FROM plan_t",
            "SELECT * FROM plan_t",
            (),
            1.0,
            1,
            warnings=("TABLE_SCAN",),
        )
        current = ExecutionPlan(
            "SELECT * FROM plan_t",
            "SELECT * FROM plan_t",
            (),
            12.0,
            1,
            warnings=("SORT_WITHOUT_LIMIT",),
            recommendations=("Add LIMIT",),
        )
        text = current.format_text(previous=previous, context="dev")
        self.assertIn("- PlanDelta: riskDelta:+0;elapsedMsDelta:+11", text)
        self.assertIn(
            "- PlanSeverityHint: context:dev;level:Info", text
        )
        self.assertIn(
            "- PlanWarningCounts: high:0;warning:1;info:0", text
        )
        prod = current.format_text(context="prod")
        self.assertIn(
            "- PlanSeverityHint: context:prod;level:Warning", prod
        )
        pt = current.format_text("pt", previous=previous)
        self.assertIn("- DeltaPlano: riskDelta:+0;elapsedMsDelta:+11", pt)


if __name__ == "__main__":
    unittest.main()
