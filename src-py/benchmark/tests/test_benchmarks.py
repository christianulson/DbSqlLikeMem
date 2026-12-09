"""Verify the benchmark exposes comparable measurements for both modes."""

import unittest

from dbsqllikemem_benchmarks import measure


class BenchmarkTests(unittest.TestCase):
    def test_reports_counts_and_mode(self):
        for history_size in (0, 5):
            with self.subTest(history_size=history_size):
                result = measure(10, history_size)
                self.assertEqual(10, result["iterations"])
                self.assertEqual(bool(history_size), result["plans_enabled"])
                self.assertGreater(result["queries_per_second"], 0)
