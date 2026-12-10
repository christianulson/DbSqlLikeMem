"""Firebird spaced temporal keywords."""

from __future__ import annotations

from datetime import date, datetime, time
import unittest

from dbsqllikemem.engine import NativeDatabase


class FirebirdTemporalKeywordTests(unittest.TestCase):
    def test_current_date_time_and_timestamp_with_spaces(self) -> None:
        with NativeDatabase("firebird", version="4.0") as database, database.session() as connection:
            row = connection.execute(
                "SELECT CURRENT DATE, CURRENT TIME, CURRENT TIMESTAMP "
                "FROM RDB$DATABASE"
            ).fetchone()
            self.assertIsInstance(row[0], date)
            self.assertIsInstance(row[1], time)
            self.assertIsInstance(row[2], datetime)


if __name__ == "__main__":
    unittest.main()
