"""MySQL/MariaDB DateTimeOffset insertion compatibility scenarios."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

from dbsqllikemem.engine import NativeDatabase


class MySqlDateTimeOffsetTests(unittest.TestCase):
    def test_mysql_datetime_drops_offset(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE telemetry (id INT, created_at DATETIME)"
            )
            value = datetime(
                2026, 3, 5, 10, 30, 0,
                tzinfo=timezone(timedelta(hours=-3)),
            )
            connection.execute(
                "INSERT INTO telemetry VALUES (:id, :created_at)",
                {"id": 1, "created_at": value},
            )
            stored = connection.execute(
                "SELECT created_at FROM telemetry"
            ).fetchone()[0]
            self.assertEqual(datetime(2026, 3, 5, 10, 30, 0), stored)
            self.assertIsNone(stored.tzinfo)
            self.assertEqual(
                [(1,)],
                connection.execute(
                    "SELECT id FROM telemetry WHERE created_at = "
                    "CAST('2026-03-05 10:30:00' AS DATETIME)"
                ).fetchall(),
            )

    def test_mariadb_datetime_drops_offset(self) -> None:
        with NativeDatabase("mariadb") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE telemetry (id INT, created_at DATETIME)"
            )
            value = datetime(
                2026, 3, 5, 10, 30, 0,
                tzinfo=timezone(timedelta(hours=-3)),
            )
            connection.execute(
                "INSERT INTO telemetry VALUES (:id, :created_at)",
                {"id": 1, "created_at": value},
            )
            self.assertEqual(
                (datetime(2026, 3, 5, 10, 30, 0),),
                connection.execute(
                    "SELECT created_at FROM telemetry"
                ).fetchone(),
            )

    def test_sqlserver_datetimeoffset_preserves_offset(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE telemetry (id INT, created_at DATETIMEOFFSET)"
            )
            value = datetime(
                2026, 3, 5, 10, 30, 0,
                tzinfo=timezone(timedelta(hours=-3)),
            )
            connection.execute(
                "INSERT INTO telemetry VALUES (:id, :created_at)",
                {"id": 1, "created_at": value},
            )
            self.assertEqual(
                (value,),
                connection.execute(
                    "SELECT created_at FROM telemetry"
                ).fetchone(),
            )


if __name__ == "__main__":
    unittest.main()
