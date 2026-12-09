"""Tests for the native engine foundation and first execution slice."""

from __future__ import annotations

from decimal import Decimal
import unittest

from dbsqllikemem.engine import (
    CheckConstraintError,
    Column,
    DataTooLongError,
    DataTruncatedError,
    DuplicateKeyError,
    ForeignKeyViolationError,
    NativeDatabase,
    NullViolationError,
    ProgrammingError,
    ReferencedRowError,
    TableNotFoundError,
    UnknownColumnError,
)


class NativeEngineCoreTests(unittest.TestCase):
    """Exercise the parser, executor, validations and transaction snapshots."""

    def make_users(self, provider: str = "sqlite") -> NativeDatabase:
        database = NativeDatabase(provider)
        database.add_table(
            "users",
            Column("id", int),
            Column("name", str, nullable=False),
            Column("age", int, nullable=True),
            primary_key=("id",),
        )
        database.seed(
            "users",
            ("id", "name", "age"),
            [(1, "Alice", 30), (2, "Bob", 25), (3, "Carol", None)],
        )
        return database

    def test_select_with_parameters(self) -> None:
        with self.make_users() as database, database.session() as connection:
            rows = connection.execute(
                "SELECT name FROM users WHERE id = ?", (1,)
            ).fetchall()
            self.assertEqual(rows, [("Alice",)])

    def test_named_parameters(self) -> None:
        with self.make_users() as database, database.session() as connection:
            rows = connection.execute(
                "SELECT name FROM users WHERE id = :identifier", {"identifier": 2}
            ).fetchall()
            self.assertEqual(rows, [("Bob",)])

    def test_select_without_from(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            self.assertEqual(connection.execute("SELECT 1 + 1 AS total").fetchall(), [(2,)])
            self.assertEqual(connection.execute("SELECT ? AS value", (5,)).fetchall(), [(5,)])

    def test_create_table_ddl_and_identity(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(20) NOT NULL)"
            )
            cursor = connection.execute("INSERT INTO events (name) VALUES ('created')")
            self.assertEqual(cursor.lastrowid, 1)
            connection.execute("INSERT INTO events (name) VALUES ('updated')")
            rows = connection.execute("SELECT id, name FROM events ORDER BY id").fetchall()
            self.assertEqual(rows, [(1, "created"), (2, "updated")])

    def test_insert_applies_defaults(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE tasks (id INTEGER PRIMARY KEY, status VARCHAR(10) DEFAULT 'new')"
            )
            connection.execute("INSERT INTO tasks (id) VALUES (1)")
            rows = connection.execute("SELECT id, status FROM tasks").fetchall()
            self.assertEqual(rows, [(1, "new")])

    def test_insert_applies_temporal_default(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE logs (id INTEGER PRIMARY KEY, created DATETIME DEFAULT CURRENT_TIMESTAMP)"
            )
            connection.execute("INSERT INTO logs (id) VALUES (1)")
            created = connection.execute("SELECT created FROM logs").fetchone()[0]
            self.assertIsNotNone(created)

    def test_identity_override_requires_flag(self) -> None:
        with NativeDatabase() as database:
            with database.session() as connection:
                connection.execute(
                    "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(20))"
                )
                connection.execute("INSERT INTO items (name) VALUES ('auto')")
                self.assertEqual(connection.execute("SELECT id FROM items").fetchall(), [(1,)])
            table = database.database.get_table("items")
            table.allow_identity_insert = True
            with database.session() as connection:
                connection.execute("INSERT INTO items (id, name) VALUES (10, 'manual')")
                connection.execute("INSERT INTO items (name) VALUES ('next')")
                ids = connection.execute("SELECT id FROM items ORDER BY id").fetchall()
                self.assertEqual(ids, [(1,), (10,), (11,)])

    def test_primary_key_duplicate_raises_code(self) -> None:
        with self.make_users() as database, database.session() as connection:
            with self.assertRaises(DuplicateKeyError) as caught:
                connection.execute("INSERT INTO users (id, name) VALUES (1, 'Other')")
            self.assertEqual(caught.exception.code, 1062)
            self.assertEqual(caught.exception.provider, "sqlite")

    def test_not_null_raises_code(self) -> None:
        with self.make_users() as database, database.session() as connection:
            with self.assertRaises(NullViolationError) as caught:
                connection.execute("INSERT INTO users (id, name) VALUES (4, NULL)")
            self.assertEqual(caught.exception.code, 1048)

    def test_data_too_long_raises_code(self) -> None:
        with self.make_users() as database, database.session() as connection:
            with self.assertRaises(DataTooLongError) as caught:
                connection.execute(
                    "INSERT INTO users (id, name) VALUES (?, ?)", (4, "x" * 256)
                )
            self.assertEqual(caught.exception.code, 1406)

    def test_decimal_scale_raises_code(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE prices (id INTEGER PRIMARY KEY, amount DECIMAL(10,2))")
            connection.execute("INSERT INTO prices (id, amount) VALUES (1, 1.23)")
            with self.assertRaises(DataTruncatedError) as caught:
                connection.execute("INSERT INTO prices (id, amount) VALUES (2, 1.234)")
            self.assertEqual(caught.exception.code, 1265)

    def test_unknown_column_raises_code(self) -> None:
        with self.make_users() as database, database.session() as connection:
            with self.assertRaises(UnknownColumnError) as caught:
                connection.execute("SELECT missing FROM users").fetchall()
            self.assertEqual(caught.exception.code, 1054)

    def test_where_operators(self) -> None:
        with NativeDatabase() as database:
            database.add_table(
                "people",
                Column("id", int),
                Column("name", str),
                Column("age", int),
                Column("nickname", str),
                primary_key=("id",),
            )
            database.seed(
                "people",
                ("id", "name", "age", "nickname"),
                [
                    (1, "Alice", 30, None),
                    (2, "Bob", 25, "bobby"),
                    (3, "Carol", 41, None),
                ],
            )
            with database.session() as connection:
                self.assertEqual(
                    connection.execute(
                        "SELECT id FROM people WHERE age >= 30 AND id IN (1, 3) ORDER BY id"
                    ).fetchall(),
                    [(1,), (3,)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT id FROM people WHERE name LIKE 'a%' ORDER BY id"
                    ).fetchall(),
                    [(1,)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT id FROM people WHERE age BETWEEN 20 AND 30 ORDER BY id"
                    ).fetchall(),
                    [(1,), (2,)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT id FROM people WHERE nickname IS NULL ORDER BY id"
                    ).fetchall(),
                    [(1,), (3,)],
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT id FROM people WHERE name NOT LIKE 'A%' ORDER BY id"
                    ).fetchall(),
                    [(2,), (3,)],
                )

    def test_order_limit_offset(self) -> None:
        with self.make_users() as database, database.session() as connection:
            rows = connection.execute(
                "SELECT id FROM users ORDER BY id DESC LIMIT 2 OFFSET 1"
            ).fetchall()
            self.assertEqual(rows, [(2,), (1,)])

    def test_group_by_and_aggregates(self) -> None:
        with NativeDatabase() as database:
            database.add_table(
                "orders",
                Column("id", int),
                Column("city", str),
                Column("amount", int),
                primary_key=("id",),
            )
            database.seed(
                "orders",
                ("id", "city", "amount"),
                [(1, "Sao Paulo", 10), (2, "Sao Paulo", 20), (3, "Rio", 5)],
            )
            with database.session() as connection:
                rows = connection.execute(
                    "SELECT city, COUNT(*) AS total, SUM(amount) AS total_amount "
                    "FROM orders GROUP BY city ORDER BY city"
                ).fetchall()
                self.assertEqual(rows, [("Rio", 1, 5), ("Sao Paulo", 2, 30)])
                filtered = connection.execute(
                    "SELECT city, COUNT(*) AS total FROM orders GROUP BY city "
                    "HAVING COUNT(*) > 1"
                ).fetchall()
                self.assertEqual(filtered, [("Sao Paulo", 2)])
                average = connection.execute("SELECT AVG(amount) FROM orders").fetchone()
                self.assertEqual(average, (Decimal(35) / Decimal(3),))
                count = connection.execute("SELECT COUNT(*) FROM orders").fetchone()
                self.assertEqual(count, (3,))

    def test_left_join(self) -> None:
        with NativeDatabase() as database:
            database.add_table(
                "users",
                Column("id", int),
                Column("name", str),
                primary_key=("id",),
            )
            database.add_table(
                "orders",
                Column("id", int),
                Column("user_id", int),
                Column("total", int),
                primary_key=("id",),
            )
            database.seed("users", ("id", "name"), [(1, "Alice"), (2, "Bob")])
            database.seed("orders", ("id", "user_id", "total"), [(10, 1, 50)])
            with database.session() as connection:
                rows = connection.execute(
                    "SELECT u.name, o.total FROM users u "
                    "LEFT JOIN orders o ON u.id = o.user_id ORDER BY u.id"
                ).fetchall()
                self.assertEqual(rows, [("Alice", 50), ("Bob", None)])

    def test_update_and_delete(self) -> None:
        with self.make_users() as database, database.session() as connection:
            cursor = connection.execute(
                "UPDATE users SET age = 26 WHERE name = 'Bob'"
            )
            self.assertEqual(cursor.rowcount, 1)
            self.assertEqual(
                connection.execute("SELECT age FROM users WHERE id = 2").fetchone(), (26,)
            )
            cursor = connection.execute("DELETE FROM users WHERE id = 3")
            self.assertEqual(cursor.rowcount, 1)
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM users").fetchone(), (2,))

    def test_transaction_rollback_and_commit(self) -> None:
        with self.make_users() as database:
            with self.assertRaises(RuntimeError):
                with database.session() as connection:
                    connection.execute("INSERT INTO users (id, name) VALUES (4, 'Dave')")
                    raise RuntimeError("boom")
            with database.session() as connection:
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM users").fetchone(), (3,)
                )
                connection.execute("INSERT INTO users (id, name) VALUES (4, 'Dave')")
            with database.session() as connection:
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM users").fetchone(), (4,)
                )

    def test_savepoint_rollback_to(self) -> None:
        with self.make_users() as database:
            with database.connect() as connection:
                connection.begin()
                connection.execute("INSERT INTO users (id, name) VALUES (4, 'Dave')")
                connection.execute("SAVEPOINT checkpoint")
                connection.execute("INSERT INTO users (id, name) VALUES (5, 'Eve')")
                connection.execute("ROLLBACK TO SAVEPOINT checkpoint")
                self.assertEqual(
                    connection.execute("SELECT id FROM users WHERE id >= 4").fetchall(), [(4,)]
                )
                connection.execute("RELEASE SAVEPOINT checkpoint")
                connection.execute("COMMIT")
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM users").fetchone(), (4,)
                )

    def test_executemany(self) -> None:
        with self.make_users() as database, database.session() as connection:
            cursor = connection.executemany(
                "INSERT INTO users (id, name) VALUES (?, ?)",
                [(4, "Dave"), (5, "Eve")],
            )
            self.assertEqual(cursor.rowcount, 2)
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM users").fetchone(), (5,)
            )

    def test_provider_collation_case_sensitive(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE names (name VARCHAR(20))")
            connection.execute("INSERT INTO names (name) VALUES ('Alice')")
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM names WHERE name = 'alice'").fetchone(),
                (0,),
            )
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM names WHERE name LIKE 'a%'").fetchone(),
                (0,),
            )

    def test_mysql_collation_case_insensitive(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE names (name VARCHAR(20))")
            connection.execute("INSERT INTO names (name) VALUES ('Alice')")
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM names WHERE name = 'alice'").fetchone(),
                (1,),
            )
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM names WHERE name LIKE 'a%'").fetchone(),
                (1,),
            )

    def test_drop_table(self) -> None:
        with self.make_users() as database, database.session() as connection:
            connection.execute("DROP TABLE users")
            with self.assertRaises(TableNotFoundError):
                connection.execute("SELECT * FROM users").fetchall()

    def test_create_schema_and_qualified_table(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE SCHEMA sales")
            connection.execute("CREATE TABLE sales.orders (id INTEGER PRIMARY KEY, total INT)")
            connection.execute("INSERT INTO sales.orders (id, total) VALUES (1, 99)")
            self.assertEqual(
                connection.execute("SELECT total FROM sales.orders").fetchall(), [(99,)]
            )

    def test_unique_constraint_raises_code(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE codes (code VARCHAR(10) UNIQUE)")
            connection.execute("INSERT INTO codes (code) VALUES ('A')")
            with self.assertRaises(DuplicateKeyError) as caught:
                connection.execute("INSERT INTO codes (code) VALUES ('A')")
            self.assertEqual(caught.exception.code, 1062)

    def test_composite_unique_constraint(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE pairs (a INTEGER, b INTEGER, UNIQUE (a, b))"
            )
            connection.execute("INSERT INTO pairs (a, b) VALUES (1, 2)")
            connection.execute("INSERT INTO pairs (a, b) VALUES (2, 1)")
            with self.assertRaises(DuplicateKeyError):
                connection.execute("INSERT INTO pairs (a, b) VALUES (1, 2)")

    def test_foreign_key_insert_and_delete(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE parents (id INTEGER PRIMARY KEY)")
            connection.execute(
                "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER, "
                "FOREIGN KEY (parent_id) REFERENCES parents (id))"
            )
            connection.execute("INSERT INTO parents (id) VALUES (1)")
            connection.execute("INSERT INTO children (id, parent_id) VALUES (10, 1)")
            with self.assertRaises(ForeignKeyViolationError) as caught:
                connection.execute("INSERT INTO children (id, parent_id) VALUES (11, 99)")
            self.assertEqual(caught.exception.code, 1452)
            with self.assertRaises(ReferencedRowError) as caught:
                connection.execute("DELETE FROM parents WHERE id = 1")
            self.assertEqual(caught.exception.code, 1451)

    def test_foreign_key_on_delete_cascade(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE parents (id INTEGER PRIMARY KEY)")
            connection.execute(
                "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER, "
                "FOREIGN KEY (parent_id) REFERENCES parents (id) ON DELETE CASCADE)"
            )
            connection.execute("INSERT INTO parents (id) VALUES (1)")
            connection.execute("INSERT INTO children (id, parent_id) VALUES (10, 1)")
            connection.execute("DELETE FROM parents WHERE id = 1")
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM children").fetchone(), (0,)
            )

    def test_check_constraint(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE values_table (n INTEGER CHECK (n > 0))")
            connection.execute("INSERT INTO values_table (n) VALUES (1)")
            with self.assertRaises(CheckConstraintError):
                connection.execute("INSERT INTO values_table (n) VALUES (0)")

    def test_select_star_and_alias_order(self) -> None:
        with self.make_users() as database, database.session() as connection:
            rows = connection.execute("SELECT * FROM users ORDER BY id").fetchall()
            self.assertEqual(rows[0], (1, "Alice", 30))
            rows = connection.execute(
                "SELECT id AS identifier FROM users ORDER BY identifier DESC LIMIT 1"
            ).fetchall()
            self.assertEqual(rows, [(3,)])

    def test_union_all_and_multi_statement_cursor(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            with connection.execute(
                "SELECT 1 AS first UNION ALL SELECT 2; SELECT 3 AS second; SELECT 4"
            ) as cursor:
                self.assertEqual(cursor.fetchall(), [(1,), (2,)])
                self.assertTrue(cursor.nextset())
                self.assertEqual(cursor.fetchall(), [(3,)])
                self.assertTrue(cursor.nextset())
                self.assertEqual(cursor.fetchall(), [(4,)])
                self.assertIsNone(cursor.nextset())

    def test_union_distinct(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            rows = connection.execute(
                "SELECT 1 AS value UNION SELECT 1 UNION SELECT 2 ORDER BY value"
            ).fetchall()
            self.assertEqual(rows, [(1,), (2,)])

    def test_insert_select_and_returning(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE source (id INT PRIMARY KEY, name VARCHAR(20))")
            connection.execute("CREATE TABLE target (id INT PRIMARY KEY, name VARCHAR(20))")
            connection.execute("INSERT INTO source VALUES (1, 'a'), (2, 'b')")
            cursor = connection.execute(
                "INSERT INTO target SELECT id, name FROM source WHERE id = 1 RETURNING id, name"
            )
            self.assertEqual(cursor.fetchall(), [(1, "a")])
            self.assertEqual(
                connection.execute("SELECT * FROM target").fetchall(), [(1, "a")]
            )

    def test_insert_default_values(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(20) DEFAULT 'x')"
            )
            connection.execute("INSERT INTO t DEFAULT VALUES")
            self.assertEqual(connection.execute("SELECT id, name FROM t").fetchall(), [(1, "x")])

    def test_on_conflict_do_nothing_and_update(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)")
            connection.execute("INSERT INTO t VALUES (1, 1)")
            connection.execute("INSERT INTO t VALUES (1, 2) ON CONFLICT (id) DO NOTHING")
            self.assertEqual(connection.execute("SELECT n FROM t").fetchall(), [(1,)])
            connection.execute(
                "INSERT INTO t VALUES (1, 3) ON CONFLICT (id) DO UPDATE SET n = excluded.n"
            )
            self.assertEqual(connection.execute("SELECT n FROM t").fetchall(), [(3,)])

    def test_on_duplicate_key_update(self) -> None:
        with NativeDatabase("mysql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)")
            connection.execute("INSERT INTO t VALUES (1, 1)")
            connection.execute(
                "INSERT INTO t VALUES (1, 2) ON DUPLICATE KEY UPDATE n = VALUES(n)"
            )
            self.assertEqual(connection.execute("SELECT n FROM t").fetchall(), [(2,)])

    def test_sequences(self) -> None:
        with NativeDatabase("sqlserver", 2022) as database, database.session() as connection:
            connection.execute("CREATE SEQUENCE dbo.orders START WITH 3 INCREMENT BY 5")
            self.assertEqual(
                connection.execute("SELECT NEXT VALUE FOR dbo.orders").fetchall(), [(3,)]
            )
            self.assertEqual(
                connection.execute("SELECT NEXT VALUE FOR dbo.orders").fetchall(), [(8,)]
            )
            connection.execute("ALTER SEQUENCE dbo.orders RESTART WITH 25")
            self.assertEqual(
                connection.execute("SELECT NEXT VALUE FOR dbo.orders").fetchall(), [(25,)]
            )
            connection.execute("DROP SEQUENCE dbo.orders")
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.register_sequence("public.orders", start=5)
            self.assertEqual(
                connection.execute("SELECT nextval('public.orders')").fetchall(), [(5,)]
            )
            self.assertEqual(
                connection.execute("SELECT currval('public.orders')").fetchall(), [(5,)]
            )
            connection.execute("SELECT setval('public.orders', 30, false)")
            self.assertEqual(
                connection.execute("SELECT nextval('public.orders')").fetchall(), [(30,)]
            )

    def test_views(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20))")
            connection.execute("INSERT INTO users VALUES (1, 'a'), (2, 'b')")
            connection.execute(
                "CREATE VIEW active_users AS SELECT id, name FROM users WHERE id > 1"
            )
            self.assertEqual(
                connection.execute("SELECT * FROM active_users").fetchall(), [(2, "b")]
            )
            connection.execute("DROP VIEW active_users")
            with self.assertRaises(TableNotFoundError):
                connection.execute("SELECT * FROM active_users").fetchall()

    def test_indexes_and_unique_enforcement(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20))")
            connection.execute("INSERT INTO users VALUES (1, 'a')")
            connection.execute("CREATE INDEX idx_users_name ON users (name)")
            connection.execute("DROP INDEX idx_users_name")
            connection.execute("CREATE UNIQUE INDEX uq_users_name ON users (name)")
            with self.assertRaises(DuplicateKeyError):
                connection.execute("INSERT INTO users VALUES (2, 'a')")

    def test_temporary_tables_are_connection_scoped(self) -> None:
        with NativeDatabase() as database:
            with database.session() as first:
                first.execute("CREATE TEMP TABLE items (id INT)")
                first.execute("INSERT INTO items VALUES (1)")
                self.assertEqual(first.execute("SELECT * FROM items").fetchall(), [(1,)])
            with database.session() as second:
                with self.assertRaises(TableNotFoundError):
                    second.execute("SELECT * FROM items").fetchall()

    def test_alter_table(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY)")
            connection.execute("ALTER TABLE t ADD COLUMN name VARCHAR(20) DEFAULT 'x'")
            connection.execute("INSERT INTO t (id) VALUES (1)")
            self.assertEqual(connection.execute("SELECT * FROM t").fetchall(), [(1, "x")])
            connection.execute("ALTER TABLE t RENAME COLUMN name TO label")
            self.assertEqual(connection.execute("SELECT label FROM t").fetchall(), [("x",)])
            connection.execute("ALTER TABLE t DROP COLUMN label")
            self.assertEqual(connection.execute("SELECT * FROM t").fetchall(), [(1,)])
            connection.execute("ALTER TABLE t RENAME TO t2")
            self.assertEqual(connection.execute("SELECT * FROM t2").fetchall(), [(1,)])

    def test_rowcount_probe(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT)")
            connection.execute("INSERT INTO t VALUES (1), (2), (3)")
            self.assertEqual(connection.execute("SELECT @@ROWCOUNT").fetchall(), [(3,)])
            self.assertEqual(connection.execute("SELECT ROWCOUNT()").fetchall(), [(3,)])

    def test_cte_and_recursive_cte(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)")
            connection.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
            rows = connection.execute(
                "WITH filtered AS (SELECT id, n FROM t WHERE n > 10) "
                "SELECT id FROM filtered ORDER BY id"
            ).fetchall()
            self.assertEqual(rows, [(2,), (3,)])
            rows = connection.execute(
                "WITH RECURSIVE nums(n) AS ("
                "SELECT 1 UNION ALL SELECT n + 1 FROM nums WHERE n < 5) "
                "SELECT n FROM nums ORDER BY n"
            ).fetchall()
            self.assertEqual(rows, [(1,), (2,), (3,), (4,), (5,)])

    def test_subqueries(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)")
            connection.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
            self.assertEqual(
                connection.execute("SELECT (SELECT MAX(n) FROM t) AS m").fetchall(),
                [(30,)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE n >= 20) ORDER BY id"
                ).fetchall(),
                [(2,), (3,)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id FROM t WHERE EXISTS ("
                    "SELECT 1 FROM t AS other WHERE other.id = t.id AND other.n = 20)"
                ).fetchall(),
                [(2,)],
            )

    def test_window_functions(self) -> None:
        with NativeDatabase() as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, g VARCHAR(10), n INT)")
            connection.execute(
                "INSERT INTO t VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'b', 40)"
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn "
                    "FROM t ORDER BY id"
                ).fetchall(),
                [(1, 1), (2, 2), (3, 1), (4, 2)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, SUM(n) OVER (PARTITION BY g ORDER BY id) AS s "
                    "FROM t ORDER BY id"
                ).fetchall(),
                [(1, 10), (2, 30), (3, 30), (4, 70)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT id, LAG(n) OVER (ORDER BY id) AS previous FROM t ORDER BY id"
                ).fetchall(),
                [(1, None), (2, 10), (3, 20), (4, 30)],
            )

    def test_merge(self) -> None:
        with NativeDatabase("sqlserver") as database, database.session() as connection:
            connection.execute("CREATE TABLE target (id INT PRIMARY KEY, n INT)")
            connection.execute("CREATE TABLE source (id INT PRIMARY KEY, n INT)")
            connection.execute("INSERT INTO target VALUES (1, 1), (2, 2)")
            connection.execute("INSERT INTO source VALUES (2, 20), (3, 30)")
            connection.execute(
                "MERGE INTO target t USING source s ON t.id = s.id "
                "WHEN MATCHED THEN UPDATE SET n = s.n "
                "WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.n)"
            )
            self.assertEqual(
                connection.execute("SELECT * FROM target ORDER BY id").fetchall(),
                [(1, 1), (2, 20), (3, 30)],
            )

    def test_json_operators_and_functions(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute("CREATE TABLE t (id INT PRIMARY KEY, doc VARCHAR(200))")
            connection.execute(
                "INSERT INTO t VALUES (1, '{\"a\": {\"b\": 7}, \"arr\": [10, 20]}')"
            )
            self.assertEqual(
                connection.execute("SELECT doc ->> 'a' FROM t").fetchall(),
                [('{"b": 7}',)],
            )
            self.assertEqual(
                connection.execute("SELECT JSON_VALUE(doc, '$.a.b') FROM t").fetchall(),
                [("7",)],
            )
            self.assertEqual(
                connection.execute("SELECT JSON_LENGTH(doc) FROM t").fetchall(),
                [(2,)],
            )
            self.assertEqual(
                connection.execute("SELECT JSON_VALID(doc) FROM t").fetchall(),
                [(True,)],
            )

    def test_procedure_signature_and_callback(self) -> None:
        from dbsqllikemem.engine.routines import ProcedureDef, ProcedureParameter

        with NativeDatabase("sqlserver") as database:
            database.add_procedure(
                ProcedureDef(
                    "sp_status",
                    required_in=(ProcedureParameter("tenant_id", int),),
                    out_params=(ProcedureParameter("code", int),),
                    return_param=ProcedureParameter("status", int),
                )
            )
            with database.session() as connection:
                cursor = connection.execute("CALL sp_status(?, ?, ?)", (9, None, None))
                self.assertEqual(cursor.procedure_parameters, (9, 0, 0))
                self.assertEqual(cursor.return_value, 0)

            database.register_procedure("sp_echo", lambda value: (value, value + 1))
            with database.session() as connection:
                cursor = connection.execute("CALL sp_echo(?)", (5,))
                self.assertEqual(cursor.procedure_parameters, (5, 6))

    def test_create_and_drop_function(self) -> None:
        with NativeDatabase("postgresql") as database, database.session() as connection:
            connection.execute(
                "CREATE FUNCTION public.adjust(amount INT, adjustment INT DEFAULT 2) "
                "RETURNS INT RETURN amount + adjustment"
            )
            self.assertEqual(
                connection.execute("SELECT public.adjust(40)").fetchall(), [(42,)]
            )
            self.assertEqual(
                connection.execute("SELECT public.adjust(40, 5)").fetchall(), [(45,)]
            )
            connection.execute("DROP FUNCTION public.adjust")
            with self.assertRaises(ProgrammingError):
                connection.execute("SELECT public.adjust(40)").fetchall()


if __name__ == "__main__":
    unittest.main()
