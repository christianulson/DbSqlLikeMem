"""DB-API surface for the native engine.

``NativeConnection`` and ``NativeCursor`` keep the same call patterns as the
existing fixture while delegating SQL parsing and execution to the native
engine. Transactions use whole-database snapshots, matching the C# mock.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from time import perf_counter
from types import TracebackType
from typing import Iterable, Iterator, Mapping, Sequence

from . import errors
from . import ast
from . import messages
from .db_types import DbType, parse_sql_type
from .dialect import get_dialect
from .executor import ColumnInfo, Executor, ResultSet
from .models import DatabaseMock, SchemaMock, TableMock
from .parser import parse, positional_parameter_count, split_statements
from .metrics import PerformanceMetrics, PerformanceSnapshot
from .interception import (
    CommandContext,
    EventKind,
    InterceptionPipeline,
    Interceptor,
    RecordingInterceptor,
)


class IsolationLevel(StrEnum):
    """Identify the isolation level requested by a caller."""

    READ_UNCOMMITTED = "read_uncommitted"
    READ_COMMITTED = "read_committed"
    REPEATABLE_READ = "repeatable_read"
    SERIALIZABLE = "serializable"


@dataclass(frozen=True)
class Column:
    """Declare a column in a native fixture."""

    name: str
    type: type | str = str
    nullable: bool = True


@dataclass(frozen=True)
class BatchCommand:
    """Bind one statement and its parameters inside an explicit batch."""

    sql: str
    parameters: object = None


@dataclass(frozen=True)
class ExecutionPlan:
    """Record the observed work of one statement execution."""

    sql: str
    translated_sql: str
    operations: tuple[str, ...]
    elapsed_ms: float
    affected_rows: int
    returned_rows: int = 0
    estimated_cost: float = 0.0
    input_tables: tuple[str, ...] = ()
    estimated_rows_read: int = 0
    selectivity_pct: float = 100.0
    warnings: tuple[str, ...] = ()
    recommendations: tuple[str, ...] = ()
    partitions_read: tuple[str, ...] = ()

    @property
    def actual_rows(self) -> int:
        """Return the number of rows observed by the statement."""

        return self.returned_rows

    @property
    def rows_per_ms(self) -> float:
        """Return the observed row throughput."""

        return 0.0 if self.elapsed_ms <= 0 else self.actual_rows / self.elapsed_ms


_COLUMN_TYPES = {
    int: "INTEGER",
    float: "REAL",
    str: "TEXT",
    bytes: "BLOB",
    bool: "BOOLEAN",
}


class NativeDatabase:
    """Hold one isolated native database shared by its connections."""

    def __init__(self, provider: str = "sqlite", version: str | int | None = None, locale: str | None = None) -> None:
        self.dialect = get_dialect(provider, version)
        self.locale = messages.normalize_locale(locale)
        self._database = DatabaseMock(
            self.dialect.name, self.dialect.version, self.dialect, locale=self.locale
        )
        self._closed = False

    @property
    def provider(self) -> str:
        """Return the canonical provider name."""

        return self.dialect.name

    @property
    def version(self) -> str:
        """Return the selected simulated version."""

        return self.dialect.version

    @property
    def database(self) -> DatabaseMock:
        """Return the underlying database state."""

        return self._database

    @property
    def scalar_functions(self) -> tuple:
        """Return the provider scalar functions exposed by the native profile."""

        return ()

    def add_schema(self, name: str, *, if_not_exists: bool = False) -> None:
        """Create a named schema."""

        self._database.create_schema(name, if_not_exists=if_not_exists)

    def add_table(
        self,
        name: str,
        *columns: Column,
        primary_key: Sequence[str] = (),
        schema: str | None = None,
    ) -> TableMock:
        """Create a fixture table using portable column types."""

        if not columns:
            raise ValueError("A table requires at least one column")
        table = self._database.add_table(name, schema=schema)
        for column in columns:
            sql_type = _column_sql_type(column)
            table.add_column_sql(column.name, sql_type, nullable=column.nullable)
        if primary_key:
            table.set_primary_key(primary_key)
        return table

    def seed(
        self,
        table: str,
        columns: Sequence[str],
        rows: Iterable[Sequence[object]],
        *,
        schema: str | None = None,
    ) -> None:
        """Insert fixture rows in one operation."""

        if not columns:
            raise ValueError("Seed data requires column names")
        target = self._database.get_table(table, schema=schema)
        target.seed(columns, rows)

    def register_sequence(
        self,
        name: str,
        *,
        start: int = 1,
        increment: int = 1,
    ) -> None:
        """Register a sequence shared by this database's sessions."""

        self._database.add_sequence(name, start=start, increment=increment)

    def add_procedure(self, definition: object) -> object:
        """Register a procedure signature validated by the native engine."""

        return self._database.add_procedure(definition)

    def register_procedure(self, name: str, handler: object) -> object:
        """Register a Python procedure callback."""

        return self._database.register_procedure(name, handler)

    def add_function(self, definition: object) -> object:
        """Register a scalar function definition."""

        return self._database.add_function(definition)

    def connect(self, **options: object) -> "NativeConnection":
        """Open a connection owned by the caller."""

        if self._closed:
            raise errors.InterfaceError("Database is closed", provider=self.provider)
        return NativeConnection(self, **options)

    @contextmanager
    def session(self, **options: object) -> Iterator["NativeConnection"]:
        """Open a connection that commits on success and rolls back on error."""

        connection = self.connect(**options)
        connection.begin()
        try:
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def close(self) -> None:
        """Mark the database as closed."""

        self._closed = True

    def __enter__(self) -> "NativeDatabase":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()


class NativeConnection:
    """Expose a native database through the DB-API connection contract."""

    def __init__(self, database: NativeDatabase, *, plan_history: int = 0, performance_metrics: bool = False, interceptors: object = (), **_: object) -> None:
        self._database = database
        self._executor = Executor(database.database, database.dialect)
        self._executor.session = self
        self.context_info = bytes(128)
        self.session_context: dict[str, object] = {}
        self._temp_schema = SchemaMock(database.database, "temp")
        self.locale = database.locale
        messages.set_locale(self.locale)
        self._executor.temp_schema = self._temp_schema
        self._transaction_snapshot: dict | None = None
        self._savepoints: dict[str, dict] = {}
        self._isolation = IsolationLevel.READ_COMMITTED
        self._closed = False
        self.plan_history = plan_history
        self.performance_metrics = performance_metrics
        self._metrics = PerformanceMetrics()
        self._plans: list[ExecutionPlan] = []
        self._last_rowcount = 0
        callbacks = (
            (interceptors,)
            if callable(interceptors)
            else tuple(interceptors) if interceptors else ()
        )
        self._pipeline = InterceptionPipeline(
            database.provider,
            callbacks,
            self._metrics if performance_metrics else None,
        )
        self._pipeline.notify(EventKind.CONNECTION_OPENED, "connection")

    @property
    def provider(self) -> str:
        """Return the provider name."""

        return self._database.provider

    @property
    def database(self) -> NativeDatabase:
        """Return the fixture database that owns this connection."""

        return self._database

    @property
    def version(self) -> str:
        """Return the simulated version."""

        return self._database.version

    @property
    def in_transaction(self) -> bool:
        """Return whether a transaction snapshot is active."""

        return self._transaction_snapshot is not None

    @property
    def current_isolation_level(self) -> IsolationLevel:
        """Return the isolation level requested for the active transaction."""

        return self._isolation

    @property
    def isolation_level(self) -> str:
        """Return the legacy isolation name used by DB-API adapters."""

        return self._isolation.value

    @isolation_level.setter
    def isolation_level(self, value: object) -> None:
        if value in (None, ""):
            return
        try:
            self._isolation = IsolationLevel(str(value))
        except ValueError:
            self._isolation = IsolationLevel.READ_COMMITTED

    @property
    def last_execution_plan(self) -> ExecutionPlan | None:
        """Return the last recorded execution plan."""

        return self._plans[-1] if self._plans else None

    @property
    def execution_plans(self) -> tuple[ExecutionPlan, ...]:
        """Return the recorded execution plan history."""

        return tuple(self._plans)

    def capture_performance_snapshot(self) -> PerformanceSnapshot:
        """Return the accumulated performance phase counters."""

        return self._metrics.snapshot()

    def _plan_for(self, statement: ast.Statement, result: ResultSet, elapsed: float, sql: str) -> ExecutionPlan:
        tables = self._plan_tables(statement)
        where = getattr(statement, "where", None)
        estimated = 0
        partitions_read: list[str] = []
        for name in tables:
            table = self._database.database.try_get_table(name)
            if table is None:
                continue
            candidates = self._executor.partition_candidates(where, table)
            if candidates is None:
                estimated += table.row_count
                partitions_read.extend(table.partition_names)
            else:
                estimated += sum(
                    1
                    for index in range(table.row_count)
                    if table.row_partition(index) in candidates
                )
                partitions_read.extend(
                    partition for partition in table.partition_names if partition in candidates
                )
        estimated = max(1, estimated)
        actual = len(result.rows) if result.columns else max(0, result.rowcount)
        selectivity = min(100.0, (actual / estimated) * 100.0) if estimated else 100.0
        warnings: list[str] = []
        recommendations: list[str] = []
        if isinstance(statement, ast.SelectStatement):
            if tables and statement.where is None:
                warnings.append("TABLE_SCAN")
                recommendations.append("Add a WHERE clause to reduce scanned rows")
            if any(isinstance(item.expr, ast.Star) for item in statement.items):
                warnings.append("SELECT_STAR")
                recommendations.append("Select only the required columns")
            if statement.order_by and statement.limit is None:
                warnings.append("SORT_WITHOUT_LIMIT")
                recommendations.append("Add LIMIT when ordering large result sets")
        elif isinstance(statement, (ast.UpdateStatement, ast.DeleteStatement)):
            if statement.where is None:
                warnings.append("UNBOUNDED_MUTATION")
                recommendations.append("Add a WHERE clause to limit affected rows")
        elif isinstance(statement, ast.InsertStatement):
            if not tables:
                warnings.append("INSERT_WITHOUT_SOURCE")
        return ExecutionPlan(
            sql,
            sql,
            (),
            elapsed,
            result.rowcount,
            len(result.rows),
            estimated_cost=estimated * 0.1 + elapsed,
            input_tables=tuple(tables),
            estimated_rows_read=estimated,
            selectivity_pct=selectivity,
            warnings=tuple(warnings),
            recommendations=tuple(recommendations),
            partitions_read=tuple(partitions_read),
        )

    def _plan_table_rows(self, name: str) -> int:
        table = self._database.database.try_get_table(name)
        return table.row_count if table is not None else 0

    def _plan_tables(self, statement: ast.Statement) -> list[str]:
        tables: list[str] = []

        def add_source(source: object) -> None:
            if isinstance(source, ast.TableSource):
                tables.append(source.name)
            elif isinstance(source, ast.DerivedTableSource):
                add_query(source.select)
            elif isinstance(source, ast.PivotSource):
                add_source(source.source)
            elif isinstance(source, ast.UnpivotSource):
                add_source(source.source)

        def add_query(query: object) -> None:
            if isinstance(query, ast.SelectStatement):
                if query.source is not None:
                    add_source(query.source)
                for join in query.joins:
                    add_source(join.source)
            elif isinstance(query, ast.UnionStatement):
                for part in query.parts:
                    add_query(part)

        if isinstance(statement, ast.SelectStatement):
            add_query(statement)
        elif isinstance(statement, ast.UnionStatement):
            add_query(statement)
        elif isinstance(statement, (ast.InsertStatement, ast.UpdateStatement, ast.DeleteStatement)):
            add_source(statement.source)
            if isinstance(statement, ast.InsertStatement) and statement.select is not None:
                add_query(statement.select)
            if isinstance(statement, ast.UpdateStatement) and statement.from_source is not None:
                add_source(statement.from_source)
            if isinstance(statement, ast.DeleteStatement) and statement.using_source is not None:
                add_source(statement.using_source)
        elif isinstance(statement, ast.MergeStatement):
            add_source(statement.target)
            add_source(statement.source)
        return tables

    def cursor(self) -> "NativeCursor":
        """Create a cursor bound to this connection."""

        self._ensure_open()
        return NativeCursor(self)

    def set_context_info(self, value: bytes) -> None:
        """Set and pad the SQL Server CONTEXT_INFO payload to 128 bytes."""

        self.context_info = value[:128].ljust(128, b"\x00")

    def set_session_context(self, name: str, value: object) -> None:
        """Set one SQL Server SESSION_CONTEXT value for this connection."""

        self.session_context[str(name).casefold()] = value

    def get_session_context(self, name: object) -> object:
        """Return one SQL Server SESSION_CONTEXT value, or ``None``."""

        return self.session_context.get(str(name).casefold())

    def register_sequence(self, name: str, *, start: int = 1, increment: int = 1) -> None:
        """Register a sequence shared by this database's sessions."""

        self._database.register_sequence(name, start=start, increment=increment)

    add_sequence = register_sequence

    def add_procedure(self, definition: object) -> object:
        """Register a procedure signature validated by the native engine."""

        return self._database.database.add_procedure(definition)

    def register_procedure(self, name: str, handler: object) -> object:
        """Register a Python procedure callback."""

        return self._database.database.register_procedure(name, handler)

    def add_function(self, definition: object) -> object:
        """Register a scalar function definition."""

        return self._database.database.add_function(definition)

    def create_function(
        self,
        name: str,
        nargs: int,
        handler: object,
        *,
        deterministic: bool = False,
    ) -> None:
        """Register a Python scalar callback used by adapters such as SQLAlchemy."""

        self._executor.python_functions[name.upper()] = (nargs, handler)

    def create_collation(self, name: str, handler: object) -> None:
        """Accept SQLite adapter collation registration."""

    def create_aggregate(self, name: str, nargs: int, aggregate: object) -> None:
        """Accept SQLite adapter aggregate registration."""

    def next_value(self, name: str) -> int:
        """Advance a sequence and return its next value."""

        return self._executor._sequence_value(name, "NEXT")

    def current_value(self, name: str) -> int:
        """Return the current value of a sequence."""

        return self._executor._sequence_value(name, "CURRENT")

    def last_value(self) -> int:
        """Return the last value produced by a sequence in this session."""

        if self._executor.last_sequence_value is None:
            raise errors.ProgrammingError("lastval is not yet defined in this session", provider=self.provider)
        return self._executor.last_sequence_value

    def set_value(self, name: str, value: int, is_called: bool = True) -> int:
        """Set a sequence value and return it."""

        result = self._database.database.get_sequence(name).set_value(value, is_called)
        self._executor.last_sequence_value = result
        return result

    def execute(self, sql: str, parameters: object = None) -> "NativeCursor":
        """Execute one statement and return its cursor."""

        cursor = self.cursor()
        cursor.execute(sql, parameters)
        return cursor

    def executemany(self, sql: str, parameters: Iterable[object]) -> "NativeCursor":
        """Execute one statement for each parameter set."""

        cursor = self.cursor()
        cursor.executemany(sql, parameters)
        return cursor

    def execute_batch(self, commands: Iterable[BatchCommand]) -> "NativeCursor":
        """Execute an explicit list of statements with individual bindings."""

        cursor = self.cursor()
        results: list[ResultSet] = []
        total = 0
        for command in commands:
            batch = self._execute_statements(command.sql, command.parameters)
            results.extend(batch)
            total += sum(
                result.rowcount
                for result in batch
                if not result.columns and result.rowcount > 0
            )
        cursor._load(results or [ResultSet(rowcount=0)])
        cursor._batch_rowcount = total
        return cursor

    def begin(self, mode: str = "DEFERRED", isolation: IsolationLevel = IsolationLevel.READ_COMMITTED) -> None:
        """Start a transaction snapshot."""

        self._ensure_open()
        if self._transaction_snapshot is not None:
            raise errors.ProgrammingError("A transaction is already active", provider=self.provider)
        self._pipeline.run(
            "begin",
            lambda: self._begin_snapshot(isolation),
            EventKind.TRANSACTION_STARTING,
            EventKind.TRANSACTION_STARTED,
            failed=EventKind.TRANSACTION_FAILED,
            isolation_level=str(isolation),
        )

    def _begin_snapshot(self, isolation: IsolationLevel) -> None:
        self._isolation = isolation
        self._transaction_snapshot = self._database.database.snapshot()
        self._savepoints.clear()

    def begin_transaction(
        self,
        isolation: IsolationLevel = IsolationLevel.READ_COMMITTED,
        mode: str = "DEFERRED",
    ) -> "Transaction":
        """Start a transaction and return its context handle."""

        self.begin(mode, isolation)
        return Transaction(self, isolation, mode)

    def commit(self) -> None:
        """Commit the active transaction snapshot."""

        self._ensure_open()
        self._pipeline.run(
            "commit",
            self._commit_state,
            EventKind.TRANSACTION_EXECUTING,
            EventKind.TRANSACTION_EXECUTED,
            failed=EventKind.TRANSACTION_FAILED,
        )

    def _commit_state(self) -> None:
        if self._transaction_snapshot is None:
            return
        self._transaction_snapshot = None
        self._savepoints.clear()

    def rollback(self) -> None:
        """Restore the state captured when the transaction started."""

        self._ensure_open()
        self._pipeline.run(
            "rollback",
            self._rollback_state,
            EventKind.TRANSACTION_EXECUTING,
            EventKind.TRANSACTION_EXECUTED,
            failed=EventKind.TRANSACTION_FAILED,
        )

    def _rollback_state(self) -> None:
        if self._transaction_snapshot is None:
            return
        self._database.database.restore(self._transaction_snapshot)
        self._transaction_snapshot = None
        self._savepoints.clear()

    def savepoint(self, name: str) -> None:
        """Capture a named savepoint inside the active transaction."""

        self._ensure_transaction()
        key = name.casefold()
        self._savepoints[key] = self._database.database.snapshot()

    def rollback_to(self, name: str) -> None:
        """Restore a named savepoint without releasing it."""

        self._ensure_transaction()
        key = name.casefold()
        snapshot = self._savepoints.get(key)
        if snapshot is None:
            raise errors.ProgrammingError(f"Savepoint '{name}' does not exist", provider=self.provider)
        self._database.database.restore(snapshot)

    def release(self, name: str) -> None:
        """Release a named savepoint."""

        self._ensure_transaction()
        if not self._database.dialect.supports_release_savepoint:
            raise errors.NotSupportedError(
                "RELEASE SAVEPOINT is not supported",
                provider=self.provider,
                code=None,
            )
        key = name.casefold()
        if key not in self._savepoints:
            raise errors.ProgrammingError(f"Savepoint '{name}' does not exist", provider=self.provider)
        del self._savepoints[key]

    def _execute_statements(self, sql: str, parameters: object) -> list[ResultSet]:
        messages.set_locale(self.locale)
        statements = split_statements(sql, self._database.dialect)
        if not statements:
            return [ResultSet(rowcount=0)]
        results: list[ResultSet] = []
        offset = 0
        previous_query = self._executor.current_query_text
        self._executor.current_query_text = sql
        try:
            for text in statements:
                start = perf_counter()
                if self.performance_metrics:
                    statement = self._metrics.measure("parse", parse, text, self._database.dialect)
                else:
                    statement = parse(text, self._database.dialect)
                if hasattr(statement, "kind"):
                    self._execute_transaction(statement)  # type: ignore[arg-type]
                    self._last_rowcount = 0
                    results.append(ResultSet(rowcount=0))
                    continue
                count = positional_parameter_count(text, self._database.dialect)
                if parameters is None or isinstance(parameters, Mapping):
                    bound = parameters
                else:
                    bound = list(parameters)[offset:offset + count]
                    offset += count
                if self.performance_metrics:
                    result = self._metrics.measure(
                        "execute", self._executor.execute, statement, bound
                    )
                else:
                    result = self._executor.execute(statement, bound)
                if not _is_rowcount_probe(statement):
                    self._last_rowcount = (
                        result.rowcount if result.rowcount >= 0 else len(result.rows)
                    )
                    self._executor.last_rowcount = self._last_rowcount
                if self.plan_history:
                    elapsed = (perf_counter() - start) * 1000.0
                    self._plans.append(
                        self._plan_for(statement, result, elapsed, text)
                    )
                    if len(self._plans) > self.plan_history:
                        del self._plans[0]
                results.append(result)
        finally:
            self._executor.current_query_text = previous_query
        return results

    def executescript(self, sql: str) -> None:
        """Execute a batch and discard every result set."""

        self._execute_statements(sql, None)

    def _execute_transaction(self, statement) -> None:
        kind = statement.kind
        if kind == "begin":
            if self._transaction_snapshot is not None:
                return
            self.begin()
        elif kind == "commit":
            self.commit()
        elif kind == "rollback":
            self.rollback()
        elif kind == "savepoint":
            self.savepoint(statement.name or "")
        elif kind == "rollback_to":
            self.rollback_to(statement.name or "")
        elif kind == "release":
            if self._database.dialect.release_savepoint_sql_is_noop:
                return
            self.release(statement.name or "")
        else:
            raise errors.ProgrammingError(f"Transaction command '{kind}' is not supported")

    def _ensure_open(self) -> None:
        if self._closed:
            raise errors.InterfaceError("Connection is closed", provider=self.provider)

    def _ensure_transaction(self) -> None:
        self._ensure_open()
        if self._transaction_snapshot is None:
            raise errors.ProgrammingError("No active transaction", provider=self.provider)

    def close(self) -> None:
        """Close the connection, rolling back an active transaction."""

        if self._closed:
            return
        self._pipeline.notify(EventKind.CONNECTION_CLOSING, "connection")
        if self._transaction_snapshot is not None:
            self.rollback()
        self._closed = True
        self._pipeline.notify(EventKind.CONNECTION_CLOSED, "connection")

    def __enter__(self) -> "NativeConnection":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            if self.in_transaction:
                self.rollback()
        elif self.in_transaction:
            self.commit()
        self.close()


class Transaction:
    """Hold an active transaction and roll back when the handle closes."""

    def __init__(
        self,
        connection: NativeConnection,
        isolation: IsolationLevel,
        mode: str,
    ) -> None:
        self.connection = connection
        self.isolation = isolation
        self.mode = mode
        self._finished = False

    def commit(self) -> None:
        """Commit the transaction."""

        if not self._finished:
            self.connection.commit()
            self._finished = True

    def rollback(self) -> None:
        """Roll back the transaction."""

        if not self._finished:
            self.connection.rollback()
            self._finished = True

    def __enter__(self) -> "Transaction":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if not self._finished:
            self.connection.rollback()
            self._finished = True


class NativeCursor:
    """Read result sets produced by the native executor."""

    def __init__(self, connection: NativeConnection) -> None:
        self.connection = connection
        self.arraysize = 1
        self._result: ResultSet | None = None
        self._result_sets: list[ResultSet] = []
        self._result_index = 0
        self._rows: list[tuple[object, ...]] = []
        self._index = 0
        self._batch_rowcount = 0
        self._closed = False

    @property
    def description(self) -> tuple[tuple[object, ...], ...] | None:
        """Return DB-API column metadata for the current result set."""

        if self._result is None or not self._result.columns:
            return None
        return tuple(
            (
                column.name,
                column.type_code,
                None,
                column.size,
                column.size,
                column.scale,
                column.nullable,
            )
            for column in self._result.columns
        )

    @property
    def rowcount(self) -> int:
        """Return the affected row count, or ``-1`` for a result set."""

        if not self._result_sets:
            return -1
        if len(self._result_sets) == 1:
            return -1 if self._result_sets[0].columns else self._result_sets[0].rowcount
        if self._batch_rowcount > 0:
            return self._batch_rowcount
        if any(not result.columns for result in self._result_sets):
            return -1
        return -1

    @property
    def lastrowid(self) -> int | None:
        """Return the last generated identity value."""

        return None if self._result is None else self._result.lastrowid

    @property
    def procedure_parameters(self) -> tuple | None:
        """Return the values produced by the last procedure call."""

        return None if self._result is None else self._result.procedure_parameters

    @property
    def return_value(self) -> object:
        """Return the return parameter produced by the last procedure call."""

        return None if self._result is None else self._result.return_value

    def execute(self, sql: str, parameters: object = None) -> "NativeCursor":
        """Execute one or more SQL statements."""

        self._ensure_open()
        context = CommandContext(sql, parameters)

        def action(ctx: CommandContext) -> list[ResultSet]:
            return self.connection._execute_statements(ctx.sql or "", ctx.parameters)

        self._result_sets = self.connection._pipeline.command(
            "execute", context, action, rowcount=_batch_rowcount
        )
        self._batch_rowcount = sum(
            result.rowcount
            for result in self._result_sets
            if not result.columns and result.rowcount > 0
        )
        self._result_index = 0
        self._set_current()
        return self

    def executemany(self, sql: str, parameters: Iterable[object]) -> "NativeCursor":
        """Execute one statement for each parameter set."""

        self._ensure_open()
        context = CommandContext(sql, tuple(parameters))

        def action(ctx: CommandContext) -> list[ResultSet]:
            results: list[ResultSet] = []
            for values in ctx.parameters or ():
                results.extend(self.connection._execute_statements(ctx.sql or "", values))
            return results

        results = self.connection._pipeline.command(
            "executemany", context, action, rowcount=_batch_rowcount
        )
        self._result_sets = results or [ResultSet(rowcount=0)]
        self._batch_rowcount = sum(
            result.rowcount
            for result in self._result_sets
            if not result.columns and result.rowcount > 0
        )
        self._result_index = 0
        self._set_current()
        return self

    def execute_batch(self, commands: Iterable[BatchCommand]) -> "NativeCursor":
        """Execute an explicit list of statements with individual bindings."""

        self._ensure_open()
        commands = tuple(commands)
        context = CommandContext(None, commands)

        def action(ctx: CommandContext) -> list[ResultSet]:
            results: list[ResultSet] = []
            for command in ctx.parameters or ():
                results.extend(
                    self.connection._execute_statements(command.sql, command.parameters)
                )
            return results

        results = self.connection._pipeline.command(
            "execute_batch", context, action, rowcount=_batch_rowcount
        )
        self._load(results or [ResultSet(rowcount=0)])
        return self

    def _set_current(self) -> None:
        self._result = self._result_sets[self._result_index]
        self._rows = list(self._result.rows)
        self._index = 0

    def _load(self, results: list[ResultSet]) -> None:
        """Replace the cursor result sets from an explicit batch."""

        self._result_sets = results or [ResultSet(rowcount=0)]
        self._result_index = 0
        self._batch_rowcount = sum(
            result.rowcount
            for result in self._result_sets
            if not result.columns and result.rowcount > 0
        )
        self._set_current()

    def callproc(self, procname: str, parameters: object = ()) -> tuple:
        """Call a registered procedure through the DB-API contract."""

        self._ensure_open()
        result = self.connection._executor.execute_procedure(procname, parameters)
        self._result_sets = [result]
        self._result_index = 0
        self._batch_rowcount = max(0, result.rowcount)
        self._set_current()
        return result.procedure_parameters or tuple()

    def nextset(self) -> bool | None:
        """Advance to the next result set of a batch."""

        self._ensure_open()
        if self._result_index + 1 >= len(self._result_sets):
            self._result = None
            self._rows = []
            self._index = 0
            return None
        self._result_index += 1
        self._set_current()
        return True

    def fetchone(self) -> tuple[object, ...] | None:
        """Return the next row or ``None``."""

        self._ensure_open()
        if self._index >= len(self._rows):
            return None
        row = self._rows[self._index]
        self._index += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[object, ...]]:
        """Return up to ``size`` rows."""

        self._ensure_open()
        count = self.arraysize if size is None else size
        rows = self._rows[self._index:self._index + count]
        self._index += len(rows)
        return rows

    def fetchall(self) -> list[tuple[object, ...]]:
        """Return every remaining row."""

        self._ensure_open()
        rows = self._rows[self._index:]
        self._index = len(self._rows)
        return rows

    def setinputsizes(self, sizes: object) -> None:
        """Accept the DB-API hint without changing execution."""

    def setoutputsize(self, size: object, column: object = None) -> None:
        """Accept the DB-API hint without changing execution."""

    def close(self) -> None:
        """Mark the cursor as closed."""

        self._closed = True
        self._rows = []
        self._index = 0

    def _ensure_open(self) -> None:
        if self._closed:
            raise errors.InterfaceError("Cursor is closed", provider=self.connection.provider)

    def __iter__(self) -> "NativeCursor":
        return self

    def __next__(self) -> tuple[object, ...]:
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def __enter__(self) -> "NativeCursor":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()


def _column_sql_type(column: Column) -> str:
    if isinstance(column.type, str):
        return column.type
    sql_type = _COLUMN_TYPES.get(column.type)
    if sql_type is None:
        raise ValueError(f"Unrecognized fixture column type {column.type!r}")
    return sql_type


def _batch_rowcount(results: list[ResultSet]) -> int:
    """Return the aggregate affected-row count of one batch."""

    total = sum(
        result.rowcount
        for result in results
        if not result.columns and result.rowcount > 0
    )
    if total:
        return total
    return len(results[-1].rows) if results else 0


def _is_rowcount_probe(statement: ast.Statement) -> bool:
    if not isinstance(statement, ast.SelectStatement):
        return False
    for item in statement.items:
        expression = item.expr
        if isinstance(expression, ast.ColumnRef) and expression.name.upper() in {
            "@@ROWCOUNT",
            "ROWCOUNT",
        }:
            return True
        if isinstance(expression, ast.FunctionCall) and expression.name.upper() in {
            "ROWCOUNT",
            "ROWCOUNT_BIG",
        }:
            return True
    return False


__all__ = [
    "BatchCommand",
    "Column",
    "ExecutionPlan",
    "IsolationLevel",
    "NativeConnection",
    "NativeCursor",
    "NativeDatabase",
    "Transaction",
]
