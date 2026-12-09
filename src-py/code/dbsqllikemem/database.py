"""DB-API connections, reusable fixtures, procedures and execution metrics."""

from collections import deque
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
import json
import re
import sqlite3
from threading import RLock
from time import perf_counter
from uuid import uuid4

from ._function_sql import FunctionDdl, function_ddl
from ._sequence_sql import SequenceDdl, sequence_ddl
from ._sql import (
    _FLAGS,
    _IDENTIFIER,
    _STORED_CALL,
    _TSQL_ROWCOUNT_FUNCTION,
    Statement,
    compile_function,
    is_tsql_rowcount_probe,
    prepare,
    quote_identifier,
    unquote_identifier,
)
from .batches import BatchCommand, ResultSet, SharedBatchBindings, normalize_batch_rowcount, split_statements
from .functions import FunctionDef
from .interception import CommandContext, EventKind, Interceptor
from .interception.pipeline import _InterceptionPipeline
from .metrics import PerformanceSnapshot, _PerformanceMetrics
from .procedures import (
    ProcedureDef,
    ProcedureError,
    ProcedureResult,
    execute_definition,
    execute_handler,
    procedure_call_name,
)
from .providers import get_provider
from .scalar_functions import ScalarFunction
from .transactions import IsolationLevel, Transaction, transaction_command


_COLUMN_TYPES = {int: "INTEGER", float: "REAL", str: "TEXT", bytes: "BLOB", bool: "INTEGER"}
_SQLITE_TYPES = frozenset({"INTEGER", "REAL", "TEXT", "BLOB", "NUMERIC"})
_PLAN_STATEMENT = re.compile(r"\b(?:SELECT|INSERT|UPDATE|DELETE|REPLACE|WITH)\b", re.IGNORECASE)
_OBJECT_NAME = re.compile(rf"\s*({_IDENTIFIER})(?:\s*\.\s*({_IDENTIFIER}))?\s*\Z", _FLAGS)


@dataclass(frozen=True)
class Column:
    """Declare a column in a test fixture."""

    name: str
    type: type | str = str
    nullable: bool = True

    def sql(self) -> str:
        sql_type = self.type.upper() if isinstance(self.type, str) else _COLUMN_TYPES.get(self.type)
        if sql_type not in _SQLITE_TYPES:
            raise ValueError(f"Unrecognized fixture column type {self.type!r}")
        nullability = "" if self.nullable else " NOT NULL"
        return f"{quote_identifier(self.name)} {sql_type}{nullability}"


@dataclass
class ExecutionPlan:
    """Record SQLite's query plan and observed work for one cursor execution."""

    sql: str
    translated_sql: str
    operations: tuple[str, ...]
    elapsed_ms: float
    affected_rows: int
    returned_rows: int = 0


@dataclass
class _BatchResult:
    pending: deque[ResultSet]
    rowcount: int
    lastrowid: int | None
    procedure_parameters: tuple | None
    return_value: object


@dataclass
class _Sequence:
    next_value: int
    increment: int


@dataclass(frozen=True)
class _FunctionChange:
    key: tuple[str, ...]
    previous: FunctionDef | None


@dataclass(frozen=True)
class _Savepoint:
    token: str
    function_changes: int


def _object_name(name: str) -> tuple[str, ...]:
    match = _OBJECT_NAME.fullmatch(name) if isinstance(name, str) else None
    if match is None:
        raise ValueError(f"Invalid schema or object name {name!r}")
    return tuple(unquote_identifier(part).casefold() for part in match.groups() if part is not None)


class Database:
    """Hold a single isolated in-memory database shared by its connections."""

    def __new__(
        cls,
        provider: str = "sqlite",
        version: str | int | None = None,
        *,
        engine: str = "legacy",
        locale: str | None = None,
    ):
        if engine != "legacy":
            if engine != "native":
                raise ValueError(f"Unsupported database engine {engine!r}")
            from .engine import NativeDatabase

            return NativeDatabase(provider, version, locale)
        return super().__new__(cls)

    def __init__(
        self,
        provider: str = "sqlite",
        version: str | int | None = None,
        *,
        engine: str = "legacy",
        locale: str | None = None,
    ):
        del engine, locale
        self.provider = get_provider(provider)
        self.version = self.provider.resolve_version(version)
        selected = self.provider.version_number(self.version)
        self._scalar_functions = tuple(function for function in self.provider.scalar_functions if function.supports(selected))
        self._uri = f"file:dbsqllikemem-{uuid4().hex}?mode=memory&cache=shared"
        self._lock = RLock()
        self._procedures: dict[tuple[str, ...], ProcedureDef | Callable[..., ProcedureResult]] = {}
        self._functions: dict[tuple[str, ...], FunctionDef] = {}
        self._function_writers: dict[tuple[str, ...], object] = {}
        self._sequences: dict[tuple[str, ...], _Sequence] = {}
        self._schemas: dict[str, str] = {}
        self._keeper = self._open(check_same_thread=False)

    @property
    def scalar_functions(self) -> tuple[ScalarFunction, ...]:
        """Return declared scalar functions supported by the selected profile and version."""
        return self._scalar_functions

    def _open(self, *, check_same_thread: bool = True) -> sqlite3.Connection:
        connection = sqlite3.connect(self._uri, uri=True, check_same_thread=check_same_thread)
        try:
            connection.execute("PRAGMA foreign_keys = ON").close()
            for schema, uri in self._schemas.items():
                self._attach(connection, schema, uri)
        except BaseException:
            connection.close()
            raise
        return connection

    @staticmethod
    def _attach(connection: sqlite3.Connection, schema: str, uri: str) -> None:
        connection.execute(f"ATTACH DATABASE ? AS {quote_identifier(schema)}", (uri,)).close()

    def _qualified_table(self, name: str, schema: str | None) -> str:
        identifier = quote_identifier(name)
        if schema is None:
            return identifier
        default = self.provider.default_schema
        prefix = "main" if schema.casefold() == default else schema
        return f"{quote_identifier(prefix)}.{identifier}"

    def add_schema(self, name: str, *, if_not_exists: bool = False) -> None:
        """Create a named schema shared by this database's sessions."""
        quote_identifier(name)
        key = name.casefold()
        default = self.provider.default_schema
        if key in {"main", "temp", default}:
            raise ValueError(f"Schema {name!r} is already reserved")
        with self._lock:
            if self._keeper is None:
                raise sqlite3.ProgrammingError("Database is closed")
            if any(existing.casefold() == key for existing in self._schemas):
                if if_not_exists:
                    return
                raise sqlite3.ProgrammingError(f"Schema {name!r} already exists")
            uri = f"file:dbsqllikemem-{uuid4().hex}?mode=memory&cache=shared"
            self._attach(self._keeper, name, uri)
            self._schemas[name] = uri

    def connect(
        self,
        *,
        plan_history: int = 0,
        interceptors: Iterable[Interceptor] = (),
        performance_metrics: bool = False,
    ) -> "Connection":
        """Return a new DB-API session with optional interception callbacks."""
        if plan_history < 0:
            raise ValueError("plan_history must be nonnegative")
        callbacks = tuple(interceptors)
        metrics = _PerformanceMetrics() if performance_metrics else None
        if not callbacks:
            return self._connect(plan_history, None, metrics)
        pipeline = _InterceptionPipeline(self.provider.name, callbacks, metrics)
        connection = None

        def open_session():
            nonlocal connection
            connection = self._connect(plan_history, pipeline, metrics)
            return connection

        try:
            return pipeline.run("open", open_session, EventKind.CONNECTION_OPENING, EventKind.CONNECTION_OPENED)
        except BaseException:
            if connection is not None:
                connection._close()
            raise

    def _connect(
        self, plan_history: int, pipeline: _InterceptionPipeline | None, metrics: _PerformanceMetrics | None,
    ) -> "Connection":
        with self._lock:
            if self._keeper is None:
                raise sqlite3.ProgrammingError("Database is closed")
            raw = self._open()
            try:
                return Connection(self, raw, plan_history, pipeline, metrics=metrics)
            except BaseException:
                raw.close()
                raise

    @contextmanager
    def session(
        self,
        *,
        plan_history: int = 0,
        interceptors: Iterable[Interceptor] = (),
        performance_metrics: bool = False,
    ) -> Iterator["Connection"]:
        """Commit on success, roll back on error and always close the session."""
        connection = self.connect(
            plan_history=plan_history, interceptors=interceptors, performance_metrics=performance_metrics,
        )
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def close(self) -> None:
        """Close the fixture and prevent new sessions."""
        with self._lock:
            if self._keeper is not None:
                self._keeper.close()
                self._keeper = None

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def add_table(self, name: str, *columns: Column, primary_key: Sequence[str] = (), schema: str | None = None) -> None:
        """Create a fixture table using portable column types."""
        if not columns:
            raise ValueError("A table requires at least one column")
        definitions = [column.sql() for column in columns]
        if primary_key:
            key = ", ".join(quote_identifier(column) for column in primary_key)
            definitions.append(f"PRIMARY KEY ({key})")
        with self.session() as session:
            table = self._qualified_table(name, schema)
            session._raw.execute(f"CREATE TABLE {table} ({', '.join(definitions)})").close()

    def seed(self, table: str, columns: Sequence[str], rows: Iterable[Sequence], *, schema: str | None = None) -> None:
        """Insert fixture rows in one transaction."""
        if not columns:
            raise ValueError("Seed data requires column names")
        identifiers = ", ".join(map(quote_identifier, columns))
        placeholders = ", ".join("?" for _ in columns)
        target = self._qualified_table(table, schema)
        sql = f"INSERT INTO {target} ({identifiers}) VALUES ({placeholders})"
        with self.session() as session:
            session._raw.executemany(sql, rows).close()

    def register_sequence(self, name: str, *, start: int = 1, increment: int = 1) -> None:
        """Create a sequence shared by this database's sessions."""
        if type(start) is not int or type(increment) is not int or increment == 0:
            raise ValueError("Sequence start and nonzero increment must be integers")
        self._apply_sequence(SequenceDdl("CREATE", name, start, increment))

    def _apply_sequence(self, command: SequenceDdl) -> None:
        key = _object_name(command.name)
        if command.increment == 0:
            raise sqlite3.ProgrammingError("Sequence increment cannot be zero")
        with self._lock:
            if command.action == "CREATE":
                if key in self._sequences:
                    if command.conditional:
                        return
                    raise sqlite3.ProgrammingError(f"Sequence {command.name!r} already exists")
                start = 1 if command.start is None else command.start
                self._sequences[key] = _Sequence(start, command.increment or 1)
            elif command.action == "DROP":
                if self._sequences.pop(self._sequence_key(key), None) is None and not command.conditional:
                    raise sqlite3.OperationalError(f"Unknown sequence {command.name!r}")
            else:
                sequence = self._sequence(self._sequence_key(key))
                if command.start is not None:
                    sequence.next_value = command.start
                if command.increment is not None:
                    sequence.increment = command.increment

    def add_function(self, definition: FunctionDef) -> None:
        """Register or replace a scalar SQL routine across the fixture's sessions."""
        self._apply_function_change(FunctionDdl(definition.name, definition, or_replace=True))

    def _apply_function_change(self, command: FunctionDdl, owner: object | None = None) -> _FunctionChange | None:
        key = _object_name(command.name)
        default = self.provider.default_schema or ("main" if self.provider.name == "sqlite" else None)
        if len(key) == 1 and default is not None:
            key = (default, *key)
        with self._lock:
            if self._keeper is None:
                raise sqlite3.ProgrammingError("Database is closed")
            writer = self._function_writers.get(key)
            if writer is not None and writer is not owner:
                raise sqlite3.OperationalError(f"Function {command.name!r} is being changed by another transaction")
            previous = self._functions.get(key)
            definition = command.definition
            if definition is None and previous is None:
                if command.if_exists:
                    return None
                raise sqlite3.OperationalError(f"Function {command.name!r} does not exist")
            if definition is not None and previous is not None and not command.or_replace:
                raise sqlite3.OperationalError(f"Function {command.name!r} already exists")
            definitions = self._functions.copy()
            if definition is None:
                del definitions[key]
            else:
                definitions[key] = definition
                schema = key[0] if len(key) > 1 else None
                compile_function(definition, self.provider, self.version, definitions, schema)
            self._functions = definitions
            if owner is not None:
                self._function_writers[key] = owner
                return _FunctionChange(key, previous)
            return None

    def register_procedure(self, name: str, handler: Callable[..., ProcedureResult]) -> None:
        """Register a procedure handler accepting the active connection and arguments."""
        if not callable(handler):
            raise TypeError("Procedure handler must be callable")
        self._store_procedure(name, handler)

    def add_procedure(self, definition: ProcedureDef) -> None:
        """Register an argument signature and its default output behavior."""
        self._store_procedure(definition.name, definition)

    def _store_procedure(self, name: str, procedure: ProcedureDef | Callable[..., ProcedureResult]) -> None:
        key = _object_name(name)
        with self._lock:
            if key in self._procedures:
                raise sqlite3.ProgrammingError(f"Procedure {name!r} already exists")
            self._procedures[key] = procedure

    def _sequence_key(self, key: tuple[str, ...]) -> tuple[str, ...]:
        if key in self._sequences:
            return key
        default = self.provider.default_schema
        if len(key) == 2 and key[0] == default:
            return key[1:]
        if len(key) == 1:
            preferred = (default, key[0]) if default else key
            if preferred in self._sequences:
                return preferred
            matches = [name for name in self._sequences if len(name) == 2 and name[1] == key[0]]
            if len(matches) == 1:
                return matches[0]
        return key

    def _sequence(self, key: tuple[str, ...]) -> _Sequence:
        try:
            return self._sequences[key]
        except KeyError as error:
            raise sqlite3.OperationalError(f"Unknown sequence {key!r}") from error


class Connection:
    """Execute provider SQL while holding an independent transaction and cursor state."""

    def __init__(
        self, database: Database, raw: sqlite3.Connection, plan_history: int,
        pipeline: _InterceptionPipeline | None = None,
        *,
        metrics: _PerformanceMetrics | None = None,
    ):
        self.database = database
        self._raw = raw
        self._pipeline = pipeline
        self._metrics = metrics
        self._owns_database = False
        self._closed = False
        self._transaction: Transaction | None = None
        self._savepoints: dict[str, _Savepoint] = {}
        self._function_owner = object()
        self._function_journal: list[_FunctionChange] = []
        self._attached_schemas = set(database._schemas)
        self._plans: deque[ExecutionPlan] = deque(maxlen=plan_history)
        self._last_statement_rows = 0
        self._function_dispatch_registered = False
        self._function_registry = database._functions
        self._function_plans: dict[tuple[str, ...], tuple[Statement, tuple[Statement | None, ...]]] = {}
        if self.database.provider.dialect == "tsql":
            raw.create_function(_TSQL_ROWCOUNT_FUNCTION, 0, lambda: self._last_statement_rows)
        self._sequence_values: dict[tuple[str, ...], int] = {}
        self._last_sequence: tuple[str, ...] | None = None
        if self.database.provider.supports_sequences(self.version):
            raw.create_function("nextval", 1, self.next_value)
            raw.create_function("currval", 1, self.current_value)
        if self.provider == "firebird":
            raw.create_function("gen_id", 2, self._firebird_gen_id)
        if self.provider == "postgresql":
            raw.create_function("lastval", 0, self.last_value)
            raw.create_function("setval", 2, self.set_value)
            raw.create_function("setval", 3, self.set_value)
        for function in database.scalar_functions:
            function.register(raw)

    @property
    def provider(self) -> str:
        return self.database.provider.name

    @property
    def version(self) -> str:
        return self.database.version

    @property
    def in_transaction(self) -> bool:
        return not self._closed and self._raw.in_transaction

    @property
    def current_isolation_level(self) -> IsolationLevel:
        """Return the requested isolation level of the active mock transaction."""
        self._reconcile_transaction()
        return self._transaction.isolation_level if self._transaction is not None else IsolationLevel.UNSPECIFIED

    @property
    def isolation_level(self) -> str | None:
        return self._raw.isolation_level

    @isolation_level.setter
    def isolation_level(self, level: str | None) -> None:
        self._raw.isolation_level = level
        self._reconcile_transaction(committed=level is None)

    @property
    def last_execution_plan(self) -> ExecutionPlan | None:
        return self._plans[-1] if self._plans else None

    @property
    def execution_plans(self) -> tuple[ExecutionPlan, ...]:
        return tuple(self._plans)

    def capture_performance_snapshot(self) -> PerformanceSnapshot:
        """Read independent phase counters for this connection."""
        return self._metrics.snapshot() if self._metrics is not None else PerformanceSnapshot()

    def _time(self, phase: str, action: Callable, *args):
        if self._metrics is None:
            return action(*args)
        return self._metrics.measure(phase, action, *args)

    def _sync_schemas(self) -> None:
        with self.database._lock:
            if self.database._keeper is None:
                return
            for schema, uri in self.database._schemas.items():
                if schema not in self._attached_schemas:
                    self.database._attach(self._raw, schema, uri)
                    self._attached_schemas.add(schema)

    def cursor(self) -> "Cursor":
        cursor = Cursor(self, self._raw.cursor())
        if self._pipeline is not None:
            try:
                self._pipeline.command_created()
            except BaseException:
                cursor.close()
                raise
        return cursor

    def execute(self, sql: str, parameters=()) -> "Cursor":
        return self.cursor().execute(sql, parameters)

    def executemany(self, sql: str, parameters: Iterable) -> "Cursor":
        return self.cursor().executemany(sql, parameters)

    def execute_batch(self, commands: Iterable[BatchCommand]) -> "Cursor":
        """Run individually bound SQL commands and expose their ordered result sets."""
        return self.cursor().execute_batch(commands)

    def executescript(self, sql: str) -> None:
        """Run a SQLite script using SQLite's transaction semantics."""
        if self._pipeline is None:
            self._executescript(sql)
        else:
            self._pipeline.command(
                "executescript", CommandContext(sql, ()), lambda command: self._executescript(command.sql),
            )

    def _executescript(self, sql: str) -> None:
        if self.provider != "sqlite":
            raise sqlite3.NotSupportedError("executescript requires the SQLite provider")
        if not isinstance(sql, str):
            raise TypeError("executescript requires SQL text")
        self._sync_schemas()
        self._commit()
        self._time("sql.script", self._raw.executescript, sql).close()

    def create_function(self, name: str, nargs: int, handler: Callable | None, *, deterministic: bool = False) -> None:
        """Register a session-local SQL function."""
        self._raw.create_function(name, nargs, handler, deterministic=deterministic)

    def _stored_functions(self) -> dict[tuple[str, ...], FunctionDef]:
        definitions = self.database._functions
        if definitions and not self._function_dispatch_registered:
            self._raw.create_function(_STORED_CALL, -1, self._call_function)
            self._function_dispatch_registered = True
        if self._function_registry is not definitions:
            self._function_registry = definitions
            self._function_plans.clear()
        return definitions

    def _call_function(self, encoded_name: str, *arguments):
        return self._time("function.execute", self._evaluate_function, encoded_name, arguments)

    def _evaluate_function(self, encoded_name: str, arguments: tuple):
        key = tuple(json.loads(encoded_name))
        definitions = self._stored_functions()
        definition = definitions[key]
        definition.validate_arity(len(arguments))
        plan = self._function_plans.get(key)
        if plan is None:
            schema = key[0] if len(key) > 1 else None
            plan = compile_function(definition, self.database.provider, self.version, definitions, schema)
            self._function_plans[key] = plan
        body, defaults = plan
        values = list(arguments)
        for expression in defaults[len(arguments):]:
            if expression is None:
                raise sqlite3.ProgrammingError(f"Function {definition.name!r} requires more arguments")
            values.append(self._evaluate_scalar(expression, ()))
        return self._evaluate_scalar(body, values)

    def _evaluate_scalar(self, statement: Statement, values: Sequence):
        # The outer SQLite statement stays active while this independent cursor reads the scalar.
        cursor = self._raw.execute(statement.sql, tuple(values[index] for index in statement.bindings))
        try:
            return cursor.fetchone()[0]
        finally:
            cursor.close()

    def _apply_function_ddl(self, command: FunctionDdl) -> None:
        owner = self._function_owner if self.in_transaction else None
        change = self.database._apply_function_change(command, owner)
        if change is not None:
            self._function_journal.append(change)

    def _finish_function_changes(self, keep: int, *, committed: bool = False) -> None:
        if keep == len(self._function_journal):
            return
        finished = self._function_journal[keep:]
        retained = {change.key for change in self._function_journal[:keep]}
        released = {change.key for change in finished} - retained
        with self.database._lock:
            if not committed:
                # Publish one registry snapshot after undoing the whole journal tail.
                definitions = self.database._functions.copy()
                for change in reversed(finished):
                    if change.previous is None:
                        definitions.pop(change.key, None)
                    else:
                        definitions[change.key] = change.previous
                self.database._functions = definitions
            for key in released:
                del self.database._function_writers[key]
        del self._function_journal[keep:]

    def _reconcile_transaction(self, *, committed: bool = False) -> None:
        if (self._transaction is not None or self._savepoints or self._function_journal) and not self.in_transaction:
            self._finish_function_changes(0, committed=committed)
            self._transaction = None
            self._savepoints.clear()

    def _finish_transaction(self, operation: str, action: Callable[[], None]) -> None:
        phase = f"transaction.{operation}"
        if self._pipeline is None:
            self._time(phase, action)
        else:
            self._pipeline.run(
                operation, lambda: self._time(phase, action),
                EventKind.TRANSACTION_EXECUTING, EventKind.TRANSACTION_EXECUTED,
                failed=EventKind.TRANSACTION_FAILED, isolation_level=self.current_isolation_level,
            )

    def commit(self) -> None:
        self._finish_transaction("commit", self._commit)

    def _commit(self) -> None:
        self._raw.commit()
        self._reconcile_transaction(committed=True)

    def rollback(self) -> None:
        self._finish_transaction("rollback", self._rollback)

    def _rollback(self) -> None:
        self._raw.rollback()
        self._reconcile_transaction()

    def close(self) -> None:
        if self._pipeline is None:
            self._close()
        else:
            self._pipeline.run("close", self._close, EventKind.CONNECTION_CLOSING, EventKind.CONNECTION_CLOSED)

    def _close(self) -> None:
        try:
            self._raw.close()
            self._closed = True
            self._reconcile_transaction()
        finally:
            if self._owns_database:
                self.database.close()

    def begin(self, mode: str = "DEFERRED") -> None:
        """Start an explicit transaction with the requested SQLite lock mode."""
        self.begin_transaction(mode=mode)

    def begin_transaction(
        self, isolation_level: IsolationLevel | str = IsolationLevel.UNSPECIFIED, *, mode: str = "DEFERRED",
    ) -> Transaction:
        """Begin a transaction and return a handle tied to this transaction only."""
        isolation = IsolationLevel(isolation_level)
        if self._pipeline is None:
            return self._time("transaction.begin", self._begin_transaction, isolation, mode)
        return self._pipeline.run(
            "begin", lambda: self._time("transaction.begin", self._begin_transaction, isolation, mode),
            EventKind.TRANSACTION_STARTING, EventKind.TRANSACTION_STARTED,
            isolation_level=isolation,
        )

    def _begin_transaction(self, isolation: IsolationLevel, mode: str) -> Transaction:
        mode = mode.upper()
        if mode not in {"DEFERRED", "IMMEDIATE", "EXCLUSIVE"}:
            raise ValueError(f"Unknown transaction mode {mode!r}")
        self._reconcile_transaction()
        self._sync_schemas()
        self._raw.execute(f"BEGIN {mode}").close()
        try:
            self.savepoint("__tx_begin__")
        except sqlite3.Error:
            self._rollback()
            raise
        self._transaction = Transaction(self, isolation)
        return self._transaction

    def _savepoint_key(self, name: str) -> str:
        self._reconcile_transaction()
        if self._closed:
            raise sqlite3.ProgrammingError("Connection is closed")
        if not self.in_transaction:
            raise sqlite3.OperationalError("No active transaction for savepoint operation")
        if not isinstance(name, str) or not name.strip() or "\0" in name:
            raise ValueError("Savepoint name must be nonempty and cannot contain NUL")
        return name.strip().casefold()

    def savepoint(self, name: str) -> None:
        key = self._savepoint_key(name)
        token = f"dbslm_{uuid4().hex}"
        self._raw.execute(f"SAVEPOINT {quote_identifier(token)}").close()
        self._savepoints.pop(key, None)
        self._savepoints[key] = _Savepoint(token, len(self._function_journal))

    def _run_native_savepoint(self, operation: str, name: str) -> None:
        # SQLite executescript can leave native savepoints open. Such frames
        # predate any managed savepoints created after the script.
        try:
            self._raw.execute(f"{operation} {quote_identifier(name.strip())}").close()
        except sqlite3.OperationalError as error:
            if "no such savepoint" not in str(error).casefold():
                raise
            raise sqlite3.OperationalError(f"Savepoint {name!r} not found") from error
        if operation == "ROLLBACK TO SAVEPOINT":
            self._finish_function_changes(0)
        self._savepoints.clear()
        self._reconcile_transaction(committed=operation == "RELEASE SAVEPOINT")

    def rollback_to(self, name: str) -> None:
        key = self._savepoint_key(name)
        checkpoint = self._savepoints.get(key)
        if checkpoint is None:
            self._run_native_savepoint("ROLLBACK TO SAVEPOINT", name)
            return
        self._raw.execute(f"ROLLBACK TO SAVEPOINT {quote_identifier(checkpoint.token)}").close()
        self._finish_function_changes(checkpoint.function_changes)
        while next(reversed(self._savepoints)) != key:
            self._savepoints.popitem()

    def release(self, name: str) -> None:
        key = self._savepoint_key(name)
        if not self.database.provider.supports_release_savepoint:
            raise sqlite3.NotSupportedError(f"RELEASE SAVEPOINT is unsupported for {self.provider}")
        checkpoint = self._savepoints.get(key)
        if checkpoint is None:
            self._run_native_savepoint("RELEASE SAVEPOINT", name)
            return
        if next(reversed(self._savepoints)) == key:
            self._raw.execute(f"RELEASE SAVEPOINT {quote_identifier(checkpoint.token)}").close()
        # SQLite RELEASE would remove all newer savepoints as well.
        # Retain that underlying frame until a later rollback or the end of the transaction.
        del self._savepoints[key]

    def next_value(self, name: str) -> int:
        with self.database._lock:
            key = self.database._sequence_key(_object_name(name))
            sequence = self.database._sequence(key)
            value = sequence.next_value
            sequence.next_value += sequence.increment
            self._sequence_values[key] = value
            self._last_sequence = key
            return value

    def current_value(self, name: str) -> int:
        with self.database._lock:
            key = self.database._sequence_key(_object_name(name))
            try:
                return self._sequence_values[key]
            except KeyError as error:
                raise sqlite3.OperationalError(f"Sequence {name!r} has no value in this session") from error

    def last_value(self) -> int:
        if self._last_sequence is None:
            raise sqlite3.OperationalError("No sequence has been advanced in this session")
        return self._sequence_values[self._last_sequence]

    def _firebird_gen_id(self, name: str, step: int) -> int:
        if type(step) is not int:
            raise ValueError("GEN_ID step must be an integer")
        with self.database._lock:
            key = self.database._sequence_key(_object_name(name))
            sequence = self.database._sequence(key)
            value = sequence.next_value - sequence.increment + step
            if step:
                sequence.next_value = value + sequence.increment
                self._sequence_values[key] = value
                self._last_sequence = key
            return value

    def set_value(self, name: str, value: int, is_called: bool = True) -> int:
        if type(value) is not int:
            raise ValueError("Sequence value must be an integer")
        with self.database._lock:
            key = self.database._sequence_key(_object_name(name))
            sequence = self.database._sequence(key)
            sequence.next_value = value + sequence.increment if is_called else value
            if is_called:
                self._sequence_values[key] = value
        return value

    def __enter__(self) -> "Connection":
        self._raw.__enter__()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        if not self.in_transaction:
            self._exit_transaction(exc_type, exc_value, traceback)
        else:
            self._finish_transaction(
                "commit" if exc_type is None else "rollback",
                lambda: self._exit_transaction(exc_type, exc_value, traceback),
            )

    def _exit_transaction(self, exc_type, exc_value, traceback) -> None:
        committed = False
        try:
            self._raw.__exit__(exc_type, exc_value, traceback)
            committed = exc_type is None
        finally:
            self._reconcile_transaction(committed=committed)


class Cursor:
    """Execute, bind and fetch from one result set at a time."""

    def __init__(self, connection: Connection, raw: sqlite3.Cursor):
        self.connection = connection
        self._raw = raw
        self._closed = False
        self._procedure: ProcedureResult | None = None
        self._batch: _BatchResult | None = None
        self._buffer: ResultSet | None = None
        self._control_result = False
        self._position = 0
        self._plan: ExecutionPlan | None = None

    @property
    def arraysize(self) -> int:
        return self._raw.arraysize

    @arraysize.setter
    def arraysize(self, size: int) -> None:
        self._raw.arraysize = size

    @property
    def description(self):
        if self._batch is not None or self._buffer is not None:
            return self._buffer.description if self._buffer is not None else None
        if self._procedure is not None:
            if self._procedure.columns or self._procedure.has_result_set:
                return tuple((name, None, None, None, None, None, None) for name in self._procedure.columns)
            return None
        return self._raw.description

    @property
    def rowcount(self) -> int:
        if self._batch is not None:
            return self._batch.rowcount
        if self._control_result:
            return 0
        return self._procedure.rowcount if self._procedure is not None else self._raw.rowcount

    @property
    def lastrowid(self):
        if self._batch is not None:
            return self._batch.lastrowid
        return None if self._procedure is not None else self._raw.lastrowid

    @property
    def return_value(self):
        """Return the registered procedure's scalar return value."""
        if self._batch is not None:
            return self._batch.return_value
        return self._procedure.return_value if self._procedure is not None else None

    @property
    def procedure_parameters(self) -> tuple | None:
        """Return argument values in binding order after the last procedure call."""
        if self._batch is not None:
            return self._batch.procedure_parameters
        return self._procedure.parameters if self._procedure is not None else None

    def _reset(self) -> None:
        if self._closed:
            raise sqlite3.ProgrammingError("Cursor is closed")
        # Close an unread result before starting another operation.
        old_size = self._raw.arraysize
        self._raw.close()
        self._raw = self.connection._raw.cursor()
        self._raw.arraysize = old_size
        self._procedure = None
        self._batch = None
        self._buffer = None
        self._control_result = False
        self._plan = None
        self._position = 0

    def _prepare(self, sql: str) -> Statement:
        self._reset()
        self.connection._sync_schemas()
        return self.connection._time("sql.parse", self._translate, sql)

    def _translate(self, sql: str) -> Statement:
        return prepare(
            sql, self.connection.database.provider, self.connection.version,
            functions=self.connection._stored_functions(),
        )

    def _explain(self, statement: Statement, values) -> tuple[str, ...]:
        if not self.connection._plans.maxlen or not _PLAN_STATEMENT.match(statement.sql.lstrip()):
            return ()
        return self.connection._time("sql.explain", self._read_plan, statement, values)

    def _read_plan(self, statement: Statement, values) -> tuple[str, ...]:
        cursor = self.connection._raw.cursor()
        try:
            return tuple(row[3] for row in cursor.execute("EXPLAIN QUERY PLAN " + statement.sql, values))
        except sqlite3.Error:
            return ()
        finally:
            cursor.close()

    def _record(self, original: str, statement: Statement, operations: tuple[str, ...], start: float) -> None:
        if self.connection.database.provider.dialect == "tsql" and not is_tsql_rowcount_probe(original):
            count = len(self._buffer.rows) if self._buffer is not None else max(0, self.rowcount)
            self.connection._last_statement_rows = count
        if self.connection._plans.maxlen:
            self._plan = ExecutionPlan(original, statement.sql, operations, (perf_counter() - start) * 1_000, self.rowcount)
            self.connection._plans.append(self._plan)

    def _run_command(self, operation: str, sql: str | None, parameters, action):
        pipeline = self.connection._pipeline
        if pipeline is None:
            return action(sql, parameters)
        return pipeline.command(
            operation, CommandContext(sql, parameters),
            lambda command: action(command.sql, command.parameters), rowcount=lambda _: self.rowcount,
        )

    def execute(self, sql: str, parameters=()) -> "Cursor":
        return self._run_command("execute", sql, parameters, self._execute)

    def _execute(self, sql: str, parameters) -> "Cursor":
        statements = self.connection._time("sql.split", split_statements, sql, self.connection.database.provider)
        if len(statements) < 2:
            return self._execute_single(statements[0] if statements else "", parameters)

        def run(cursor: "Cursor"):
            bindings = SharedBatchBindings(statements, parameters, self.connection.database.provider)
            for statement in bindings.statements:
                cursor._execute_single(statement.sql, bindings.values_for(statement))
                bindings.apply_output(statement, cursor.procedure_parameters)
                yield statement.sql

        return self.connection._time("batch.execute", self._collect_batch, run)

    def execute_batch(self, commands: Iterable[BatchCommand]) -> "Cursor":
        """Execute ordered commands with independent parameter collections."""
        return self._run_command("execute_batch", None, commands, self._execute_batch)

    def _execute_batch(self, _sql, commands: Iterable[BatchCommand]) -> "Cursor":
        def run(cursor: "Cursor"):
            for command in commands:
                cursor._execute(command.sql, command.parameters)
                yield command.sql

        return self.connection._time("batch.execute", self._collect_batch, run)

    def _collect_batch(self, run: Callable[["Cursor"], Iterator[str]]) -> "Cursor":
        self._reset()
        pending: deque[ResultSet] = deque()
        affected = 0
        statements = []
        lastrowid = None
        procedure_parameters = None
        return_value = None
        with Cursor(self.connection, self.connection._raw.cursor()) as cursor:
            for sql in run(cursor):
                statements.append(sql)
                while cursor.description is not None:
                    description = cursor.description
                    rows = cursor.fetchall()
                    if description:
                        pending.append(ResultSet(description, rows))
                    if cursor.nextset() is None:
                        break
                affected += max(0, cursor.rowcount)
                if cursor.lastrowid is not None:
                    lastrowid = cursor.lastrowid
                if cursor.procedure_parameters is not None:
                    procedure_parameters = cursor.procedure_parameters
                    return_value = cursor.return_value
        rowcount = normalize_batch_rowcount(affected, statements, self.connection.database.provider)
        self._batch = _BatchResult(pending, rowcount, lastrowid, procedure_parameters, return_value)
        self.nextset()
        return self

    def nextset(self) -> bool | None:
        """Discard unread rows and advance to the next result in the current batch."""
        if self._closed:
            raise sqlite3.ProgrammingError("Cursor is closed")
        if self._batch is None:
            return None
        self._buffer = self._batch.pending.popleft() if self._batch.pending else None
        self._position = 0
        return True if self._buffer is not None else None

    def _execute_single(self, sql: str, parameters) -> "Cursor":
        transaction = transaction_command(sql, self.connection.database.provider)
        if transaction is not None:
            self._reset()
            if parameters:
                raise sqlite3.ProgrammingError("Transaction statements do not accept parameters")
            start = perf_counter()
            self.connection._time("transaction.control", transaction.execute, self.connection)
            self._control_result = True
            self._record(sql, Statement(sql), (), start)
            return self
        procedure_name = procedure_call_name(sql, self.connection.database.provider)
        if procedure_name is not None:
            start = perf_counter()
            self._callproc(procedure_name, parameters)
            self._record(sql, Statement(sql), (), start)
            return self
        routine = function_ddl(sql, self.connection.database.provider, self.connection.version)
        if routine is not None:
            self._reset()
            if parameters:
                raise sqlite3.ProgrammingError("Function DDL does not accept external parameters")
            start = perf_counter()
            self.connection._time("function.ddl", self.connection._apply_function_ddl, routine)
            self._control_result = True
            self._record(sql, Statement(sql), (), start)
            return self
        command = sequence_ddl(sql, self.connection.database.provider, self.connection.version)
        if command is not None:
            self._reset()
            if parameters:
                raise sqlite3.ProgrammingError("Sequence DDL does not accept parameters")
            start = perf_counter()
            self.connection._time("sequence.ddl", self.connection.database._apply_sequence, command)
            self._record(sql, Statement(sql), (), start)
            return self
        statement = self._prepare(sql)
        values = self.connection._time("sql.bind", statement.values, parameters)
        operations = self._explain(statement, values)
        start = perf_counter()
        try:
            self.connection._time("sql.execute", self._raw.execute, statement.sql, values)
            if self.connection.database.provider.dialect == "tsql" and self._raw.description is not None:
                self._buffer = ResultSet(
                    self._raw.description, self.connection._time("reader.buffer", self._raw.fetchall),
                )
        finally:
            self.connection._reconcile_transaction()
        self._record(sql, statement, operations, start)
        return self

    def executemany(self, sql: str, parameters: Iterable) -> "Cursor":
        return self._run_command("executemany", sql, parameters, self._executemany)

    def _executemany(self, sql: str, parameters: Iterable) -> "Cursor":
        statement = self._prepare(sql)
        start = perf_counter()
        bind = statement.values
        if self.connection._metrics is not None:
            def bind(row):
                return self.connection._time("sql.bind", statement.values, row)

        try:
            self.connection._time(
                "sql.executemany", self._raw.executemany, statement.sql, (bind(row) for row in parameters),
            )
        finally:
            self.connection._reconcile_transaction()
        self._record(sql, statement, (), start)
        return self

    def callproc(self, procname: str, parameters=()) -> tuple:
        """Invoke a registered procedure in the current connection and return its parameters."""
        return self._run_command("callproc", procname, parameters, self._callproc)

    def _callproc(self, procname: str, parameters) -> tuple:
        return self.connection._time("procedure.execute", self._invoke_procedure, procname, parameters)

    def _invoke_procedure(self, procname: str, parameters) -> tuple:
        self._reset()
        database = self.connection.database
        with database._lock:
            procedure = database._procedures.get(_object_name(procname))
        if procedure is None:
            raise ProcedureError(f"PROCEDURE {procname!r} does not exist", 1305)
        if isinstance(procedure, ProcedureDef):
            result = execute_definition(procedure, parameters, provider=self.connection.provider)
        else:
            result = execute_handler(procname, procedure, self.connection, parameters)
        self._procedure = result
        self.connection._last_statement_rows = 0
        return () if result.parameters is None else result.parameters

    def _fetch(self, size: int | None) -> list:
        if self.connection._metrics is None:
            return self._fetch_rows(size)
        return self.connection._time("reader.fetch", self._fetch_rows, size)

    def _fetch_rows(self, size: int | None) -> list:
        if self._closed:
            raise sqlite3.ProgrammingError("Cursor is closed")
        if self.description is None:
            raise sqlite3.ProgrammingError("No result set to fetch")
        start = perf_counter()
        buffered = self._buffer.rows if self._buffer is not None else None
        if buffered is None and self._procedure is not None:
            buffered = self._procedure.rows
        if buffered is not None:
            end = None if size is None else self._position + size
            rows = list(buffered[self._position:end])
            self._position += len(rows)
        else:
            rows = self._raw.fetchall() if size is None else self._raw.fetchmany(size)
        if self._plan is not None:
            self._plan.elapsed_ms += (perf_counter() - start) * 1_000
            self._plan.returned_rows += len(rows)
            self._plan.affected_rows = self.rowcount
        return rows

    def fetchone(self):
        rows = self._fetch(1)
        return rows[0] if rows else None

    def fetchmany(self, size: int | None = None) -> list:
        size = self.arraysize if size is None else size
        if size < 0:
            raise ValueError("Fetch size must be nonnegative")
        if not size:
            return []
        return self._fetch(size)

    def fetchall(self) -> list:
        return self._fetch(None)

    def setinputsizes(self, sizes) -> None:
        self._raw.setinputsizes(sizes)

    def setoutputsize(self, size, column=None) -> None:
        self._raw.setoutputsize(size, column)

    def close(self) -> None:
        self._raw.close()
        self._closed = True
        self._batch = None
        self._buffer = None

    def __iter__(self) -> "Cursor":
        return self

    def __next__(self):
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def __enter__(self) -> "Cursor":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()


def connect(
    provider: str = "sqlite",
    *,
    version: str | int | None = None,
    plan_history: int = 0,
    interceptors: Iterable[Interceptor] = (),
    performance_metrics: bool = False,
    engine: str = "legacy",
    locale: str | None = None,
) -> Connection:
    """Create a standalone in-memory DB-API connection."""
    database = Database(provider, version, engine=engine, locale=locale)
    try:
        connection = database.connect(
            plan_history=plan_history, interceptors=interceptors, performance_metrics=performance_metrics,
        )
    except BaseException:
        database.close()
        raise
    connection._owns_database = True
    return connection
