"""Native SQL engine for ``dbsqllikemem``.

The package is a direct port of the C# parser and executor. It does not depend
on ``sqlite3`` or ``sqlglot``; callers create a ``NativeDatabase`` and use the
DB-API connection, cursor and transaction objects exported here.
"""

from __future__ import annotations

from .connection import (
    BatchCommand,
    Column,
    ExecutionPlan,
    IsolationLevel,
    NativeConnection,
    NativeCursor,
    NativeDatabase,
    Transaction,
)
from .db_types import DbType
from .dialect import Dialect, get_dialect
from .errors import (
    CheckConstraintError,
    DataError,
    DataTooLongError,
    DataTruncatedError,
    DatabaseError,
    DuplicateKeyError,
    Error,
    ForeignKeyViolationError,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    NullViolationError,
    OperationalError,
    ParameterError,
    ProgrammingError,
    ReferencedRowError,
    SqlMockError,
    TableNotFoundError,
    UnknownColumnError,
    UnsupportedFeatureError,
)
from .executor import ColumnInfo, Executor, ResultSet
from .integrations import sqlalchemy_engine, sqlalchemy_session
from .interception import (
    CommandContext,
    EventKind,
    FaultInjectionInterceptor,
    InterceptionEvent,
    InterceptionPipeline,
    LoggingInterceptor,
    RecordingInterceptor,
    TextWriterInterceptor,
    format_event,
)
from .models import ColumnDef, DatabaseMock, SchemaMock, SequenceDef, TableMock
from .parser import ParseError, parse
from .profiler import ProfiledConnection, ProfiledCursor, Profiler, ProfilerStep, profile
from .routines import (
    FunctionDef,
    FunctionParameter,
    ParameterDirection,
    ProcedureArgument,
    ProcedureDef,
    ProcedureError,
    ProcedureParameter,
    ProcedureResult,
)

__all__ = [
    "BatchCommand",
    "CheckConstraintError",
    "Column",
    "ColumnDef",
    "ColumnInfo",
    "CommandContext",
    "DataError",
    "DataTooLongError",
    "DataTruncatedError",
    "DatabaseError",
    "DatabaseMock",
    "DbType",
    "Dialect",
    "DuplicateKeyError",
    "Error",
    "EventKind",
    "ExecutionPlan",
    "Executor",
    "FaultInjectionInterceptor",
    "ForeignKeyViolationError",
    "FunctionDef",
    "FunctionParameter",
    "IntegrityError",
    "InterfaceError",
    "InterceptionEvent",
    "InterceptionPipeline",
    "InternalError",
    "IsolationLevel",
    "LoggingInterceptor",
    "NativeConnection",
    "NativeCursor",
    "NativeDatabase",
    "NotSupportedError",
    "NullViolationError",
    "OperationalError",
    "ParameterError",
    "ParameterDirection",
    "ParseError",
    "ProcedureArgument",
    "ProcedureDef",
    "ProcedureError",
    "ProcedureParameter",
    "ProcedureResult",
    "ProfiledConnection",
    "ProfiledCursor",
    "Profiler",
    "ProfilerStep",
    "ProgrammingError",
    "RecordingInterceptor",
    "ReferencedRowError",
    "ResultSet",
    "SchemaMock",
    "SequenceDef",
    "SqlMockError",
    "TableMock",
    "TableNotFoundError",
    "TextWriterInterceptor",
    "Transaction",
    "UnknownColumnError",
    "UnsupportedFeatureError",
    "format_event",
    "get_dialect",
    "parse",
    "profile",
    "sqlalchemy_engine",
    "sqlalchemy_session",
]
