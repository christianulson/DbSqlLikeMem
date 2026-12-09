"""In-memory DB-API 2.0 connections for SQL repository tests."""

from sqlite3 import (
    Binary,
    DataError,
    DatabaseError,
    Date,
    DateFromTicks,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Time,
    TimeFromTicks,
    Timestamp,
    TimestampFromTicks,
    Warning,
)

from .batches import BatchCommand
from .database import Column, Connection, Cursor, Database, ExecutionPlan, connect
from .functions import FunctionDef, FunctionParameter
from .metrics import PerformanceSnapshot, PhaseMetric
from .procedures import ParameterDirection, ProcedureArgument, ProcedureDef, ProcedureError, ProcedureParameter, ProcedureResult
from .providers import PROVIDERS, Provider, get_provider
from .transactions import IsolationLevel, Transaction

apilevel = "2.0"
paramstyle = "qmark"
threadsafety = 1

# SQLite's cursor descriptions do not include DB-API type codes.
STRING = str
BINARY = bytes
NUMBER = (int, float)
DATETIME = (Date, Time, Timestamp)
ROWID = int

__all__ = [
    "BINARY", "DATETIME", "NUMBER", "ROWID", "STRING", "BatchCommand", "Binary", "Column",
    "Connection", "Cursor", "DataError", "Database", "DatabaseError", "Date",
    "DateFromTicks", "Error", "ExecutionPlan", "FunctionDef", "FunctionParameter", "IntegrityError", "InterfaceError",
    "InternalError", "IsolationLevel", "NotSupportedError", "OperationalError", "PROVIDERS",
    "ParameterDirection", "PerformanceSnapshot", "PhaseMetric", "ProcedureArgument", "ProcedureDef", "ProcedureError",
    "ProcedureParameter", "ProcedureResult", "ProgrammingError", "Provider", "Time",
    "TimeFromTicks",
    "Timestamp", "TimestampFromTicks", "Transaction", "Warning", "apilevel", "connect",
    "get_provider", "paramstyle", "threadsafety",
]
