"""Factories and SQL-function registration for Python test frameworks."""

from collections.abc import Iterable
from contextlib import contextmanager

from .database import Database
from .interception import Interceptor
from .scalar_functions import SqlFunction as SqlFunction


@contextmanager
def sqlalchemy_engine(
    database: Database,
    *,
    plan_history: int = 0,
    interceptors: Iterable[Interceptor] = (),
    performance_metrics: bool = False,
):
    """Supply fixture DB-API sessions to a SQLAlchemy engine using SQLite SQL."""
    from sqlalchemy import create_engine, event
    from sqlalchemy.pool import NullPool

    if database.provider.name != "sqlite":
        raise ValueError("The SQLAlchemy ORM adapter uses the SQLite provider")
    callbacks = tuple(interceptors)
    engine = create_engine(
        "sqlite+pysqlite://",
        creator=lambda: database.connect(
            plan_history=plan_history, interceptors=callbacks, performance_metrics=performance_metrics,
        ),
        poolclass=NullPool,
    )

    @event.listens_for(engine, "savepoint")
    def begin_savepoint_transaction(connection, _name):
        fixture = connection.connection.driver_connection
        if not fixture.in_transaction:
            fixture.begin()

    try:
        yield engine
    finally:
        engine.dispose()
