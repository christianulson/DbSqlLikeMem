"""Optional integrations for the native engine."""

from __future__ import annotations

from collections.abc import Iterable
from contextlib import contextmanager

from .connection import NativeDatabase
from .interception import Interceptor


@contextmanager
def sqlalchemy_engine(
    database: NativeDatabase,
    *,
    plan_history: int = 0,
    interceptors: Iterable[Interceptor] = (),
    performance_metrics: bool = False,
):
    """Supply native DB-API sessions to a SQLAlchemy engine."""

    from sqlalchemy import create_engine, event
    from sqlalchemy.pool import NullPool

    callbacks = tuple(interceptors)
    engine = create_engine(
        "sqlite+pysqlite://",
        creator=lambda: database.connect(
            plan_history=plan_history,
            interceptors=callbacks,
            performance_metrics=performance_metrics,
        ),
        poolclass=NullPool,
    )

    @event.listens_for(engine, "begin")
    def begin_driver_transaction(connection):
        fixture = connection.connection.driver_connection
        if not fixture.in_transaction:
            fixture.begin()

    @event.listens_for(engine, "savepoint")
    def begin_savepoint_transaction(connection, _name):
        fixture = connection.connection.driver_connection
        if not fixture.in_transaction:
            fixture.begin()

    try:
        yield engine
    finally:
        engine.dispose()


@contextmanager
def sqlalchemy_session(database: NativeDatabase, **options):
    """Yield a SQLAlchemy session bound to a native engine."""

    from sqlalchemy.orm import Session

    with sqlalchemy_engine(database, **options) as engine:
        with Session(engine) as session:
            yield session


__all__ = ["sqlalchemy_engine", "sqlalchemy_session"]
