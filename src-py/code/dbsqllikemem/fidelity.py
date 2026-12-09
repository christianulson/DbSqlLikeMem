"""Compare a mock's query result against a driver-backed database session."""

from dataclasses import dataclass


@dataclass(frozen=True)
class QueryResult:
    """Capture ordered columns and rows while a DB-API cursor is still open."""

    columns: tuple[str, ...]
    rows: tuple[tuple, ...]


def query_result(connection, sql: str, parameters=()) -> QueryResult:
    """Read a result without taking ownership of the connection or transaction."""
    cursor = connection.cursor()
    try:
        cursor.execute(sql, parameters)
        if cursor.description is None:
            raise ValueError("The comparison statement must return a result set")
        columns = tuple(column[0] for column in cursor.description)
        return QueryResult(columns, tuple(tuple(row) for row in cursor.fetchall()))
    finally:
        cursor.close()


def assert_query_matches(
    mock, reference, sql: str, parameters=(), *, reference_sql: str | None = None, reference_parameters=None,
) -> None:
    """Raise with both result shapes and values when a query differs."""
    actual = query_result(mock, sql, parameters)
    expected = query_result(
        reference,
        sql if reference_sql is None else reference_sql,
        parameters if reference_parameters is None else reference_parameters,
    )
    if actual != expected:
        raise AssertionError(f"Query result differs from the reference.\nExpected {expected!r}\nActual {actual!r}")
