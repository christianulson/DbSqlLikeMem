"""SQL catalog queries organized by the original database strategies."""

from . import db2, firebird, mariadb, mysql, oracle, postgresql, sqlserver


CATALOGS = {
    "db2": db2.QUERIES,
    "firebird": firebird.QUERIES,
    "mariadb": mariadb.QUERIES,
    "mysql": mysql.QUERIES,
    "oracle": oracle.QUERIES,
    "postgresql": postgresql.QUERIES,
    "sqlazure": sqlserver.QUERIES,
    "sqlserver": sqlserver.QUERIES,
}
