"""Recursive-descent parser for the native engine.

The parser covers the statement families implemented by the executor and keeps
the original token spelling so aliases and error messages stay stable.
"""

from __future__ import annotations

from dataclasses import fields, is_dataclass, replace
from decimal import Decimal
import re
from typing import Sequence

from . import ast
from . import errors
from .dialect import Dialect
from .tokenizer import Token, TokenKind, tokenize


class ParseError(errors.ProgrammingError):
    """Report invalid SQL before execution starts."""


_CONVERT_TYPE_NAMES = frozenset(
    {
        "BIGINT",
        "BINARY",
        "BIT",
        "BLOB",
        "CHAR",
        "CLOB",
        "DATE",
        "DATETIME",
        "DECIMAL",
        "DOUBLE",
        "FLOAT",
        "INT",
        "INTEGER",
        "NCHAR",
        "NUMERIC",
        "NVARCHAR",
        "REAL",
        "SMALLINT",
        "TEXT",
        "TIME",
        "TIMESTAMP",
        "VARBINARY",
        "VARCHAR",
    }
)
_TYPE_JOINERS = {
    "PRECISION",
    "VARYING",
    "WITH",
    "WITHOUT",
    "TIME",
    "ZONE",
    "RAW",
    "UNSIGNED",
    "SIGNED",
}

_CONSTRAINT_KEYWORDS = {
    "NOT",
    "NULL",
    "PRIMARY",
    "IDENTITY",
    "AUTOINCREMENT",
    "DEFAULT",
    "UNIQUE",
    "REFERENCES",
    "CHECK",
    "COLLATE",
    "GENERATED",
    "COMMENT",
    "ON",
    "AS",
    "CONSTRAINT",
}


class Parser:
    """Parse one SQL statement into the engine AST."""

    def __init__(self, sql: str, dialect: Dialect) -> None:
        self.sql = sql
        self.dialect = dialect
        self.tokens = tokenize(
            sql,
            backslash_escapes=dialect.name in {"mysql", "mariadb"},
            double_quote_identifiers=dialect.name not in {"mysql", "mariadb"},
            bracket_identifiers=dialect.name in {"sqlserver", "sqlazure", "auto"},
            hash_comments=dialect.name in {"mysql", "mariadb"},
            hash_identifiers=dialect.name in {"sqlserver", "sqlazure"},
        )
        self.index = 0

    # --- token helpers ---------------------------------------------------

    def peek(self, offset: int = 0) -> Token:
        """Return a token ahead of the cursor without consuming it."""

        position = min(self.index + offset, len(self.tokens) - 1)
        return self.tokens[position]

    def advance(self) -> Token:
        """Consume and return the current token."""

        token = self.tokens[self.index]
        if self.index < len(self.tokens) - 1:
            self.index += 1
        return token

    def match_keyword(self, *names: str) -> bool:
        """Consume the current token when it is one of the keywords."""

        token = self.peek()
        if token.kind is TokenKind.KEYWORD and token.text.upper() in {name.upper() for name in names}:
            self.advance()
            return True
        return False

    def expect_keyword(self, name: str) -> Token:
        """Consume a required keyword or raise ``ParseError``."""

        token = self.peek()
        if token.kind is TokenKind.KEYWORD and token.text.upper() == name.upper():
            return self.advance()
        raise self.error(f"Expected {name} but found {token.text or 'end of statement'}")

    def match_operator(self, *names: str) -> str | None:
        """Consume the current token when it is one of the operators."""

        token = self.peek()
        if token.kind is TokenKind.OPERATOR and token.text in names:
            self.advance()
            return token.text
        return None

    def expect_operator(self, name: str) -> Token:
        """Consume a required operator or raise ``ParseError``."""

        token = self.peek()
        if token.kind is TokenKind.OPERATOR and token.text == name:
            return self.advance()
        raise self.error(f"Expected {name} but found {token.text or 'end of statement'}")

    def match_symbol(self, kind: TokenKind) -> bool:
        """Consume the current token when it has the supplied punctuation kind."""

        if self.peek().kind is kind:
            self.advance()
            return True
        return False

    def expect_symbol(self, kind: TokenKind) -> Token:
        """Consume a required punctuation token or raise ``ParseError``."""

        token = self.peek()
        if token.kind is kind:
            return self.advance()
        raise self.error(f"Expected {kind.value} but found {token.text or 'end of statement'}")

    def match_word(self, *names: str) -> bool:
        """Consume a keyword or an identifier with the given spelling."""

        token = self.peek()
        if token.kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER) and str(
            token.text
        ).upper() in {name.upper() for name in names}:
            self.advance()
            return True
        return False

    def expect_identifier(self, what: str = "identifier") -> str:
        """Consume an identifier, accepting non-reserved keywords as names."""

        token = self.peek()
        if token.kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD):
            self.advance()
            return str(token.value)
        raise self.error(f"Expected {what} but found {token.text or 'end of statement'}")

    def error(self, message: str) -> ParseError:
        """Create a parse error with the current source position."""

        token = self.peek()
        return ParseError(f"{message} (position {token.position})")

    def expect_end(self) -> None:
        """Require the end of the statement, accepting trailing semicolons."""

        while self.match_symbol(TokenKind.SEMICOLON):
            pass
        token = self.peek()
        if token.kind is not TokenKind.EOF:
            raise self.error(f"Unexpected token {token.text!r}")

    # --- entry point -----------------------------------------------------

    def parse(self) -> ast.Statement:
        """Parse the input and return one statement."""

        while self.match_symbol(TokenKind.SEMICOLON):
            pass
        token = self.peek()
        if token.kind is TokenKind.EOF:
            raise self.error("Empty SQL statement")

        if token.kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD) and token.text.upper() == "PRAGMA":
            statement = self.parse_pragma()
        elif token.kind is TokenKind.KEYWORD:
            keyword = token.text.upper()
            if keyword == "SELECT":
                statement = self.parse_select()
            elif keyword == "WITH":
                statement = self.parse_with()
            elif keyword in {"INSERT", "REPLACE"}:
                statement = self.parse_insert()
            elif keyword == "UPDATE":
                statement = self.parse_update()
            elif keyword == "DELETE":
                statement = self.parse_delete()
            elif keyword == "MERGE":
                statement = self.parse_merge()
            elif keyword == "CALL":
                statement = self.parse_call()
            elif keyword == "EXECUTE":
                statement = self.parse_execute()
            elif keyword == "CREATE":
                statement = self.parse_create()
            elif keyword == "RECREATE":
                statement = self.parse_recreate()
            elif keyword == "DROP":
                statement = self.parse_drop()
            elif keyword == "TRUNCATE":
                statement = self.parse_truncate()
            elif keyword == "ALTER":
                statement = self.parse_alter()
            elif keyword in {"BEGIN", "START", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"}:
                statement = self.parse_transaction()
            elif keyword == "SET":
                statement = self.parse_set()
            else:
                raise self.error(f"Unsupported statement {token.text!r}")
        else:
            raise self.error(f"Expected a SQL statement but found {token.text!r}")

        self.expect_end()
        return statement

    # --- statements ------------------------------------------------------

    def parse_with(self) -> ast.Statement:
        """Parse WITH followed by SELECT, INSERT, UPDATE or DELETE."""

        ctes = self.parse_ctes_if_present()
        token = self.peek()
        keyword = str(token.value).upper()
        if keyword in {"INSERT", "REPLACE"}:
            return replace(self.parse_insert(), ctes=ctes)
        if keyword == "UPDATE":
            return replace(self.parse_update(), ctes=ctes)
        if keyword == "DELETE":
            return replace(self.parse_delete(), ctes=ctes)
        return self._parse_select_compound(ctes)

    def parse_select(self) -> ast.Statement:
        """Parse a SELECT statement or a compound set query."""

        return self._parse_select_compound(self.parse_ctes_if_present())

    def _parse_select_compound(self, ctes: tuple[ast.Cte, ...]) -> ast.Statement:
        """Parse a SELECT compound after its optional WITH prefix."""

        parts = [self.parse_select_core()]
        operators: list[str] = []
        while True:
            if self.match_keyword("UNION"):
                operator = "UNION ALL" if self.match_keyword("ALL") else "UNION"
            elif self.match_keyword("INTERSECT"):
                operator = "INTERSECT ALL" if self.match_keyword("ALL") else "INTERSECT"
            elif self.match_keyword("EXCEPT"):
                operator = "EXCEPT ALL" if self.match_keyword("ALL") else "EXCEPT"
            else:
                break
            operators.append(operator)
            parts.append(self.parse_select_core())

        order_by = self.parse_order_by()
        limit, offset = self.parse_limit_offset()
        if (
            offset is not None
            and not order_by
            and self.dialect.name in {"sqlserver", "sqlazure"}
        ):
            raise errors.ProgrammingError(
                "OFFSET requires ORDER BY. Adicione ORDER BY a consulta.",
                provider=self.dialect.name,
                code=None,
            )
        for_json = None
        locking = None
        if self.match_keyword("FOR"):
            if self.match_keyword("JSON"):
                mode = "AUTO" if self.match_word("AUTO") else "PATH"
                self.match_word("PATH")
                for_json = mode
                if self.match_symbol(TokenKind.COMMA):
                    while True:
                        if (
                            self.peek().kind
                            in (TokenKind.IDENTIFIER, TokenKind.KEYWORD)
                            and self.peek().text.upper()
                            == "WITHOUT_ARRAY_WRAPPER"
                        ):
                            self.advance()
                            for_json += ":RAW"
                        elif self.match_word("WITHOUT"):
                            self.expect_identifier("ARRAY_WRAPPER")
                            for_json += ":RAW"
                        elif self.match_word("ROOT"):
                            self.expect_symbol(TokenKind.LPAREN)
                            root_token = self.peek()
                            self.advance()
                            self.expect_symbol(TokenKind.RPAREN)
                            for_json += f":ROOT={root_token.value}"
                        elif self.match_word("INCLUDE_NULL_VALUES"):
                            for_json += ":NULLS"
                        else:
                            break
                        if not self.match_symbol(TokenKind.COMMA):
                            break
            elif self.match_keyword("UPDATE"):
                if self.dialect.name not in {"mysql", "mariadb", "postgresql"}:
                    raise self.error(
                        "SELECT locking clauses are not supported by this dialect"
                    )
                locking = "FOR UPDATE"
                if self.match_word("NOWAIT"):
                    locking += " NOWAIT"
                elif self.match_word("SKIP"):
                    self.match_word("LOCKED")
                    locking += " SKIP LOCKED"
            elif self.match_word("SHARE"):
                if self.dialect.name not in {"mysql", "mariadb", "postgresql"}:
                    raise self.error(
                        "SELECT locking clauses are not supported by this dialect"
                    )
                locking = "FOR SHARE"
                if self.match_word("NOWAIT"):
                    locking += " NOWAIT"
                elif self.match_word("SKIP"):
                    self.match_word("LOCKED")
                    locking += " SKIP LOCKED"
            else:
                raise self.error("Expected JSON, UPDATE or SHARE after FOR")
        elif self.match_word("LOCK"):
            if self.dialect.name not in {"mysql", "mariadb"}:
                raise self.error(
                    "LOCK IN SHARE MODE is not supported by this dialect"
                )
            self.expect_keyword("IN")
            self.match_word("SHARE")
            self.match_word("MODE")
            locking = "LOCK IN SHARE MODE"
        if self.dialect.name in {"sqlserver", "sqlazure"} and self.match_word("OPTION"):
            self.expect_symbol(TokenKind.LPAREN)
            depth = 1
            while depth > 0:
                token = self.advance()
                if token.kind is TokenKind.LPAREN:
                    depth += 1
                elif token.kind is TokenKind.RPAREN:
                    depth -= 1
                elif token.kind is TokenKind.EOF:
                    raise self.error("Unterminated OPTION clause")
        if len(parts) == 1 and not operators:
            part = parts[0]
            where, row_limit = self._normalize_auto_rownum(
                part.where,
                limit if limit is not None else part.limit,
                offset if offset is not None else part.offset,
            )
            return ast.SelectStatement(
                items=part.items,
                source=part.source,
                joins=part.joins,
                where=where,
                group_by=part.group_by,
                having=part.having,
                order_by=tuple(order_by),
                limit=row_limit,
                offset=offset if offset is not None else part.offset,
                distinct=part.distinct,
                distinct_on=part.distinct_on,
                grouping_sets=part.grouping_sets,
                ctes=ctes,
                for_json=for_json,
                locking=locking,
                into=part.into,
                calc_found_rows=part.calc_found_rows,
            )
        return ast.UnionStatement(
            tuple(parts),
            tuple(operators),
            tuple(order_by),
            limit,
            offset,
            ctes,
            locking,
        )

    def _normalize_auto_rownum(
        self,
        where: ast.Expr | None,
        limit: ast.Expr | None,
        offset: ast.Expr | None,
    ) -> tuple[ast.Expr | None, ast.Expr | None]:
        """Rewrite Oracle-style ROWNUM limits used by the Auto dialect."""

        if self.dialect.name != "auto" or where is None or offset is not None:
            return where, limit
        terms: list[ast.Expr] = []

        def collect(node: ast.Expr) -> None:
            if isinstance(node, ast.BinaryOp) and node.op == "AND":
                collect(node.left)
                collect(node.right)
            else:
                terms.append(node)

        collect(where)
        if any(_contains_token(term, "OR") for term in terms):
            return where, limit
        rownum_terms: list[tuple[int, ast.Expr]] = []
        for index, term in enumerate(terms):
            comparison = _rownum_comparison(term)
            if comparison is not None:
                rownum_terms.append((index, comparison))
            elif _contains_token(term, "ROWNUM"):
                return where, limit
        if len(rownum_terms) != 1:
            return where, limit
        index, rownum_limit = rownum_terms[0]
        remaining = [term for pos, term in enumerate(terms) if pos != index]
        rebuilt: ast.Expr | None = None
        for term in remaining:
            rebuilt = term if rebuilt is None else ast.BinaryOp("AND", rebuilt, term)
        return rebuilt, _tighten_row_limit(limit, rownum_limit)

    def parse_ctes_if_present(self) -> tuple[ast.Cte, ...]:
        """Parse an optional WITH prefix."""

        if not self.match_keyword("WITH"):
            return ()
        self.dialect.require("cte", "WITH")
        recursive = self.match_keyword("RECURSIVE")
        ctes: list[ast.Cte] = []
        while True:
            name = self.expect_identifier("CTE name")
            columns = tuple(self.parse_optional_column_list())
            self.expect_keyword("AS")
            if self.peek().text.upper() in {"MATERIALIZED", "NOT"}:
                if not self.dialect.supports_cte_materialized:
                    raise self.error(
                        "MATERIALIZED CTE hints are not supported by this dialect"
                    )
                self.dialect.require("materialized", "MATERIALIZED CTE")
                if self.match_word("NOT"):
                    self.match_word("MATERIALIZED")
                else:
                    self.match_word("MATERIALIZED")
            self.expect_symbol(TokenKind.LPAREN)
            select = self.parse_select()
            self.expect_symbol(TokenKind.RPAREN)
            if not isinstance(select, (ast.SelectStatement, ast.UnionStatement)):
                raise self.error("A CTE must contain a SELECT query")
            ctes.append(ast.Cte(name, select, columns, recursive))
            if not self.match_symbol(TokenKind.COMMA):
                break
        return tuple(ctes)

    def parse_select_core(self) -> ast.SelectStatement:
        """Parse a single SELECT block without ORDER BY or LIMIT."""

        self.expect_keyword("SELECT")
        calc_found_rows = False
        if (
            self.peek().kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD)
            and self.peek().text.upper() == "SQL_CALC_FOUND_ROWS"
        ):
            if self.dialect.name not in {"mysql", "mariadb", "auto"}:
                raise self.error(
                    "SQL_CALC_FOUND_ROWS is not supported by this dialect"
                )
            self.advance()
            calc_found_rows = True
        distinct = self.match_keyword("DISTINCT")
        distinct_on: tuple[ast.Expr, ...] = ()
        if distinct and self.peek().text.upper() == "ON":
            if self.dialect.name != "postgresql":
                raise self.error("DISTINCT ON is not supported by this dialect")
            self.advance()
            self.expect_symbol(TokenKind.LPAREN)
            values = [self.parse_expression()]
            while self.match_symbol(TokenKind.COMMA):
                values.append(self.parse_expression())
            self.expect_symbol(TokenKind.RPAREN)
            distinct_on = tuple(values)
        if not distinct:
            self.match_keyword("ALL")

        limit = None
        if self.peek().is_keyword("TOP") and not self.dialect.supports_top:
            raise self.error("TOP is not supported by this dialect")
        if self.match_keyword("TOP"):
            limit = self.parse_row_limit()
            self.match_keyword("PERCENT")
            self.match_keyword("WITH")
            self.match_keyword("TIES")
        if self.peek().is_keyword("FIRST") and not self.dialect.supports_first:
            raise self.error("FIRST is not supported by this dialect")
        if self.match_keyword("FIRST"):
            limit = self.parse_row_limit()
        offset_clause = None
        if self.match_keyword("SKIP"):
            offset_clause = self.parse_expression()

        items = [self.parse_select_item()]
        while self.match_symbol(TokenKind.COMMA):
            items.append(self.parse_select_item())

        into = None
        if self.match_keyword("INTO"):
            if self.dialect.name not in {"sqlserver", "sqlazure", "postgresql"}:
                raise self.error("SELECT INTO is not supported by this dialect")
            into = self.parse_table_source()

        source = None
        joins: list[ast.Join] = []
        if self.match_keyword("FROM"):
            source = self.parse_table_source()
            joins.extend(self.parse_joins())

        where = None
        if self.match_keyword("WHERE"):
            where = self.parse_expression()

        group_by: list[ast.Expr] = []
        grouping_sets: tuple[tuple[ast.Expr, ...], ...] = ()
        if self.match_keyword("GROUP"):
            self.expect_keyword("BY")
            if self.match_word("GROUPING"):
                if not self.match_word("SETS"):
                    raise self.error("Expected SETS after GROUPING")
                self.expect_symbol(TokenKind.LPAREN)
                sets: list[tuple[ast.Expr, ...]] = []
                while not self.match_symbol(TokenKind.RPAREN):
                    self.expect_symbol(TokenKind.LPAREN)
                    values: list[ast.Expr] = []
                    if not self.match_symbol(TokenKind.RPAREN):
                        values.append(self.parse_expression())
                        while self.match_symbol(TokenKind.COMMA):
                            values.append(self.parse_expression())
                        self.expect_symbol(TokenKind.RPAREN)
                    sets.append(tuple(values))
                    if not self.match_symbol(TokenKind.COMMA):
                        self.expect_symbol(TokenKind.RPAREN)
                        break
                grouping_sets = tuple(sets)
                group_by = [expr for group in sets for expr in group]
            elif self.match_word("ROLLUP") or self.match_word("CUBE"):
                self.expect_symbol(TokenKind.LPAREN)
                values = [self.parse_expression()]
                while self.match_symbol(TokenKind.COMMA):
                    values.append(self.parse_expression())
                self.expect_symbol(TokenKind.RPAREN)
                group_by = list(values)
                grouping_sets = tuple(
                    tuple(values[:index]) for index in range(len(values), -1, -1)
                )
            else:
                group_by.append(self.parse_expression())
                while self.match_symbol(TokenKind.COMMA):
                    group_by.append(self.parse_expression())

        having = None
        if self.match_keyword("HAVING"):
            having = self.parse_expression()

        return ast.SelectStatement(
            items=tuple(items),
            source=source,
            joins=tuple(joins),
            where=where,
            group_by=tuple(group_by),
            having=having,
            limit=limit,
            offset=offset_clause,
            distinct=distinct,
            distinct_on=distinct_on,
            grouping_sets=grouping_sets,
            into=into,
            calc_found_rows=calc_found_rows,
        )

    def parse_row_limit(self) -> ast.Expr:
        """Parse a TOP/FIRST row limit without consuming the projection star."""

        if self.peek().kind is TokenKind.NUMBER:
            token = self.advance()
            return ast.Literal(token.value)
        if self.match_symbol(TokenKind.LPAREN):
            expression = self.parse_expression()
            self.expect_symbol(TokenKind.RPAREN)
            return expression
        return self.parse_expression()

    def parse_limit_offset(self) -> tuple[ast.Expr | None, ast.Expr | None]:
        """Parse the trailing LIMIT/OFFSET/FETCH clause."""

        limit = None
        offset = None
        if self.match_keyword("ROWS"):
            limit = self.parse_row_limit()
            if self.match_keyword("TO"):
                end = self.parse_row_limit()
                offset = ast.BinaryOp(
                    "-", limit, ast.Literal(1)
                )
                limit = ast.BinaryOp("-", end, offset)
        elif self.peek().is_keyword("LIMIT") and not self.dialect.supports_limit:
            raise self.error("LIMIT is not supported by this dialect")
        elif self.match_keyword("LIMIT"):
            first = self.parse_expression()
            if self.match_symbol(TokenKind.COMMA):
                offset = first
                limit = self.parse_expression()
            else:
                limit = first
                if self.match_keyword("OFFSET"):
                    self.dialect.require("offset_fetch", "OFFSET")
                    offset = self.parse_expression()
        elif self.match_keyword("OFFSET"):
            self.dialect.require("offset_fetch", "OFFSET")
            offset = self.parse_expression()
            self.match_keyword("ROWS") or self.match_keyword("ROW")
            if self.match_keyword("FETCH"):
                self.match_keyword("NEXT") or self.match_keyword("FIRST")
                limit = self.parse_expression()
                self.match_keyword("ROWS") or self.match_keyword("ROW")
                self.expect_keyword("ONLY")
        elif self.match_keyword("FETCH"):
            self.dialect.require("offset_fetch", "FETCH")
            self.match_keyword("FIRST") or self.match_keyword("NEXT")
            limit = self.parse_expression()
            self.match_keyword("ROWS") or self.match_keyword("ROW")
            self.expect_keyword("ONLY")
        return limit, offset

    def parse_select_item(self) -> ast.SelectItem:
        """Parse one projection item."""

        if self.peek().kind is TokenKind.OPERATOR and self.peek().text == "*":
            self.advance()
            return ast.SelectItem(ast.Star())
        if (
            self.peek().kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD)
            and self.peek(1).kind is TokenKind.DOT
            and self.peek(2).kind is TokenKind.OPERATOR
            and self.peek(2).text == "*"
        ):
            qualifier = self.expect_identifier()
            self.expect_symbol(TokenKind.DOT)
            self.expect_operator("*")
            return ast.SelectItem(ast.Star(qualifier))

        expr = self.parse_expression()
        alias = self.parse_optional_alias()
        return ast.SelectItem(expr, alias)

    def parse_optional_alias(self) -> str | None:
        """Read an explicit or implicit projection alias."""

        if self.match_keyword("AS"):
            return self.expect_identifier("alias")
        token = self.peek()
        if token.kind is TokenKind.IDENTIFIER:
            self.advance()
            return str(token.value)
        return None

    def parse_table_source(self) -> "ast.TableSource | ast.TableFunctionSource | ast.DerivedTableSource | ast.PivotSource":
        """Parse a table reference, derived table, function or pivot source."""

        self.match_word("LATERAL")
        token = self.peek()
        if token.kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD):
            function_token = token
            lparen_offset = 1
            if (
                self.peek(1).kind is TokenKind.DOT
                and self.peek(2).kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD)
                and self.peek(3).kind is TokenKind.LPAREN
            ):
                function_token = self.peek(2)
                lparen_offset = 3
            if (
                function_token.text.upper()
                in {
                    "OPENJSON",
                    "JSON_TABLE",
                    "STRING_SPLIT",
                    "JSON_EACH",
                    "JSONB_EACH",
                    "JSON_TREE",
                    "JSONB_TREE",
                }
                and self.peek(lparen_offset).kind is TokenKind.LPAREN
            ):
                return self.parse_pivot_wrapper(
                    self.parse_table_function_source()
                )
        if token.kind is TokenKind.LPAREN and (
            self.peek(1).is_keyword("SELECT") or self.peek(1).is_keyword("WITH")
        ):
            self.advance()
            select = self.parse_select()
            self.expect_symbol(TokenKind.RPAREN)
            alias = self.parse_optional_table_alias()
            return self.parse_pivot_wrapper(ast.DerivedTableSource(select, alias))

        first = self.expect_identifier("table name")
        second = None
        if self.match_symbol(TokenKind.DOT):
            second = self.expect_identifier("table name")
        schema, name = (first, second) if second is not None else (None, first)
        partitions: tuple[str, ...] = ()
        if self.match_keyword("PARTITION"):
            partitions = tuple(self.parse_column_list())
        index_hints: list[str] = []
        while True:
            hint = None
            if self.match_word("USE"):
                hint = "USE"
            elif self.match_word("FORCE"):
                hint = "FORCE"
            elif self.match_word("IGNORE"):
                hint = "IGNORE"
            if hint is None:
                break
            if self.dialect.name not in {"mysql", "mariadb"}:
                raise self.error(
                    "Index hints are not supported by this dialect"
                )
            if not (self.match_word("INDEX") or self.match_word("KEY")):
                raise self.error("Expected INDEX or KEY after index hint")
            if self.match_word("FOR"):
                self.match_word("JOIN") or self.match_word("ORDER") or self.match_word(
                    "GROUP"
                )
                self.match_word("BY")
            if self.peek().kind is TokenKind.LPAREN:
                for index_name in self.parse_column_list():
                    index_hints.append(f"{hint}:{index_name}")
            else:
                break
        self.parse_sqlserver_table_hints()
        alias = self.parse_optional_table_alias()
        self.parse_sqlserver_table_hints(allow_bare=alias is not None)
        return self.parse_pivot_wrapper(
            ast.TableSource(
                name=name,
                schema=schema,
                alias=alias,
                partitions=partitions,
                index_hints=tuple(index_hints),
            )
        )

    def parse_sqlserver_table_hints(self, allow_bare: bool = False) -> None:
        """Consume and ignore SQL Server ``WITH (...)`` table hints."""

        if self.dialect.name not in {"sqlserver", "sqlazure"}:
            return
        if not self.match_word("WITH"):
            if not allow_bare or self.peek().kind is not TokenKind.LPAREN:
                return
        self.expect_symbol(TokenKind.LPAREN)
        depth = 1
        while depth > 0:
            token = self.advance()
            if token.kind is TokenKind.EOF:
                raise self.error("Unterminated table hint list")
            if token.kind is TokenKind.LPAREN:
                depth += 1
            elif token.kind is TokenKind.RPAREN:
                depth -= 1

    def parse_optional_table_alias(self) -> str | None:
        """Parse an optional table alias without consuming a following keyword."""

        if self.match_keyword("AS"):
            return self.expect_identifier("alias")
        token = self.peek()
        if token.kind is TokenKind.IDENTIFIER and str(token.value).upper() not in {
            "OUTPUT",
            "USING",
            "WHERE",
            "SET",
            "VALUES",
            "RETURNING",
            "ON",
            "WHEN",
            "FROM",
            "JOIN",
            "GROUP",
            "ORDER",
            "HAVING",
            "UNION",
            "LIMIT",
            "OFFSET",
            "FETCH",
            "FOR",
            "PIVOT",
            "UNPIVOT",
            "OPTION",
            "LOCK",
        }:
            self.advance()
            return str(token.value)
        return None

    def parse_pivot_wrapper(self, source):
        """Wrap a source in a PIVOT or UNPIVOT clause when present."""

        if self.match_keyword("UNPIVOT"):
            include_nulls = False
            if self.match_word("INCLUDE"):
                self.match_word("NULLS")
                include_nulls = True
            elif self.match_word("EXCLUDE"):
                self.match_word("NULLS")
            self.expect_symbol(TokenKind.LPAREN)
            value_column = self.expect_identifier("value column")
            self.expect_keyword("FOR")
            name_column = self.expect_identifier("name column")
            self.expect_keyword("IN")
            self.expect_symbol(TokenKind.LPAREN)
            columns: list[str] = []
            while not self.match_symbol(TokenKind.RPAREN):
                columns.append(self.expect_identifier("column"))
                if not self.match_symbol(TokenKind.COMMA):
                    self.expect_symbol(TokenKind.RPAREN)
                    break
            self.expect_symbol(TokenKind.RPAREN)
            alias = self.parse_optional_table_alias()
            return ast.UnpivotSource(
                source,
                value_column,
                name_column,
                tuple(columns),
                alias,
                include_nulls,
            )
        if not self.match_keyword("PIVOT"):
            return source
        self.expect_symbol(TokenKind.LPAREN)
        aggregates: list[ast.Expr] = []
        aggregate_aliases: list[str | None] = []
        aggregates.append(self.parse_expression())
        aggregate_aliases.append(
            self.expect_identifier("pivot aggregate alias")
            if self.match_keyword("AS")
            else None
        )
        while self.match_symbol(TokenKind.COMMA):
            aggregates.append(self.parse_expression())
            aggregate_aliases.append(
                self.expect_identifier("pivot aggregate alias")
                if self.match_keyword("AS")
                else None
            )
        aggregate = aggregates[0]
        self.expect_keyword("FOR")
        column = self.expect_identifier("pivot column")
        self.expect_keyword("IN")
        self.expect_symbol(TokenKind.LPAREN)
        values: list[str] = []
        value_aliases: list[str | None] = []
        while not self.match_symbol(TokenKind.RPAREN):
            token = self.peek()
            values.append(str(token.value))
            self.advance()
            value_alias = None
            if self.match_word("AS"):
                value_alias = self.expect_identifier("pivot alias")
            value_aliases.append(value_alias)
            if not self.match_symbol(TokenKind.COMMA):
                self.expect_symbol(TokenKind.RPAREN)
                break
        self.expect_symbol(TokenKind.RPAREN)
        alias = self.parse_optional_table_alias()
        if not isinstance(aggregate, ast.FunctionCall):
            raise self.error("PIVOT requires an aggregate function")
        return ast.PivotSource(
            source,
            aggregate,
            column,
            tuple(values),
            alias,
            tuple(value_aliases),
            tuple(aggregates),
            tuple(aggregate_aliases),
        )

    def parse_json_table_columns(
        self,
    ) -> tuple[list[ast.TableFunctionColumn], list[ast.JsonTableNested]]:
        """Parse JSON_TABLE COLUMNS entries, including NESTED PATH branches."""

        columns: list[ast.TableFunctionColumn] = []
        nested: list[ast.JsonTableNested] = []
        while not self.match_symbol(TokenKind.RPAREN):
            if self.match_word("NESTED"):
                self.match_keyword("PATH")
                path_token = self.peek()
                self.advance()
                self.expect_keyword("COLUMNS")
                self.expect_symbol(TokenKind.LPAREN)
                nested_columns, _ = self.parse_json_table_columns()
                nested.append(
                    ast.JsonTableNested(
                        str(path_token.value),
                        tuple(nested_columns),
                    )
                )
            else:
                columns.append(self.parse_json_table_column())
            if not self.match_symbol(TokenKind.COMMA):
                self.expect_symbol(TokenKind.RPAREN)
                break
        return columns, nested

    def parse_json_table_column(self) -> ast.TableFunctionColumn:
        """Parse one JSON_TABLE column, ordinality or EXISTS PATH entry."""

        column_name = self.expect_identifier("column")
        if self.match_word("FOR"):
            self.expect_identifier("ORDINALITY")
            return ast.TableFunctionColumn(
                column_name,
                "BIGINT",
                ordinality=True,
            )
        type_name, raw_args = self.parse_type()
        path = None
        exists = False
        if self.match_word("EXISTS"):
            self.expect_keyword("PATH")
            path = str(self.peek().value)
            self.advance()
            exists = True
        elif self.match_keyword("PATH"):
            path = str(self.peek().value)
            self.advance()
        default = None
        default_error = None
        default_on_error = False
        error_on_empty = False
        error_on_error = False
        while True:
            if self.match_keyword("DEFAULT"):
                expression = self.parse_expression()
                value = (
                    expression.value
                    if isinstance(expression, ast.Literal)
                    else None
                )
                if self.match_keyword("ON"):
                    if self.match_word("ERROR"):
                        default_error = value
                        default_on_error = True
                    else:
                        self.match_word("EMPTY")
                        default = value
                else:
                    default = value
                continue
            if self.match_word("ERROR"):
                self.expect_keyword("ON")
                if self.match_word("ERROR"):
                    error_on_error = True
                else:
                    self.match_word("EMPTY")
                    error_on_empty = True
                continue
            if self.match_word("NULL"):
                self.expect_keyword("ON")
                self.match_word("EMPTY")
                self.match_word("ERROR")
                continue
            break
        return ast.TableFunctionColumn(
            column_name,
            type_name,
            raw_args,
            path,
            exists=exists,
            default=default,
            default_error=default_error,
            default_on_error=default_on_error,
            error_on_empty=error_on_empty,
            error_on_error=error_on_error,
        )

    def parse_table_function_source(self) -> ast.TableFunctionSource:
        """Parse OPENJSON, JSON_TABLE and STRING_SPLIT sources."""

        first = self.expect_identifier("table function")
        if self.match_symbol(TokenKind.DOT):
            name = self.expect_identifier("table function").upper()
        else:
            name = first.upper()
        if name == "JSON_TABLE":
            self.dialect.require("json_table", "JSON_TABLE")
        elif name == "OPENJSON":
            self.dialect.require("openjson", "OPENJSON")
        self.expect_symbol(TokenKind.LPAREN)
        args: list[ast.Expr] = []
        columns: list[ast.TableFunctionColumn] = []
        nested: list[ast.JsonTableNested] = []
        root_path = None
        if name == "JSON_TABLE":
            args.append(self.parse_expression())
            self.expect_symbol(TokenKind.COMMA)
            root_path = str(self.peek().value)
            self.advance()
            self.expect_keyword("COLUMNS")
            self.expect_symbol(TokenKind.LPAREN)
            columns, nested = self.parse_json_table_columns()
            self.expect_symbol(TokenKind.RPAREN)
        else:
            if self.peek().kind is not TokenKind.RPAREN:
                args.append(self.parse_expression())
                while self.match_symbol(TokenKind.COMMA):
                    args.append(self.parse_expression())
            self.expect_symbol(TokenKind.RPAREN)
            if name == "OPENJSON" and self.match_keyword("WITH"):
                self.expect_symbol(TokenKind.LPAREN)
                while not self.match_symbol(TokenKind.RPAREN):
                    column_name = self.expect_identifier("column")
                    type_name, raw_args = self.parse_type()
                    path = None
                    if self.match_keyword("PATH"):
                        pass
                    if self.peek().kind is TokenKind.STRING:
                        path = str(self.peek().value)
                        self.advance()
                    as_json = False
                    if self.match_keyword("AS"):
                        if not self.match_word("JSON"):
                            raise self.error("Expected JSON after AS")
                        as_json = True
                    columns.append(
                        ast.TableFunctionColumn(
                            column_name,
                            type_name,
                            raw_args,
                            path,
                            as_json,
                        )
                    )
                    if not self.match_symbol(TokenKind.COMMA):
                        self.expect_symbol(TokenKind.RPAREN)
                        break
        alias = None
        if self.match_keyword("AS"):
            alias = self.expect_identifier("alias")
        else:
            token = self.peek()
            if token.kind is TokenKind.IDENTIFIER:
                self.advance()
                alias = str(token.value)
        return ast.TableFunctionSource(
            name,
            tuple(args),
            alias,
            tuple(columns),
            root_path,
            tuple(nested),
        )

    def parse_joins(self) -> list[ast.Join]:
        """Parse explicit joins and comma-separated cross joins."""

        joins: list[ast.Join] = []
        while True:
            if self.match_symbol(TokenKind.COMMA):
                joins.append(ast.Join("CROSS", self.parse_table_source()))
                continue

            kind = None
            if self.match_keyword("JOIN"):
                kind = "INNER"
            elif self.match_keyword("INNER"):
                self.expect_keyword("JOIN")
                kind = "INNER"
            elif self.match_keyword("CROSS"):
                if self.match_keyword("APPLY"):
                    kind = "CROSS APPLY"
                else:
                    self.expect_keyword("JOIN")
                    kind = "CROSS"
            elif self.match_keyword("OUTER"):
                self.expect_keyword("APPLY")
                kind = "OUTER APPLY"
            elif self.match_keyword("APPLY"):
                kind = "CROSS APPLY"
            elif self.match_keyword("LEFT"):
                self.match_keyword("OUTER")
                self.expect_keyword("JOIN")
                kind = "LEFT"
            elif self.match_keyword("RIGHT"):
                self.match_keyword("OUTER")
                self.expect_keyword("JOIN")
                kind = "RIGHT"
            elif self.match_keyword("FULL"):
                self.match_keyword("OUTER")
                self.expect_keyword("JOIN")
                kind = "FULL"
            if kind is None:
                break

            source = self.parse_table_source()
            on = None
            using: tuple[str, ...] = ()
            if self.match_keyword("ON"):
                on = self.parse_expression()
            elif self.match_keyword("USING"):
                self.expect_symbol(TokenKind.LPAREN)
                columns = [self.expect_identifier("column")]
                while self.match_symbol(TokenKind.COMMA):
                    columns.append(self.expect_identifier("column"))
                self.expect_symbol(TokenKind.RPAREN)
                using = tuple(columns)
            joins.append(ast.Join(kind, source, on, using))
        return joins

    def parse_order_by(self) -> list[ast.OrderByItem]:
        """Parse an ORDER BY clause."""

        items: list[ast.OrderByItem] = []
        if not self.match_keyword("ORDER"):
            return items
        self.expect_keyword("BY")
        while True:
            expr = self.parse_expression()
            desc = False
            if self.match_keyword("DESC"):
                desc = True
            else:
                self.match_keyword("ASC")
            nulls_first = None
            if self.peek().is_keyword("NULLS") and not self.dialect.supports_order_by_nulls:
                raise self.error("NULLS FIRST/LAST is not supported by this dialect")
            if self.match_keyword("NULLS"):
                if self.match_keyword("FIRST"):
                    nulls_first = True
                elif self.match_keyword("LAST"):
                    nulls_first = False
                else:
                    raise self.error("Expected FIRST or LAST after NULLS")
            items.append(ast.OrderByItem(expr, desc, nulls_first))
            if not self.match_symbol(TokenKind.COMMA):
                break
        return items

    def parse_insert(self) -> ast.InsertStatement:
        """Parse an INSERT or REPLACE statement."""

        conflict_action = None
        if not self.match_keyword("INSERT"):
            self.expect_keyword("REPLACE")
            conflict_action = "REPLACE"
        else:
            if self.match_keyword("OR"):
                conflict_action = self.expect_identifier("conflict action").upper()
        while True:
            if self.match_keyword("IGNORE") and conflict_action != "REPLACE":
                conflict_action = "IGNORE"
            elif self.match_word("LOW_PRIORITY"):
                pass
            elif self.match_word("HIGH_PRIORITY"):
                pass
            elif self.match_word("DELAYED"):
                pass
            else:
                break
        self.match_keyword("INTO")
        source = self.parse_table_source()
        partition_names: tuple[str, ...] = ()
        if self.match_keyword("PARTITION"):
            partition_names = tuple(self.parse_column_list())
        columns: list[str] = []
        if self.peek().kind is TokenKind.LPAREN:
            self.advance()
            if not self.match_symbol(TokenKind.RPAREN):
                columns.append(self.expect_identifier("column"))
                while self.match_symbol(TokenKind.COMMA):
                    columns.append(self.expect_identifier("column"))
                self.expect_symbol(TokenKind.RPAREN)

        output_items: tuple[ast.SelectItem, ...] = ()
        if self.match_word("OUTPUT"):
            output_items = self.parse_output_items()

        rows: list[tuple[ast.Expr, ...]] = []
        select = None
        default_values = False
        if self.match_keyword("DEFAULT"):
            self.expect_keyword("VALUES")
            default_values = True
        elif self.match_word("SET"):
            assignments = self.parse_assignments()
            columns = [name for name, _ in assignments]
            rows.append(tuple(expression for _, expression in assignments))
        elif self.match_keyword("VALUES") or self.match_word("VALUE"):
            while True:
                self.expect_symbol(TokenKind.LPAREN)
                values = [self.parse_expression()]
                while self.match_symbol(TokenKind.COMMA):
                    values.append(self.parse_expression())
                self.expect_symbol(TokenKind.RPAREN)
                rows.append(tuple(values))
                if not self.match_symbol(TokenKind.COMMA):
                    break
        elif self.peek().is_keyword("SELECT") or self.peek().is_keyword("WITH"):
            select = self.parse_select()
        else:
            raise self.error("Expected VALUES, DEFAULT VALUES or SELECT after INSERT")

        do_nothing = False
        conflict_assignments: tuple[tuple[str, ast.Expr], ...] = ()
        duplicate_assignments: tuple[tuple[str, ast.Expr], ...] = ()
        conflict_target_columns: tuple[str, ...] = ()
        conflict_constraint = None
        conflict_target_where = None
        conflict_update_where = None
        if self.match_keyword("ON"):
            if self.match_keyword("CONFLICT"):
                if not self.dialect.supports_on_conflict:
                    raise self.error("ON CONFLICT is not supported by this dialect")
                self.dialect.require("on_conflict", "ON CONFLICT")
                if self.match_keyword("ON"):
                    self.expect_keyword("CONSTRAINT")
                    conflict_constraint = self.parse_qualified_name()
                elif self.peek().kind is TokenKind.LPAREN:
                    conflict_target_columns = tuple(self.parse_column_list())
                if self.match_keyword("WHERE"):
                    conflict_target_where = self.parse_expression()
                if self.match_keyword("DO"):
                    if self.match_keyword("NOTHING"):
                        do_nothing = True
                    elif self.match_keyword("UPDATE"):
                        self.expect_keyword("SET")
                        conflict_assignments = self.parse_assignments()
                        if self.match_keyword("WHERE"):
                            conflict_update_where = self.parse_expression()
                    else:
                        raise self.error("Expected NOTHING or UPDATE after DO")
                else:
                    raise self.error("Expected DO after ON CONFLICT")
            elif self.match_keyword("DUPLICATE"):
                if not self.dialect.supports_on_duplicate:
                    raise self.error(
                        "ON DUPLICATE KEY UPDATE is not supported by this dialect"
                    )
                self.expect_keyword("KEY")
                self.expect_keyword("UPDATE")
                duplicate_assignments = self.parse_assignments()
            else:
                raise self.error("Expected CONFLICT or DUPLICATE after ON")

        returning = output_items or self.parse_returning()
        return ast.InsertStatement(
            source,
            tuple(rows),
            tuple(columns),
            select,
            default_values,
            returning,
            do_nothing,
            conflict_assignments,
            duplicate_assignments,
            conflict_action,
            partition_names,
            conflict_target_columns=conflict_target_columns,
            conflict_constraint=conflict_constraint,
            conflict_target_where=conflict_target_where,
            conflict_update_where=conflict_update_where,
        )

    def parse_assignments(self) -> tuple[tuple[str, ast.Expr], ...]:
        """Parse a comma-separated assignment list."""

        assignments: list[tuple[str, ast.Expr]] = []
        while True:
            name = self.expect_identifier("column")
            if self.match_symbol(TokenKind.DOT):
                name = self.expect_identifier("column")
            self.expect_operator("=")
            assignments.append((name, self.parse_expression()))
            if not self.match_symbol(TokenKind.COMMA):
                break
        return tuple(assignments)

    def parse_output_items(self) -> tuple[ast.SelectItem, ...]:
        """Parse a SQL Server OUTPUT projection."""

        items = [self.parse_select_item()]
        while self.match_symbol(TokenKind.COMMA):
            items.append(self.parse_select_item())
        return tuple(items)

    def parse_returning(self) -> tuple[ast.SelectItem, ...]:
        """Parse an optional RETURNING clause."""

        if self.peek().is_keyword("RETURNING") and not self.dialect.supports_returning:
            raise self.error("RETURNING is not supported by this dialect")
        if self.peek().is_keyword("RETURNING"):
            self.dialect.require("returning", "RETURNING")
        if not self.match_keyword("RETURNING"):
            return ()
        items = [self.parse_select_item()]
        while self.match_symbol(TokenKind.COMMA):
            items.append(self.parse_select_item())
        return tuple(items)

    def parse_update(self) -> ast.UpdateStatement:
        """Parse an UPDATE statement."""

        self.expect_keyword("UPDATE")
        source = self.parse_table_source()
        leading_joins = tuple(self.parse_joins())
        self.expect_keyword("SET")
        assignments = self.parse_assignments()
        output_items: tuple[ast.SelectItem, ...] = ()
        if self.match_word("OUTPUT"):
            output_items = self.parse_output_items()
        from_source = None
        from_joins: tuple[ast.Join, ...] = ()
        if self.match_keyword("FROM"):
            if self.dialect.name in {"mysql", "mariadb"}:
                raise errors.UnsupportedFeatureError(
                    "SQL nao suportado para dialeto: UPDATE ... FROM ... JOIN",
                    provider=self.dialect.name,
                    code=None,
                )
            from_source = self.parse_table_source()
            from_joins = tuple(self.parse_joins())
        where = None
        if self.match_keyword("WHERE"):
            where = self.parse_expression()
        returning = output_items or self.parse_returning()
        return ast.UpdateStatement(
            source,
            assignments,
            where,
            returning,
            from_source,
            leading_joins=leading_joins,
            from_joins=from_joins,
        )

    def parse_delete(self) -> ast.DeleteStatement:
        """Parse a DELETE statement."""

        self.expect_keyword("DELETE")
        if not self.peek().is_keyword("FROM"):
            self.parse_qualified_name()
            self.expect_keyword("FROM")
            source = self.parse_table_source()
            joins = tuple(self.parse_joins())
            where = None
            if self.match_keyword("WHERE"):
                where = self.parse_expression()
            returning = self.parse_returning()
            return ast.DeleteStatement(
                source,
                where,
                returning,
                delete_joins=joins,
            )
        self.match_keyword("FROM")
        source = self.parse_table_source()
        output_items: tuple[ast.SelectItem, ...] = ()
        if self.match_word("OUTPUT"):
            output_items = self.parse_output_items()
        using_source = None
        if self.match_keyword("USING"):
            using_source = self.parse_table_source()
        where = None
        if self.match_keyword("WHERE"):
            where = self.parse_expression()
        returning = output_items or self.parse_returning()
        return ast.DeleteStatement(source, where, returning, using_source)

    def parse_call(self) -> ast.CallStatement:
        """Parse a CALL statement."""

        self.expect_keyword("CALL")
        name = self.parse_qualified_name()
        args: list[ast.Expr] = []
        if self.match_symbol(TokenKind.LPAREN):
            if not self.match_symbol(TokenKind.RPAREN):
                args.append(self.parse_expression())
                while self.match_symbol(TokenKind.COMMA):
                    args.append(self.parse_expression())
                self.expect_symbol(TokenKind.RPAREN)
        return ast.CallStatement(name, tuple(args))

    def parse_execute(self) -> ast.Statement:
        """Parse EXECUTE BLOCK or EXECUTE STATEMENT."""

        self.expect_keyword("EXECUTE")
        block = self.expect_identifier("BLOCK or STATEMENT")
        if block.upper() == "STATEMENT":
            return ast.ExecuteStatement(self.parse_expression())
        if block.upper() != "BLOCK":
            raise self.error("Only EXECUTE BLOCK or EXECUTE STATEMENT is supported")
        parameters: tuple[ast.FunctionParameterSpec, ...] = ()
        returns: tuple[ast.FunctionParameterSpec, ...] = ()
        if self.peek().kind is TokenKind.LPAREN:
            parameters = self.parse_execute_block_parameters()
        if self.match_word("RETURNS"):
            returns = self.parse_execute_block_parameters()
        self.match_keyword("AS")
        declarations_start = self.peek().position
        while not self.peek().is_keyword("BEGIN"):
            if self.peek().kind is TokenKind.EOF:
                raise self.error("EXECUTE BLOCK requires BEGIN")
            self.advance()
        declarations = self.sql[declarations_start:self.peek().position].strip()
        self.expect_keyword("BEGIN")
        body_start = self.peek().position
        depth = 0
        case_depth = 0
        end_token = None
        while True:
            token = self.advance()
            if token.kind is TokenKind.EOF:
                raise self.error("Unterminated EXECUTE BLOCK body")
            if token.kind is TokenKind.KEYWORD:
                upper = token.text.upper()
                if upper == "CASE":
                    case_depth += 1
                elif upper == "BEGIN":
                    depth += 1
                elif upper == "END":
                    if case_depth > 0:
                        case_depth -= 1
                    elif depth > 0:
                        depth -= 1
                    else:
                        end_token = token
                        break
        body = self.sql[body_start:end_token.position].strip()
        if declarations:
            body = f"{declarations}\n{body}"
        return ast.ExecuteBlockStatement(body, parameters, returns)

    def parse_execute_block_parameters(
        self,
    ) -> tuple[ast.FunctionParameterSpec, ...]:
        """Parse EXECUTE BLOCK parameter or RETURNS declarations."""

        self.expect_symbol(TokenKind.LPAREN)
        parameters: list[ast.FunctionParameterSpec] = []
        if not self.match_symbol(TokenKind.RPAREN):
            while True:
                name = self.expect_identifier("parameter name")
                type_name = None
                if self.peek().kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD):
                    parsed_type, raw_args = self.parse_type()
                    type_name = (
                        parsed_type
                        if raw_args is None
                        else f"{parsed_type}({raw_args})"
                    )
                default = None
                if self.match_operator("=") or self.match_keyword("DEFAULT"):
                    default = self.parse_expression()
                parameters.append(
                    ast.FunctionParameterSpec(name, type_name, default)
                )
                if not self.match_symbol(TokenKind.COMMA):
                    self.expect_symbol(TokenKind.RPAREN)
                    break
        return tuple(parameters)

    def parse_merge(self) -> ast.MergeStatement:
        """Parse a MERGE statement with ordered matched and not-matched actions."""

        self.dialect.require("merge", "MERGE")
        self.expect_keyword("MERGE")
        self.match_keyword("INTO")
        target = self.parse_table_source()
        if not isinstance(target, ast.TableSource):
            raise self.error("MERGE target must be a table")
        self.expect_keyword("USING")
        source = self.parse_table_source()
        self.expect_keyword("ON")
        on = self.parse_expression()
        clauses: list[ast.MergeClause] = []

        while self.match_keyword("WHEN"):
            if self.match_keyword("MATCHED"):
                kind = "MATCHED"
            else:
                self.expect_keyword("NOT")
                self.expect_keyword("MATCHED")
                kind = "NOT_MATCHED_TARGET"
                if self.match_keyword("BY"):
                    scope = self.expect_identifier("match scope").upper()
                    if scope == "SOURCE":
                        kind = "NOT_MATCHED_SOURCE"
                    elif scope != "TARGET":
                        raise self.error("Expected BY SOURCE or BY TARGET")
            condition = (
                self.parse_expression() if self.match_keyword("AND") else None
            )
            self.expect_keyword("THEN")
            if self.match_keyword("DO"):
                self.expect_keyword("NOTHING")
                clauses.append(ast.MergeClause(kind, condition, "NOTHING"))
            elif self.match_keyword("UPDATE"):
                if kind == "NOT_MATCHED_TARGET":
                    raise self.error(
                        "WHEN NOT MATCHED BY TARGET cannot UPDATE; use INSERT"
                    )
                self.expect_keyword("SET")
                assignments = self.parse_assignments()
                if self.match_word("DELETE"):
                    delete_condition = (
                        self.parse_expression()
                        if self.match_keyword("WHERE")
                        else None
                    )
                    clauses.append(
                        ast.MergeClause(
                            kind,
                            condition,
                            "UPDATE_DELETE",
                            assignments=assignments,
                            delete_condition=delete_condition,
                        )
                    )
                else:
                    clauses.append(
                        ast.MergeClause(
                            kind,
                            condition,
                            "UPDATE",
                            assignments=assignments,
                        )
                    )
            elif self.match_keyword("DELETE"):
                if kind == "NOT_MATCHED_TARGET":
                    raise self.error(
                        "WHEN NOT MATCHED BY TARGET cannot DELETE; use INSERT"
                    )
                delete_condition = (
                    self.parse_expression() if self.match_keyword("WHERE") else None
                )
                clauses.append(
                    ast.MergeClause(
                        kind,
                        condition,
                        "DELETE",
                        delete_condition=delete_condition,
                    )
                )
            elif self.match_keyword("INSERT"):
                if kind != "NOT_MATCHED_TARGET":
                    raise self.error(
                        "INSERT is only valid for WHEN NOT MATCHED BY TARGET"
                    )
                columns: tuple[str, ...] = ()
                if self.peek().kind is TokenKind.LPAREN:
                    columns = tuple(self.parse_column_list())
                self.expect_keyword("VALUES")
                self.expect_symbol(TokenKind.LPAREN)
                values = [self.parse_expression()]
                while self.match_symbol(TokenKind.COMMA):
                    values.append(self.parse_expression())
                self.expect_symbol(TokenKind.RPAREN)
                clauses.append(
                    ast.MergeClause(
                        kind,
                        condition,
                        "INSERT",
                        columns=columns,
                        values=tuple(values),
                    )
                )
            else:
                raise self.error(
                    "Expected UPDATE, DELETE, INSERT or DO NOTHING after THEN"
                )

        if not clauses:
            raise self.error("MERGE requires at least one WHEN clause")
        return ast.MergeStatement(target, source, on, tuple(clauses))

    def parse_recreate(self) -> ast.Statement:
        """Parse Firebird RECREATE PROCEDURE."""

        self.expect_keyword("RECREATE")
        if self.match_word("PROCEDURE"):
            return self.parse_create_procedure(True)
        if self.match_keyword("TRIGGER"):
            return self.parse_create_trigger(True)
        token = self.peek()
        raise self.error(f"Unsupported RECREATE target {token.text!r}")

    def parse_create(self) -> ast.Statement:
        """Parse CREATE TABLE and CREATE SCHEMA statements."""

        self.expect_keyword("CREATE")
        temporary = self.match_keyword("TEMP") or self.match_keyword("TEMPORARY")
        or_replace = False
        or_alter = False
        if self.match_keyword("OR"):
            if self.match_keyword("REPLACE"):
                or_replace = True
            elif self.match_keyword("ALTER"):
                or_replace = True
                or_alter = True
            else:
                raise self.error("Expected REPLACE or ALTER after OR")
        if self.match_keyword("SCHEMA"):
            if_not_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("NOT")
                self.expect_keyword("EXISTS")
                if_not_exists = True
            return ast.CreateSchemaStatement(self.expect_identifier("schema name"), if_not_exists)

        if self.match_keyword("SEQUENCE"):
            return self.parse_create_sequence()

        if self.match_word("GENERATOR"):
            if self.dialect.name != "firebird":
                raise self.error("GENERATOR is only supported by Firebird")
            return ast.CreateSequenceStatement(self.parse_qualified_name())

        if self.match_word("PROCEDURE"):
            return self.parse_create_procedure(or_replace)

        if self.match_keyword("FUNCTION"):
            return self.parse_create_function(or_replace, or_alter)

        if self.match_keyword("TRIGGER"):
            return self.parse_create_trigger(or_replace)

        if self.match_keyword("VIEW"):
            if_not_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("NOT")
                self.expect_keyword("EXISTS")
                if_not_exists = True
            source = self.parse_object_source()
            columns: list[str] = []
            if self.peek().kind is TokenKind.LPAREN:
                columns = self.parse_column_list()
            self.expect_keyword("AS")
            select = self.parse_select()
            return ast.CreateViewStatement(
                source, select, tuple(columns), or_replace, if_not_exists
            )

        unique_index = self.match_keyword("UNIQUE")
        if self.match_keyword("INDEX"):
            if_not_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("NOT")
                self.expect_keyword("EXISTS")
                if_not_exists = True
            name = self.expect_identifier("index name")
            self.expect_keyword("ON")
            source = self.parse_object_source()
            columns, expressions = self.parse_index_columns()
            include_columns: tuple[str, ...] = ()
            if self.match_word("INCLUDE"):
                include_columns = tuple(self.parse_column_list())
            return ast.CreateIndexStatement(
                name,
                source,
                tuple(columns),
                unique_index,
                if_not_exists,
                tuple(expressions),
                include_columns,
            )
        if unique_index:
            raise self.error("Expected INDEX after UNIQUE")

        if not self.match_keyword("TABLE"):
            token = self.peek()
            raise self.error(f"Unsupported CREATE target {token.text!r}")

        if or_replace and self.dialect.name in {"sqlserver", "sqlazure"}:
            raise errors.UnsupportedFeatureError(
                "CREATE OR REPLACE TABLE is not supported by SQL Server",
                provider=self.dialect.name,
                code=None,
            )

        if_not_exists = False
        if self.match_keyword("IF"):
            self.expect_keyword("NOT")
            self.expect_keyword("EXISTS")
            if_not_exists = True

        source = self.parse_object_source()
        temporary = temporary or source.name.startswith("#")
        if self.match_keyword("AS"):
            select = self.parse_select()
            if not isinstance(select, (ast.SelectStatement, ast.UnionStatement)):
                raise self.error("CREATE TABLE AS requires a SELECT query")
            return ast.CreateTableStatement(
                source,
                (),
                (),
                if_not_exists,
                temporary,
                as_select=select,
            )
        self.expect_symbol(TokenKind.LPAREN)

        columns: list[ast.ColumnSpec] = []
        primary_key: list[str] = []
        unique_constraints: list[ast.UniqueSpec] = []
        foreign_keys: list[ast.ForeignKeySpec] = []
        check_constraints: list[ast.CheckSpec] = []
        while True:
            if self.peek().kind is TokenKind.KEYWORD and self.peek().text.upper() in {
                "PRIMARY",
                "UNIQUE",
                "FOREIGN",
                "CHECK",
                "CONSTRAINT",
            }:
                self.parse_table_constraint(
                    primary_key, unique_constraints, foreign_keys, check_constraints
                )
            else:
                columns.append(self.parse_column_spec())
            if not self.match_symbol(TokenKind.COMMA):
                break
        self.expect_symbol(TokenKind.RPAREN)
        if self.match_keyword("AS"):
            select = self.parse_select()
            if not isinstance(select, (ast.SelectStatement, ast.UnionStatement)):
                raise self.error("CREATE TABLE AS requires a SELECT query")
            return ast.CreateTableStatement(
                source,
                tuple(columns),
                tuple(primary_key),
                if_not_exists,
                temporary,
                as_select=select,
            )
        partition_clause = None
        partition_names: tuple[str, ...] = ()
        partition_kind = None
        partition_column = None
        partition_function = None
        partitions: list[ast.PartitionSpec] = []
        partition_count = 0
        if self.match_keyword("PARTITION"):
            partition_start = self.peek().position
            self.expect_keyword("BY")
            partition_kind = self.expect_identifier("partition kind").upper()
            self.expect_symbol(TokenKind.LPAREN)
            first = self.expect_identifier("partition column")
            if self.match_symbol(TokenKind.LPAREN):
                partition_function = first.upper()
                partition_column = self.expect_identifier("partition column")
                self.expect_symbol(TokenKind.RPAREN)
            else:
                partition_column = first
            self.expect_symbol(TokenKind.RPAREN)
            if partition_kind == "HASH":
                if self.match_keyword("PARTITIONS"):
                    partition_count = self.parse_integer_literal()
                partitions = [
                    ast.PartitionSpec(f"p{index}", "HASH")
                    for index in range(partition_count)
                ]
            else:
                self.expect_symbol(TokenKind.LPAREN)
                while not self.match_symbol(TokenKind.RPAREN):
                    self.expect_keyword("PARTITION")
                    name = self.expect_identifier("partition name")
                    self.expect_keyword("VALUES")
                    bound = None
                    values: tuple[object, ...] = ()
                    if self.match_keyword("LESS"):
                        self.expect_keyword("THAN")
                        if not self.match_word("MAXVALUE"):
                            self.expect_symbol(TokenKind.LPAREN)
                            bound = self.parse_partition_literal()
                            self.expect_symbol(TokenKind.RPAREN)
                    elif self.match_keyword("IN"):
                        self.expect_symbol(TokenKind.LPAREN)
                        collected: list[object] = []
                        if not self.match_symbol(TokenKind.RPAREN):
                            collected.append(self.parse_partition_literal())
                            while self.match_symbol(TokenKind.COMMA):
                                collected.append(self.parse_partition_literal())
                            self.expect_symbol(TokenKind.RPAREN)
                        values = tuple(collected)
                    else:
                        raise self.error("Expected LESS THAN or IN in partition definition")
                    partitions.append(ast.PartitionSpec(name, partition_kind, bound, values))
                    if not self.match_symbol(TokenKind.COMMA):
                        self.expect_symbol(TokenKind.RPAREN)
                        break
            partition_clause = self.sql[partition_start:self.peek().position].strip()
            partition_names = tuple(partition.name for partition in partitions)
        return ast.CreateTableStatement(
            source,
            tuple(columns),
            tuple(primary_key),
            if_not_exists,
            temporary,
            tuple(unique_constraints),
            tuple(foreign_keys),
            tuple(check_constraints),
            None,
            partition_clause,
            partition_names,
            partition_kind,
            partition_column,
            tuple(partitions),
            partition_count,
            partition_function,
        )

    def parse_partition_literal(self) -> object:
        """Parse one RANGE/LIST partition bound value."""

        token = self.peek()
        if token.kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD) and token.text.upper() == "MAXVALUE":
            self.advance()
            return None
        expression = self.parse_expression()
        return expression.value if isinstance(expression, ast.Literal) else token.text

    def parse_table_constraint(
        self,
        primary_key: list[str],
        unique_constraints: list[ast.UniqueSpec],
        foreign_keys: list[ast.ForeignKeySpec],
        check_constraints: list[ast.CheckSpec],
    ) -> None:
        """Parse one table-level constraint."""

        name = None
        if self.match_keyword("CONSTRAINT"):
            name = self.expect_identifier("constraint name")
        if self.match_keyword("PRIMARY"):
            self.expect_keyword("KEY")
            primary_key.extend(self.parse_column_list())
        elif self.match_keyword("UNIQUE"):
            self.match_keyword("KEY") or self.match_keyword("INDEX")
            if self.peek().kind is TokenKind.IDENTIFIER and self.peek(1).kind is TokenKind.LPAREN:
                name = self.expect_identifier("constraint name")
            unique_constraints.append(ast.UniqueSpec(tuple(self.parse_column_list()), name))
        elif self.match_keyword("FOREIGN"):
            self.expect_keyword("KEY")
            columns = self.parse_column_list()
            self.expect_keyword("REFERENCES")
            referenced = self.parse_table_source()
            referenced_columns = self.parse_optional_column_list()
            on_delete, on_update = self.parse_reference_actions()
            foreign_keys.append(
                ast.ForeignKeySpec(
                    tuple(columns),
                    referenced,
                    tuple(referenced_columns),
                    on_delete,
                    on_update,
                    name,
                )
            )
        elif self.match_keyword("CHECK"):
            self.expect_symbol(TokenKind.LPAREN)
            expression = self.parse_expression()
            self.expect_symbol(TokenKind.RPAREN)
            check_constraints.append(ast.CheckSpec(expression, name))
        else:
            token = self.peek()
            raise self.error(f"Unsupported table constraint {token.text!r}")

    def parse_column_list(self) -> list[str]:
        """Parse a parenthesized column list."""

        self.expect_symbol(TokenKind.LPAREN)
        columns = [self.expect_identifier("column")]
        while self.match_symbol(TokenKind.COMMA):
            columns.append(self.expect_identifier("column"))
        self.expect_symbol(TokenKind.RPAREN)
        return columns

    def parse_index_columns(self) -> tuple[list[str], list[ast.Expr]]:
        """Parse plain columns and functional index expressions."""

        self.expect_symbol(TokenKind.LPAREN)
        columns: list[str] = []
        expressions: list[ast.Expr] = []
        while True:
            if self.match_symbol(TokenKind.LPAREN):
                expressions.append(self.parse_expression())
                self.expect_symbol(TokenKind.RPAREN)
            elif (
                self.peek().kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD)
                and self.peek(1).kind is TokenKind.LPAREN
            ):
                expressions.append(self.parse_expression())
            else:
                columns.append(self.expect_identifier("column"))
            if not self.match_symbol(TokenKind.COMMA):
                break
        self.expect_symbol(TokenKind.RPAREN)
        return columns, expressions

    def parse_optional_column_list(self) -> list[str]:
        """Parse a column list when the next token opens one."""

        if self.peek().kind is TokenKind.LPAREN:
            return self.parse_column_list()
        return []

    def parse_reference_actions(self) -> tuple[str, str]:
        """Parse ON DELETE and ON UPDATE actions of a foreign key."""

        on_delete = "NO ACTION"
        on_update = "NO ACTION"
        while self.match_keyword("ON"):
            if self.match_keyword("DELETE"):
                on_delete = self.parse_reference_action()
            elif self.match_keyword("UPDATE"):
                on_update = self.parse_reference_action()
            else:
                raise self.error("Expected DELETE or UPDATE after ON")
        return on_delete, on_update

    def parse_reference_action(self) -> str:
        """Parse one foreign key referential action."""

        if self.match_keyword("CASCADE"):
            return "CASCADE"
        if self.match_keyword("RESTRICT"):
            return "RESTRICT"
        if self.match_keyword("SET"):
            if self.match_keyword("NULL"):
                return "SET NULL"
            if self.match_keyword("DEFAULT"):
                return "SET DEFAULT"
            raise self.error("Expected NULL or DEFAULT after SET")
        if self.peek().kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER) and self.peek().text.upper() == "NO":
            self.advance()
            self.expect_keyword("ACTION")
            return "NO ACTION"
        raise self.error("Unsupported foreign key action")

    def consume_parenthesized(self) -> None:
        """Skip a balanced parenthesized token group."""

        self.expect_symbol(TokenKind.LPAREN)
        depth = 1
        while depth > 0:
            token = self.advance()
            if token.kind is TokenKind.EOF:
                raise self.error("Unterminated parenthesized clause")
            if token.kind is TokenKind.LPAREN:
                depth += 1
            elif token.kind is TokenKind.RPAREN:
                depth -= 1

    def parse_column_spec(self) -> ast.ColumnSpec:
        """Parse one column definition inside CREATE TABLE."""

        name = self.expect_identifier("column name")
        sql_type, raw_args = self.parse_type()
        serial_types = {
            "SERIAL": "INT",
            "BIGSERIAL": "BIGINT",
            "SMALLSERIAL": "SMALLINT",
        }
        serial_type = serial_types.get(sql_type.upper())
        nullable = True
        primary_key = False
        identity = serial_type is not None
        if serial_type is not None:
            sql_type = serial_type
        unique = False
        default = None
        references = None
        check = None
        constraint_name = None
        enum_values: tuple[str, ...] = ()
        computed = None

        while True:
            if self.match_keyword("CONSTRAINT"):
                constraint_name = self.expect_identifier("constraint name")
            elif self.match_keyword("NOT"):
                self.expect_keyword("NULL")
                nullable = False
            elif self.match_keyword("NULL"):
                nullable = True
            elif self.match_keyword("PRIMARY"):
                self.expect_keyword("KEY")
                primary_key = True
                nullable = False
                if self.dialect.name == "sqlite" and sql_type.upper() == "INTEGER":
                    identity = True
            elif self.match_keyword("IDENTITY"):
                identity = True
                if self.peek().kind is TokenKind.LPAREN:
                    self.consume_parenthesized()
            elif self.peek().kind is TokenKind.IDENTIFIER and self.peek().text.upper() in {"AUTOINCREMENT", "AUTO_INCREMENT"}:
                self.advance()
                identity = True
            elif self.match_keyword("AUTOINCREMENT") or self.match_keyword("AUTO_INCREMENT"):
                identity = True
            elif self.match_keyword("DEFAULT"):
                default = self.parse_unary()
            elif self.match_keyword("UNIQUE"):
                unique = True
                constraint_name = None
            elif self.match_keyword("REFERENCES"):
                referenced = self.parse_table_source()
                referenced_columns = self.parse_optional_column_list()
                on_delete, on_update = self.parse_reference_actions()
                references = ast.ForeignKeySpec(
                    (name,),
                    referenced,
                    tuple(referenced_columns),
                    on_delete,
                    on_update,
                    constraint_name,
                )
                constraint_name = None
            elif self.match_keyword("CHECK"):
                self.expect_symbol(TokenKind.LPAREN)
                check = self.parse_expression()
                self.expect_symbol(TokenKind.RPAREN)
                constraint_name = None
            elif self.match_keyword("COLLATE"):
                self.expect_identifier("collation")
            elif self.match_keyword("COMMENT"):
                self.advance()
            elif self.match_keyword("GENERATED"):
                self.match_keyword("ALWAYS")
                self.expect_keyword("AS")
                self.consume_parenthesized()
                computed = ""
            elif self.match_keyword("AS"):
                self.consume_parenthesized()
                computed = ""
            elif self.match_keyword("ON"):
                self.expect_keyword("UPDATE")
                self.parse_expression()
            else:
                break

        return ast.ColumnSpec(
            name=name,
            sql_type=sql_type,
            raw_args=raw_args,
            nullable=nullable,
            primary_key=primary_key,
            identity=identity,
            unique=unique,
            default=default,
            references=references,
            check=check,
            enum_values=enum_values,
            computed=computed,
        )

    def parse_type(self) -> tuple[str, str | None]:
        """Parse a SQL type name and its optional argument text."""

        token = self.peek()
        if token.kind not in (TokenKind.IDENTIFIER, TokenKind.KEYWORD):
            raise self.error("Expected a SQL type name")
        self.advance()
        parts = [str(token.value).upper()]
        while True:
            token = self.peek()
            if token.kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD) and token.text.upper() in _TYPE_JOINERS:
                parts.append(token.text.upper())
                self.advance()
                continue
            break
        raw_args = None
        if self.peek().kind is TokenKind.LPAREN:
            self.advance()
            args: list[str] = []
            while self.peek().kind is not TokenKind.RPAREN:
                token = self.advance()
                if token.kind is TokenKind.EOF:
                    raise self.error("Unterminated type arguments")
                args.append(token.text)
            self.expect_symbol(TokenKind.RPAREN)
            raw_args = "".join(args)
            stripped = raw_args.replace(" ", "")
            if (
                not stripped
                or stripped.startswith(",")
                or stripped.endswith(",")
                or ",," in stripped
            ):
                raise self.error("Invalid type arguments")
        if self.match_symbol(TokenKind.LBRACKET):
            self.expect_symbol(TokenKind.RBRACKET)
            parts[-1] += "[]"
        type_name = " ".join(parts)
        if type_name in {"SIGNED", "UNSIGNED"}:
            type_name = "BIGINT"
        return type_name, raw_args

    def parse_truncate(self) -> ast.TruncateTableStatement:
        """Parse a TRUNCATE TABLE statement."""

        self.expect_keyword("TRUNCATE")
        self.match_keyword("TABLE")
        return ast.TruncateTableStatement(self.parse_object_source())

    def parse_drop(self) -> ast.Statement:
        """Parse DROP TABLE."""

        self.expect_keyword("DROP")
        temporary = self.match_keyword("TEMP") or self.match_keyword("TEMPORARY")
        if self.match_keyword("SEQUENCE"):
            self.dialect.require("sequence", "DROP SEQUENCE")
            if_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("EXISTS")
                if_exists = True
            return ast.DropSequenceStatement(self.parse_qualified_name(), if_exists)
        if self.match_word("GENERATOR"):
            if self.dialect.name != "firebird":
                raise self.error("GENERATOR is only supported by Firebird")
            if_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("EXISTS")
                if_exists = True
            return ast.DropSequenceStatement(self.parse_qualified_name(), if_exists)
        if self.match_keyword("VIEW"):
            if_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("EXISTS")
                if_exists = True
            return ast.DropViewStatement(self.parse_object_source(), if_exists)
        if self.match_keyword("INDEX"):
            if_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("EXISTS")
                if_exists = True
            name = self.expect_identifier("index name")
            source = None
            if self.match_keyword("ON"):
                source = self.parse_object_source()
            return ast.DropIndexStatement(name, source, if_exists)
        if self.match_word("PROCEDURE"):
            if_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("EXISTS")
                if_exists = True
            return ast.DropProcedureStatement(
                self.parse_qualified_name(), if_exists
            )
        if self.match_keyword("FUNCTION"):
            if_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("EXISTS")
                if_exists = True
            name = self.parse_qualified_name()
            parameter_types: list[str] = []
            if self.match_symbol(TokenKind.LPAREN):
                if not self.match_symbol(TokenKind.RPAREN):
                    while True:
                        parsed_type, raw_args = self.parse_type()
                        parameter_types.append(parsed_type if raw_args is None else f"{parsed_type}({raw_args})")
                        if not self.match_symbol(TokenKind.COMMA):
                            break
                    self.expect_symbol(TokenKind.RPAREN)
            return ast.DropFunctionStatement(name, tuple(parameter_types), if_exists)
        if self.match_keyword("TRIGGER"):
            if_exists = False
            if self.match_keyword("IF"):
                self.expect_keyword("EXISTS")
                if_exists = True
            name = self.parse_qualified_name()
            source = None
            if self.match_keyword("ON"):
                source = self.parse_object_source()
            return ast.DropTriggerStatement(name, source, if_exists)
        if not self.match_keyword("TABLE"):
            token = self.peek()
            raise self.error(f"Unsupported DROP target {token.text!r}")
        if_exists = False
        if self.match_keyword("IF"):
            self.expect_keyword("EXISTS")
            if_exists = True
        source = self.parse_table_source()
        temporary = temporary or source.name.startswith("#")
        return ast.DropTableStatement(source, if_exists, temporary)

    def parse_pragma(self) -> ast.PragmaStatement:
        """Parse a PRAGMA command, including SQLite table_info introspection."""

        self.advance()
        name = self.expect_identifier("pragma name")
        schema = None
        if self.match_symbol(TokenKind.DOT):
            schema = name
            name = self.expect_identifier("pragma name")
        value = None
        argument = None
        if self.match_operator("="):
            value = self.peek().text
            self.advance()
        elif self.peek().kind is TokenKind.LPAREN:
            self.advance()
            if self.peek().kind is not TokenKind.RPAREN:
                argument = str(self.peek().value)
                self.advance()
            while self.peek().kind is not TokenKind.RPAREN:
                self.advance()
            self.expect_symbol(TokenKind.RPAREN)
        return ast.PragmaStatement(name, value, schema, argument)

    def parse_set(self) -> ast.Statement:
        """Parse the Firebird ``SET GENERATOR`` alias."""

        self.expect_keyword("SET")
        if self.dialect.name != "firebird" or not self.match_word("GENERATOR"):
            raise self.error("SET GENERATOR is only supported by Firebird")
        name = self.parse_qualified_name()
        self.expect_keyword("TO")
        value = self.parse_integer_literal()
        return ast.AlterSequenceStatement(name, value, None, True)

    def parse_transaction(self) -> ast.TransactionStatement:
        """Parse a transaction-control command."""

        token = self.advance()
        keyword = str(token.value).upper()
        if keyword == "BEGIN":
            self.match_keyword("TRANSACTION") or self.match_keyword("WORK")
            return ast.TransactionStatement("begin")
        if keyword == "START":
            self.expect_keyword("TRANSACTION")
            return ast.TransactionStatement("begin")
        if keyword == "COMMIT":
            self.match_keyword("WORK") or self.match_keyword("TRANSACTION")
            return ast.TransactionStatement("commit")
        if keyword == "SAVEPOINT":
            return ast.TransactionStatement("savepoint", self.expect_identifier("savepoint name"))
        if keyword == "RELEASE":
            self.match_keyword("SAVEPOINT")
            return ast.TransactionStatement("release", self.expect_identifier("savepoint name"))
        if keyword == "ROLLBACK":
            self.match_keyword("WORK") or self.match_keyword("TRANSACTION")
            if self.match_keyword("TO"):
                self.match_keyword("SAVEPOINT")
                return ast.TransactionStatement(
                    "rollback_to", self.expect_identifier("savepoint name")
                )
            return ast.TransactionStatement("rollback")
        raise self.error(f"Unsupported transaction command {keyword}")

    # --- expressions -----------------------------------------------------

    def parse_expression(self) -> ast.Expr:
        """Parse a full expression."""

        return self.parse_or()

    def parse_or(self) -> ast.Expr:
        """Parse OR-separated expressions."""

        left = self.parse_and()
        while self.match_keyword("OR"):
            left = ast.BinaryOp("OR", left, self.parse_and())
        return left

    def parse_and(self) -> ast.Expr:
        """Parse AND-separated expressions."""

        left = self.parse_not()
        while self.match_keyword("AND"):
            left = ast.BinaryOp("AND", left, self.parse_not())
        return left

    def parse_not(self) -> ast.Expr:
        """Parse a NOT expression."""

        if self.match_keyword("NOT"):
            return ast.UnaryOp("NOT", self.parse_not())
        return self.parse_comparison()

    def parse_comparison(self) -> ast.Expr:
        """Parse comparison, IN, LIKE, BETWEEN and IS predicates."""

        left = self.parse_additive()

        negated = False
        if (
            self.peek().kind is TokenKind.KEYWORD
            and self.peek().text.upper() == "NOT"
            and self.peek(1).kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
        ):
            following = self.peek(1).text.upper()
            if following in {"IN", "LIKE", "ILIKE", "BETWEEN"}:
                self.advance()
                negated = True

        if self.match_keyword("IS"):
            is_not = self.match_keyword("NOT")
            self.expect_keyword("NULL")
            return ast.IsNull(left, is_not)
        if self.match_keyword("IN"):
            self.expect_symbol(TokenKind.LPAREN)
            if self.peek().is_keyword("SELECT") or self.peek().is_keyword("WITH"):
                select = self.parse_select()
                if not isinstance(select, (ast.SelectStatement, ast.UnionStatement)):
                    raise self.error("IN requires a SELECT subquery")
                self.expect_symbol(TokenKind.RPAREN)
                return ast.InSubquery(left, select, negated)
            items = [self.parse_expression()]
            while self.match_symbol(TokenKind.COMMA):
                items.append(self.parse_expression())
            self.expect_symbol(TokenKind.RPAREN)
            return ast.InList(left, tuple(items), negated)
        if self.match_word("SOUNDS"):
            if self.dialect.name not in {"mysql", "mariadb"}:
                raise self.error(
                    "SOUNDS LIKE is only supported by MySQL/MariaDB"
                )
            self.expect_keyword("LIKE")
            right = self.parse_additive()
            return ast.BinaryOp(
                "=",
                ast.FunctionCall("SOUNDEX", (left,)),
                ast.FunctionCall("SOUNDEX", (right,)),
            )
        if (
            self.peek().kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
            and self.peek().text.upper() in {"LIKE", "ILIKE"}
        ):
            like_name = self.advance().text.upper()
            if like_name == "ILIKE" and self.dialect.name not in {
                "postgresql",
                "auto",
            }:
                raise self.error("ILIKE is only supported by PostgreSQL")
            pattern = self.parse_additive()
            escape = None
            if self.match_keyword("ESCAPE"):
                escape = self.parse_additive()
            return ast.Like(
                left,
                pattern,
                escape,
                negated,
                True if like_name == "ILIKE" else None,
            )
        if self.match_word("MEMBER"):
            if self.dialect.name not in {"mysql", "auto"} or (
                self.dialect.name == "mysql"
                and self.dialect.version_tuple < (8, 0)
            ):
                raise errors.UnsupportedFeatureError(
                    "MEMBER OF is not supported in this MySQL version",
                    provider=self.dialect.name,
                    code=None,
                )
            self.expect_keyword("OF")
            self.expect_symbol(TokenKind.LPAREN)
            array = self.parse_expression()
            self.expect_symbol(TokenKind.RPAREN)
            return ast.MemberOf(left, array)
        if self.match_keyword("BETWEEN"):
            low = self.parse_additive()
            self.expect_keyword("AND")
            high = self.parse_additive()
            return ast.Between(left, low, high, negated)

        token = self.peek()
        if token.kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER) and token.text.upper() in {"REGEXP", "RLIKE"}:
            self.advance()
            return ast.BinaryOp("REGEXP", left, self.parse_additive())
        if self.match_keyword("AGAINST"):
            self.expect_symbol(TokenKind.LPAREN)
            pattern = self.parse_expression()
            self.expect_symbol(TokenKind.RPAREN)
            return ast.BinaryOp("MATCH_AGAINST", left, pattern)

        operator = self.match_operator("=", "<>", "!=", "<", "<=", ">", ">=", "<=>")
        if operator is not None:
            quantifier = None
            if (
                self.peek().kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
                and self.peek().text.upper() in {"ANY", "SOME", "ALL"}
                and self.peek(1).kind is TokenKind.LPAREN
            ):
                saved = self.index
                quantifier = self.advance().text.upper()
                self.expect_symbol(TokenKind.LPAREN)
                extra_parentheses = 0
                while self.peek().kind is TokenKind.LPAREN:
                    self.advance()
                    extra_parentheses += 1
                if self.peek().is_keyword("SELECT") or self.peek().is_keyword("WITH"):
                    select = self.parse_select()
                    for _ in range(extra_parentheses):
                        self.expect_symbol(TokenKind.RPAREN)
                    self.expect_symbol(TokenKind.RPAREN)
                    return ast.AnyAllSubquery(
                        left,
                        operator,
                        select,
                        "ANY" if quantifier == "SOME" else quantifier,
                    )
                self.index = saved
            right = self.parse_additive()
            if (
                isinstance(right, ast.FunctionCall)
                and right.name.upper() in {"ANY", "ALL"}
                and len(right.args) == 1
                and isinstance(right.args[0], ast.ArrayLiteral)
            ):
                if operator in {"=", "<>", "!="}:
                    return ast.InList(
                        left,
                        right.args[0].items,
                        operator != "=",
                    )
            return ast.BinaryOp(operator, left, right)
        return left

    def parse_additive(self) -> ast.Expr:
        """Parse addition, subtraction, concatenation and JSON access."""

        left = self.parse_multiplicative()
        while True:
            operator = self.match_operator("+", "-", "||", "->", "->>")
            if operator is None:
                break
            left = ast.BinaryOp(operator, left, self.parse_multiplicative())
        return left

    def parse_multiplicative(self) -> ast.Expr:
        """Parse multiplication, division and modulo."""

        left = self.parse_unary()
        while True:
            operator = self.match_operator("*", "/", "%")
            if operator is None:
                break
            left = ast.BinaryOp(operator, left, self.parse_unary())
        return left

    def parse_unary(self) -> ast.Expr:
        """Parse unary plus, minus and MySQL BINARY coercion."""

        if (
            self.dialect.name in {"mysql", "mariadb"}
            and self.match_word("BINARY")
        ):
            return ast.Cast(
                self.parse_unary(),
                "BINARY",
                None,
                False,
                "BINARY",
            )
        operator = self.match_operator("-", "+")
        if operator is not None:
            return ast.UnaryOp(operator, self.parse_unary())
        expression = self.parse_primary()
        while self.match_operator("::") is not None:
            type_name, raw_args = self.parse_type()
            expression = ast.Cast(expression, type_name, raw_args, False)
        return expression

    def parse_primary(self) -> ast.Expr:
        """Parse a literal, column reference, function call or CASE."""

        token = self.peek()

        if token.kind is TokenKind.NUMBER:
            self.advance()
            return ast.Literal(token.value)
        if token.kind is TokenKind.STRING:
            self.advance()
            return ast.Literal(token.value)
        if token.kind is TokenKind.PARAMETER:
            self.advance()
            return ast.ParameterRef(token.value, isinstance(token.value, int))  # type: ignore[arg-type]
        if token.kind is TokenKind.KEYWORD and token.text.upper() == "NULL":
            self.advance()
            return ast.Literal(None)
        if token.kind is TokenKind.KEYWORD and token.text.upper() == "TRUE":
            self.advance()
            return ast.Literal(True)
        if token.kind is TokenKind.KEYWORD and token.text.upper() == "FALSE":
            self.advance()
            return ast.Literal(False)
        if token.kind is TokenKind.KEYWORD and token.text.upper() == "DEFAULT":
            self.advance()
            if self.match_symbol(TokenKind.LPAREN):
                column = self.expect_identifier("column")
                self.expect_symbol(TokenKind.RPAREN)
                return ast.FunctionCall("DEFAULT", (ast.ColumnRef(column),))
            return ast.DefaultValue()
        if (
            token.kind is TokenKind.KEYWORD
            and token.text.upper() in {"NEXT", "PREVIOUS"}
            and self.peek(1).is_keyword("VALUE")
            and self.peek(2).is_keyword("FOR")
        ):
            operation = token.text.upper()
            self.advance()
            self.advance()
            self.advance()
            return ast.NextValue(self.parse_qualified_name(), operation)
        if token.kind is TokenKind.KEYWORD and token.text.upper() == "CASE":
            return self.parse_case()
        if token.kind is TokenKind.KEYWORD and token.text.upper() in {"CAST", "TRY_CAST"}:
            return self.parse_cast()
        if (
            token.kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
            and str(token.value).upper() in {"CONVERT", "TRY_CONVERT"}
        ):
            return self.parse_convert(str(token.value).upper() == "TRY_CONVERT")
        if (
            token.kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
            and str(token.value).upper() in {"PARSE", "TRY_PARSE"}
        ):
            return self.parse_parse()
        if (
            token.kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
            and str(token.value).upper() == "EXTRACT"
        ):
            self.advance()
            self.expect_symbol(TokenKind.LPAREN)
            unit = self.expect_identifier("date part").upper()
            self.expect_keyword("FROM")
            argument = self.parse_expression()
            self.expect_symbol(TokenKind.RPAREN)
            return ast.FunctionCall(unit, (argument,))
        if (
            token.kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
            and str(token.value).upper() in {"DATE", "TIME", "TIMESTAMP"}
            and self.peek(1).kind is TokenKind.STRING
        ):
            self.advance()
            literal = self.peek()
            self.advance()
            return ast.Literal(literal.value)
        if (
            token.kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
            and str(token.value).upper() == "ARRAY"
            and self.peek(1).kind is TokenKind.LBRACKET
        ):
            self.advance()
            self.expect_symbol(TokenKind.LBRACKET)
            return ast.ArrayLiteral(tuple(self.parse_array_items()))
        if (
            token.kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
            and str(token.value).upper() == "INTERVAL"
        ):
            self.advance()
            amount = self.parse_expression()
            unit = ""
            following = self.peek()
            if following.kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER):
                unit = self.expect_identifier("interval unit").upper()
            return ast.Interval(amount, unit)

        if token.kind is TokenKind.KEYWORD and token.text.upper() == "EXISTS":
            self.advance()
            self.expect_symbol(TokenKind.LPAREN)
            select = self.parse_select()
            if not isinstance(select, (ast.SelectStatement, ast.UnionStatement)):
                raise self.error("EXISTS requires a SELECT subquery")
            self.expect_symbol(TokenKind.RPAREN)
            return ast.ExistsExpr(select)
        if token.kind is TokenKind.LPAREN:
            self.advance()
            if self.peek().is_keyword("SELECT") or self.peek().is_keyword("WITH"):
                select = self.parse_select()
                if not isinstance(select, (ast.SelectStatement, ast.UnionStatement)):
                    raise self.error("A subquery requires a SELECT query")
                self.expect_symbol(TokenKind.RPAREN)
                return ast.SubqueryExpr(select)
            expression = self.parse_expression()
            self.expect_symbol(TokenKind.RPAREN)
            return expression

        if (
            token.kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD)
            and str(token.value).upper() == "MATCH"
            and self.peek(1).kind is TokenKind.LPAREN
        ):
            self.advance()
            self.expect_symbol(TokenKind.LPAREN)
            columns = [self.parse_expression()]
            while self.match_symbol(TokenKind.COMMA):
                columns.append(self.parse_expression())
            self.expect_symbol(TokenKind.RPAREN)
            if not self.match_word("AGAINST"):
                raise self.error("Expected AGAINST after MATCH columns")
            self.expect_symbol(TokenKind.LPAREN)
            query = self.parse_additive()
            boolean_mode = False
            if self.match_word("IN"):
                mode = self.expect_identifier("full-text mode").upper()
                if mode == "BOOLEAN":
                    boolean_mode = True
                    self.match_word("MODE")
                elif mode == "NATURAL":
                    self.match_word("LANGUAGE")
                    self.match_word("MODE")
            self.expect_symbol(TokenKind.RPAREN)
            return ast.MatchAgainst(tuple(columns), query, boolean_mode)

        if token.kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD):
            name = str(token.value)
            self.advance()
            parts = [name]
            while self.match_symbol(TokenKind.DOT):
                parts.append(self.expect_identifier("column name"))
            if self.peek().kind is TokenKind.LPAREN:
                return self.parse_function(".".join(parts))
            if (
                len(parts) == 1
                and name.upper() == "CURRENT"
                and self.dialect.name in {"db2", "firebird"}
                and self.peek().kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
                and self.peek().text.upper() in {"DATE", "TIME", "TIMESTAMP"}
            ):
                kind = self.advance().text.upper()
                return ast.FunctionCall(f"CURRENT_{kind}")
            if (
                len(parts) == 1
                and name.upper() == "SYSDATE"
                and self.dialect.name in {"oracle", "auto"}
            ):
                return ast.FunctionCall("SYSDATE")
            if (
                len(parts) == 1
                and name.upper() == "CURDATE"
                and self.dialect.name == "db2"
            ):
                return ast.FunctionCall("CURDATE")
            if len(parts) == 1 and name.upper() in {
                "CURRENT_DATE",
                "CURRENT_TIME",
                "CURRENT_TIMESTAMP",
                "LOCALTIME",
                "LOCALTIMESTAMP",
                "CURRENT_USER",
                "SESSION_USER",
                "SYSTEM_USER",
            }:
                return ast.FunctionCall(name.upper())
            if len(parts) == 1:
                return ast.ColumnRef(parts[0])
            return ast.ColumnRef(parts[-1], parts[-2])

        raise self.error(f"Unexpected token {token.text!r} in expression")

    def parse_array_items(self) -> list[ast.Expr]:
        """Parse array items until the matching ``]``, including nested arrays."""

        items: list[ast.Expr] = []
        if self.match_symbol(TokenKind.RBRACKET):
            return items
        while True:
            if self.match_symbol(TokenKind.LBRACKET):
                items.append(ast.ArrayLiteral(tuple(self.parse_array_items())))
            else:
                items.append(self.parse_expression())
            if self.match_symbol(TokenKind.COMMA):
                continue
            self.expect_symbol(TokenKind.RBRACKET)
            break
        return items

    def parse_function(self, name: str) -> ast.Expr:
        """Parse a function call after its name has been consumed."""

        upper_name = name.upper()
        if upper_name == "JSON_VALUE":
            self.expect_symbol(TokenKind.LPAREN)
            value = self.parse_expression()
            self.expect_symbol(TokenKind.COMMA)
            path = self.parse_expression()
            args = [value, path]
            if self.match_word("RETURNING"):
                token = self.peek()
                self.advance()
                args.append(ast.Literal(str(token.value).upper()))
            self.expect_symbol(TokenKind.RPAREN)
            return ast.FunctionCall(upper_name, tuple(args))
        if upper_name == "GROUP_CONCAT":
            self.expect_symbol(TokenKind.LPAREN)
            distinct = self.match_keyword("DISTINCT")
            if not distinct:
                self.match_keyword("ALL")
            args = [self.parse_expression()]
            while self.match_symbol(TokenKind.COMMA):
                args.append(self.parse_expression())
            order_items = self.parse_order_by()
            separator = None
            if self.match_word("SEPARATOR"):
                separator = self.parse_expression()
            self.expect_symbol(TokenKind.RPAREN)
            if separator is not None:
                args.append(separator)
            return ast.FunctionCall(
                upper_name,
                tuple(args),
                distinct,
                None,
                tuple(order_items),
            )
        if self.dialect.name == "firebird" and upper_name == "SUBSTRING":
            self.expect_symbol(TokenKind.LPAREN)
            value = self.parse_expression()
            if self.match_symbol(TokenKind.COMMA):
                start = self.parse_expression()
                length = self.parse_expression() if self.match_symbol(TokenKind.COMMA) else None
                self.expect_symbol(TokenKind.RPAREN)
                args = [value, start] + ([length] if length is not None else [])
                return ast.FunctionCall(upper_name, tuple(args))
            self.expect_keyword("FROM")
            start = self.parse_expression()
            length = self.parse_expression() if self.match_keyword("FOR") else None
            self.expect_symbol(TokenKind.RPAREN)
            args = [value, start] + ([length] if length is not None else [])
            return ast.FunctionCall(upper_name, tuple(args))
        if self.dialect.name == "firebird" and upper_name == "OVERLAY":
            self.expect_symbol(TokenKind.LPAREN)
            value = self.parse_expression()
            if not self.match_word("PLACING"):
                raise self.error("Expected PLACING")
            replacement = self.parse_expression()
            self.expect_keyword("FROM")
            start = self.parse_expression()
            length = self.parse_expression() if self.match_keyword("FOR") else None
            self.expect_symbol(TokenKind.RPAREN)
            args = [value, replacement, start] + (
                [length] if length is not None else []
            )
            return ast.FunctionCall(upper_name, tuple(args))
        if self.dialect.name in {"firebird", "auto"} and upper_name == "DATEADD":
            saved = self.index
            try:
                self.expect_symbol(TokenKind.LPAREN)
                amount = self.parse_expression()
                unit = self.expect_identifier("date unit").upper()
                self.expect_keyword("TO")
                target = self.parse_expression()
                self.expect_symbol(TokenKind.RPAREN)
                return ast.FunctionCall(
                    upper_name, (ast.Literal(unit), amount, target)
                )
            except ParseError:
                self.index = saved
        if (
            self.dialect.name in {"firebird", "auto"}
            and upper_name in {"CRYPT_HASH", "HASH"}
        ):
            self.expect_symbol(TokenKind.LPAREN)
            value = self.parse_expression()
            algorithm = None
            if self.match_word("USING"):
                algorithm = self.expect_identifier("hash algorithm").upper()
            self.expect_symbol(TokenKind.RPAREN)
            args = [value] + ([ast.Literal(algorithm)] if algorithm else [])
            return ast.FunctionCall(upper_name, tuple(args))
        if upper_name == "FOUND_ROWS" and self.dialect.name not in {
            "mysql",
            "mariadb",
            "auto",
            "sqlserver",
            "sqlazure",
        }:
            raise self.error("FOUND_ROWS is not supported by this dialect")
        if upper_name == "ROW_COUNT" and self.dialect.name not in {
            "mysql",
            "mariadb",
            "postgresql",
            "oracle",
            "db2",
            "sqlserver",
            "sqlazure",
        }:
            raise self.error("ROW_COUNT is not supported by this dialect")
        if (
            upper_name in {"GROUPING", "GROUPING_ID"}
            and self.dialect.name == "mysql"
            and self.dialect.version_tuple < (8, 0)
        ):
            raise errors.UnsupportedFeatureError(
                f"{upper_name} is not supported in this MySQL version",
                provider=self.dialect.name,
                code=None,
            )
        self.expect_symbol(TokenKind.LPAREN)
        distinct = self.match_keyword("DISTINCT")
        if not distinct:
            self.match_keyword("ALL")
        if self.peek().kind is TokenKind.OPERATOR and self.peek().text == "*":
            self.advance()
            self.expect_symbol(TokenKind.RPAREN)
            filter_expr = self.parse_aggregate_filter()
            within_order_by = self.parse_within_group()
            if self.match_keyword("OVER"):
                self.dialect.require("window", "Window functions")
                spec = self.parse_window_spec()
                return ast.WindowFunctionCall(name.upper(), (ast.Star(),), spec, distinct)
            return ast.FunctionCall(
                name.upper(),
                (ast.Star(),),
                distinct,
                filter_expr,
                within_order_by,
            )
        args: list[ast.Expr] = []
        if self.peek().kind is not TokenKind.RPAREN:
            args.append(self.parse_expression())
            while self.match_symbol(TokenKind.COMMA):
                args.append(self.parse_expression())
        self.expect_symbol(TokenKind.RPAREN)
        filter_expr = self.parse_aggregate_filter()
        within_order_by = self.parse_within_group()
        if self.match_keyword("OVER"):
            self.dialect.require("window", "Window functions")
            spec = self.parse_window_spec()
            return ast.WindowFunctionCall(name.upper(), tuple(args), spec, distinct)
        return ast.FunctionCall(
            name.upper(), tuple(args), distinct, filter_expr, within_order_by
        )

    def parse_within_group(self) -> tuple[ast.OrderByItem, ...]:
        """Parse an optional WITHIN GROUP (ORDER BY ...) clause."""

        if not self.match_word("WITHIN"):
            return ()
        self.expect_keyword("GROUP")
        self.expect_symbol(TokenKind.LPAREN)
        order_by = self.parse_order_by()
        self.expect_symbol(TokenKind.RPAREN)
        return tuple(order_by)

    def parse_aggregate_filter(self) -> ast.Expr | None:
        """Parse an optional aggregate FILTER (WHERE ...) clause."""

        if not self.match_word("FILTER"):
            return None
        self.expect_symbol(TokenKind.LPAREN)
        self.expect_keyword("WHERE")
        condition = self.parse_expression()
        self.expect_symbol(TokenKind.RPAREN)
        return condition

    def parse_window_spec(self) -> ast.WindowSpec:
        """Parse the OVER (PARTITION BY ... ORDER BY ...) clause."""

        self.expect_symbol(TokenKind.LPAREN)
        partition_by: list[ast.Expr] = []
        order_by: list[ast.OrderByItem] = []
        frame = None
        if self.match_keyword("PARTITION"):
            self.expect_keyword("BY")
            partition_by.append(self.parse_expression())
            while self.match_symbol(TokenKind.COMMA):
                partition_by.append(self.parse_expression())
        if self.peek().is_keyword("ORDER"):
            order_by.extend(self.parse_order_by())
        if (
            self.peek().kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
            and self.peek().text.upper() in {"ROWS", "RANGE", "GROUPS"}
        ):
            frame_tokens = [self.advance().text]
            depth = 0
            while not (self.peek().kind is TokenKind.RPAREN and depth == 0):
                token = self.advance()
                if token.kind is TokenKind.EOF:
                    raise self.error("Unterminated window frame")
                if token.kind is TokenKind.LPAREN:
                    depth += 1
                elif token.kind is TokenKind.RPAREN:
                    depth -= 1
                frame_tokens.append(token.text)
            frame = " ".join(frame_tokens)
        self.expect_symbol(TokenKind.RPAREN)
        return ast.WindowSpec(tuple(partition_by), tuple(order_by), frame)

    def parse_case(self) -> ast.Expr:
        """Parse a simple or searched CASE expression."""

        self.expect_keyword("CASE")
        operand = None
        if not self.peek().is_keyword("WHEN"):
            operand = self.parse_expression()
        branches: list[tuple[ast.Expr, ast.Expr]] = []
        while self.match_keyword("WHEN"):
            condition = self.parse_expression()
            self.expect_keyword("THEN")
            value = self.parse_expression()
            branches.append((condition, value))
        default = None
        if self.match_keyword("ELSE"):
            default = self.parse_expression()
        self.expect_keyword("END")
        if not branches:
            raise self.error("CASE requires at least one WHEN clause")
        return ast.Case(operand, tuple(branches), default)

    def parse_cast(self) -> ast.Expr:
        """Parse CAST and TRY_CAST expressions."""

        token = self.advance()
        source = str(token.value).upper()
        safe = source == "TRY_CAST"
        self.expect_symbol(TokenKind.LPAREN)
        operand = self.parse_expression()
        self.expect_keyword("AS")
        type_name, raw_args = self.parse_type()
        is_array = False
        if self.dialect.name in {"mysql", "mariadb"} and self.match_word("ARRAY"):
            is_array = True
        self.expect_symbol(TokenKind.RPAREN)
        return ast.Cast(
            operand,
            type_name,
            raw_args,
            safe,
            source,
            is_array=is_array,
        )

    def parse_convert(self, safe: bool = False) -> ast.Expr:
        """Parse a CONVERT or TRY_CONVERT expression using the comma-separated form."""

        token = self.advance()
        source = str(token.value).upper()
        self.expect_symbol(TokenKind.LPAREN)
        if (
            self.dialect.name == "oracle"
            and not (
                self.peek().kind in (TokenKind.KEYWORD, TokenKind.IDENTIFIER)
                and self.peek().text.upper() in _CONVERT_TYPE_NAMES
            )
        ):
            value = self.parse_expression()
            self.expect_symbol(TokenKind.COMMA)
            self.parse_expression()
            if self.match_symbol(TokenKind.COMMA):
                self.parse_expression()
            self.expect_symbol(TokenKind.RPAREN)
            return value
        if self.dialect.name in {"mysql", "mariadb"} and source == "CONVERT":
            saved = self.index
            try:
                operand = self.parse_expression()
                self.expect_symbol(TokenKind.COMMA)
                type_name, raw_args = self.parse_type()
                self.expect_symbol(TokenKind.RPAREN)
                return ast.Cast(operand, type_name, raw_args, safe, source)
            except ParseError:
                self.index = saved
        type_name, raw_args = self.parse_type()
        self.expect_symbol(TokenKind.COMMA)
        operand = self.parse_expression()
        if self.match_symbol(TokenKind.COMMA):
            self.parse_expression()
        self.expect_symbol(TokenKind.RPAREN)
        return ast.Cast(operand, type_name, raw_args, safe, source)

    def parse_parse(self) -> ast.Expr:
        """Parse a SQL Server PARSE or TRY_PARSE expression."""

        token = self.advance()
        source = str(token.value).upper()
        safe = source == "TRY_PARSE"
        self.expect_symbol(TokenKind.LPAREN)
        operand = self.parse_expression()
        self.expect_keyword("AS")
        type_name, raw_args = self.parse_type()
        if self.match_keyword("USING"):
            self.parse_expression()
        self.expect_symbol(TokenKind.RPAREN)
        return ast.Cast(operand, type_name, raw_args, safe, source)

    # --- sequences and ALTER --------------------------------------------

    def parse_qualified_name(self) -> str:
        """Parse a possibly schema-qualified object name without an alias."""

        first = self.expect_identifier("object name")
        if self.match_symbol(TokenKind.DOT):
            second = self.expect_identifier("object name")
            return f"{first}.{second}"
        return first

    def parse_object_source(self) -> ast.TableSource:
        """Parse an object name without consuming a trailing alias."""

        name = self.parse_qualified_name()
        if "." in name:
            schema, table = name.rsplit(".", 1)
            return ast.TableSource(table, schema)
        return ast.TableSource(name)

    def parse_integer_literal(self) -> int:
        """Parse a signed integer literal used by sequence clauses."""

        sign = -1 if self.match_operator("-") else 1
        self.match_operator("+")
        token = self.peek()
        if token.kind is not TokenKind.NUMBER or not isinstance(token.value, int):
            raise self.error("Expected an integer literal")
        self.advance()
        return sign * token.value

    def parse_sequence_ownership(self) -> str:
        """Parse PostgreSQL ``OWNED BY`` and reject it elsewhere."""

        if self.dialect.name != "postgresql":
            raise errors.UnsupportedFeatureError(
                "OWNED BY is not supported by this dialect",
                provider=self.dialect.name,
                code=None,
            )
        self.match_word("BY")
        if self.match_word("NONE"):
            return ""
        parts = [self.expect_identifier("sequence owner")]
        while self.match_symbol(TokenKind.DOT):
            parts.append(self.expect_identifier("sequence owner"))
        return ".".join(parts)

    def parse_create_sequence(self) -> ast.CreateSequenceStatement:
        """Parse a CREATE SEQUENCE statement."""

        self.dialect.require("sequence", "CREATE SEQUENCE")
        if_not_exists = False
        if self.match_keyword("IF"):
            self.expect_keyword("NOT")
            self.expect_keyword("EXISTS")
            if_not_exists = True
        name = self.parse_qualified_name()
        start = 1
        increment = 1
        owned_by = None
        while True:
            if self.match_keyword("START"):
                self.match_keyword("WITH")
                start = self.parse_integer_literal()
            elif self.match_keyword("INCREMENT"):
                self.match_keyword("BY")
                increment = self.parse_integer_literal()
            elif self.match_keyword("MINVALUE") or self.match_keyword("MAXVALUE"):
                self.parse_integer_literal()
            elif self.match_keyword("CACHE"):
                self.parse_integer_literal()
            elif self.match_keyword("CYCLE"):
                pass
            elif self.match_keyword("NO"):
                if not (self.match_keyword("CYCLE") or self.match_keyword("MINVALUE") or self.match_keyword("MAXVALUE") or self.match_keyword("CACHE")):
                    raise self.error("Expected CYCLE, MINVALUE, MAXVALUE or CACHE after NO")
            elif self.match_word("OWNED"):
                if self.dialect.name != "postgresql":
                    raise errors.UnsupportedFeatureError(
                        "OWNED BY is not supported by this dialect",
                        provider=self.dialect.name,
                        code=None,
                    )
                self.match_word("BY")
                if self.match_word("NONE"):
                    owned_by = None
                else:
                    parts = [self.expect_identifier("sequence owner")]
                    while self.match_symbol(TokenKind.DOT):
                        parts.append(self.expect_identifier("sequence owner"))
                    owned_by = ".".join(parts)
            else:
                break
        return ast.CreateSequenceStatement(
            name, start, increment, if_not_exists, owned_by
        )

    def parse_create_trigger(
        self, or_replace: bool = False
    ) -> ast.CreateTriggerStatement:
        """Parse a row-level CREATE TRIGGER statement."""

        if_not_exists = False
        if self.match_keyword("IF"):
            self.expect_keyword("NOT")
            self.expect_keyword("EXISTS")
            if_not_exists = True
        name = self.parse_qualified_name()
        timing = None
        if self.match_keyword("BEFORE"):
            timing = "BEFORE"
        elif self.match_keyword("AFTER"):
            timing = "AFTER"
        elif self.match_keyword("INSTEAD"):
            self.expect_keyword("OF")
            timing = "INSTEAD OF"
        if timing is None:
            raise self.error("A trigger requires BEFORE, AFTER or INSTEAD OF")
        event = None
        if self.match_keyword("INSERT"):
            event = "INSERT"
        elif self.match_keyword("UPDATE"):
            event = "UPDATE"
        elif self.match_keyword("DELETE"):
            event = "DELETE"
        if event is None:
            raise self.error("A trigger requires INSERT, UPDATE or DELETE")
        self.expect_keyword("ON")
        source = self.parse_object_source()
        if self.match_keyword("FOR"):
            self.match_keyword("EACH")
            self.match_keyword("ROW")
        when = None
        if self.match_keyword("WHEN"):
            self.expect_symbol(TokenKind.LPAREN)
            when = self.parse_expression()
            self.expect_symbol(TokenKind.RPAREN)
        self.expect_keyword("BEGIN")
        body_start = self.peek().position
        depth = 0
        case_depth = 0
        end_token = None
        while True:
            token = self.advance()
            if token.kind is TokenKind.EOF:
                raise self.error("Unterminated trigger body")
            if token.kind is TokenKind.KEYWORD:
                upper = token.text.upper()
                if upper == "CASE":
                    case_depth += 1
                elif upper == "BEGIN":
                    depth += 1
                elif upper == "END":
                    if case_depth > 0:
                        case_depth -= 1
                    elif depth > 0:
                        depth -= 1
                    else:
                        end_token = token
                        break
        body_sql = self.sql[body_start:end_token.position].strip()
        return ast.CreateTriggerStatement(
            name,
            timing,
            event,
            source,
            body_sql,
            when,
            if_not_exists,
            or_replace,
        )

    def parse_alter(self) -> ast.Statement:
        """Parse ALTER SEQUENCE and ALTER TABLE statements."""

        self.expect_keyword("ALTER")
        if self.match_word("PROCEDURE"):
            return self.parse_create_procedure(True)
        if self.match_keyword("TRIGGER"):
            return self.parse_create_trigger(True)
        if self.match_keyword("SEQUENCE"):
            self.dialect.require("sequence", "ALTER SEQUENCE")
            name = self.parse_qualified_name()
            restart = None
            increment = None
            owned_by = None
            while True:
                if self.match_keyword("RESTART"):
                    self.match_keyword("WITH")
                    restart = self.parse_integer_literal()
                elif self.match_keyword("INCREMENT"):
                    self.match_keyword("BY")
                    increment = self.parse_integer_literal()
                elif self.match_word("OWNED"):
                    owned_by = self.parse_sequence_ownership()
                else:
                    break
            return ast.AlterSequenceStatement(
                name, restart, increment, owned_by=owned_by
            )
        if self.match_word("GENERATOR"):
            if self.dialect.name != "firebird":
                raise self.error("GENERATOR is only supported by Firebird")
            name = self.parse_qualified_name()
            restart = None
            increment = None
            owned_by = None
            while True:
                if self.match_keyword("RESTART"):
                    self.match_keyword("WITH")
                    restart = self.parse_integer_literal()
                elif self.match_keyword("INCREMENT"):
                    self.match_keyword("BY")
                    increment = self.parse_integer_literal()
                elif self.match_word("OWNED"):
                    owned_by = self.parse_sequence_ownership()
                else:
                    break
            return ast.AlterSequenceStatement(
                name, restart, increment, owned_by=owned_by
            )
        if self.match_keyword("TABLE"):
            source = self.parse_object_source()
            if self.match_keyword("ADD"):
                if self.peek().kind is TokenKind.KEYWORD and self.peek().text.upper() in {
                    "PRIMARY",
                    "UNIQUE",
                    "FOREIGN",
                    "CHECK",
                    "CONSTRAINT",
                }:
                    primary_key: list[str] = []
                    unique_constraints: list[ast.UniqueSpec] = []
                    foreign_keys: list[ast.ForeignKeySpec] = []
                    check_constraints: list[ast.CheckSpec] = []
                    self.parse_table_constraint(
                        primary_key,
                        unique_constraints,
                        foreign_keys,
                        check_constraints,
                    )
                    return ast.AlterTableAddConstraintStatement(
                        source,
                        tuple(primary_key),
                        tuple(unique_constraints),
                        tuple(foreign_keys),
                        tuple(check_constraints),
                    )
                self.match_keyword("COLUMN")
                column = self.parse_column_spec()
                if (
                    not column.nullable
                    and isinstance(column.default, ast.Literal)
                    and column.default.value is None
                ):
                    raise self.error(
                        "A NOT NULL column cannot have an explicit NULL default"
                    )
                return ast.AlterTableAddColumnStatement(source, column)
            if self.match_keyword("DROP"):
                self.match_keyword("COLUMN")
                if_exists = False
                if self.match_keyword("IF"):
                    self.expect_keyword("EXISTS")
                    if_exists = True
                return ast.AlterTableDropColumnStatement(
                    source, self.expect_identifier("column"), if_exists
                )
            if self.match_keyword("RENAME"):
                if self.match_keyword("COLUMN"):
                    old = self.expect_identifier("column")
                    self.expect_keyword("TO")
                    return ast.AlterTableRenameColumnStatement(
                        source, old, self.expect_identifier("column")
                    )
                self.expect_keyword("TO")
                return ast.AlterTableRenameStatement(source, self.expect_identifier("table name"))
            raise self.error("Unsupported ALTER TABLE action")
        if self.match_keyword("FUNCTION"):
            name = self.parse_qualified_name()
            if self.peek().kind is TokenKind.LPAREN:
                self.consume_parenthesized()
            self.expect_keyword("RENAME")
            self.expect_keyword("TO")
            return ast.AlterFunctionStatement(name, self.parse_qualified_name())
        raise self.error("Unsupported ALTER target")

    def validate_trailing_defaults(
        self, parameters: list[ast.FunctionParameterSpec]
    ) -> None:
        """Reject a required parameter that follows a defaulted one."""

        seen_default = False
        for parameter in parameters:
            if parameter.default is not None:
                seen_default = True
            elif seen_default:
                raise self.error(
                    "default values must be trailing in the parameter list"
                )

    def parse_create_procedure(
        self, or_replace: bool
    ) -> ast.CreateProcedureStatement:
        """Parse a CREATE PROCEDURE signature and optional body."""

        name = self.parse_qualified_name()
        parameters: list[ast.FunctionParameterSpec] = []
        out_parameters: list[ast.FunctionParameterSpec] = []
        if self.match_symbol(TokenKind.LPAREN):
            if not self.match_symbol(TokenKind.RPAREN):
                while True:
                    direction = "IN"
                    if self.match_word("INOUT"):
                        direction = "INOUT"
                    elif self.match_word("OUT"):
                        direction = "OUT"
                    else:
                        self.match_word("IN")
                    parameter_name = self.expect_identifier("parameter name")
                    type_name = None
                    if self.peek().kind in (
                        TokenKind.IDENTIFIER,
                        TokenKind.KEYWORD,
                    ) and not self.peek().is_keyword("DEFAULT"):
                        parsed_type, raw_args = self.parse_type()
                        type_name = (
                            parsed_type
                            if raw_args is None
                            else f"{parsed_type}({raw_args})"
                        )
                    default = None
                    if self.match_keyword("DEFAULT") or self.match_operator("="):
                        default = self.parse_expression()
                    spec = ast.FunctionParameterSpec(
                        parameter_name, type_name, default
                    )
                    if direction in {"OUT", "INOUT"}:
                        out_parameters.append(spec)
                    else:
                        parameters.append(spec)
                    if not self.match_symbol(TokenKind.COMMA):
                        break
                self.expect_symbol(TokenKind.RPAREN)
        self.validate_trailing_defaults(parameters)
        if self.match_word("RETURNS"):
            if self.peek().kind is TokenKind.LPAREN:
                self.advance()
                while not self.match_symbol(TokenKind.RPAREN):
                    parameter_name = self.expect_identifier("output parameter")
                    type_name, raw_args = self.parse_type()
                    out_parameters.append(
                        ast.FunctionParameterSpec(
                            parameter_name,
                            type_name
                            if raw_args is None
                            else f"{type_name}({raw_args})",
                        )
                    )
                    if not self.match_symbol(TokenKind.COMMA):
                        self.expect_symbol(TokenKind.RPAREN)
                        break
        if self.match_word("AS"):
            pass
        declarations = ""
        if not self.peek().is_keyword("BEGIN"):
            declarations_start = self.peek().position
            while not self.peek().is_keyword("BEGIN"):
                if self.peek().kind is TokenKind.EOF:
                    raise self.error("Procedure requires BEGIN")
                self.advance()
            declarations = self.sql[
                declarations_start:self.peek().position
            ].strip()
        body_sql = ""
        if self.match_keyword("BEGIN"):
            body_start = self.peek().position
            depth = 0
            case_depth = 0
            end_token = None
            while True:
                token = self.advance()
                if token.kind is TokenKind.EOF:
                    raise self.error("Unterminated procedure body")
                if token.kind is TokenKind.KEYWORD:
                    upper = token.text.upper()
                    if upper == "CASE":
                        case_depth += 1
                    elif upper == "BEGIN":
                        depth += 1
                    elif upper == "END":
                        if case_depth > 0:
                            case_depth -= 1
                        elif depth > 0:
                            depth -= 1
                        else:
                            end_token = token
                            break
            body_sql = self.sql[body_start:end_token.position].strip()
        if declarations:
            body_sql = f"{declarations}\n{body_sql}"
        return ast.CreateProcedureStatement(
            name,
            tuple(parameters),
            tuple(out_parameters),
            body_sql,
            or_replace,
        )

    def parse_create_function(self, or_replace: bool, or_alter: bool = False) -> ast.CreateFunctionStatement:
        """Parse a CREATE FUNCTION statement with a scalar body."""

        name = self.parse_qualified_name()
        parameters: list[ast.FunctionParameterSpec] = []
        if self.match_symbol(TokenKind.LPAREN):
            if not self.match_symbol(TokenKind.RPAREN):
                while True:
                    if (
                        self.peek().kind is TokenKind.PARAMETER
                        and not isinstance(self.peek().value, int)
                    ):
                        parameter_name = str(self.advance().value)
                    else:
                        parameter_name = self.expect_identifier("parameter name")
                    type_name = None
                    if self.peek().kind in (TokenKind.IDENTIFIER, TokenKind.KEYWORD) and not self.peek().is_keyword("DEFAULT"):
                        parsed_type, raw_args = self.parse_type()
                        type_name = parsed_type if raw_args is None else f"{parsed_type}({raw_args})"
                    default = None
                    if self.match_keyword("DEFAULT") or self.match_operator("="):
                        default = self.parse_expression()
                    parameters.append(ast.FunctionParameterSpec(parameter_name, type_name, default))
                    if not self.match_symbol(TokenKind.COMMA):
                        break
                self.expect_symbol(TokenKind.RPAREN)
        self.validate_trailing_defaults(parameters)
        returns = None
        if self.match_keyword("RETURNS"):
            if self.peek().kind is TokenKind.KEYWORD and self.peek().text.upper() == "TABLE":
                raise self.error("Table-returning functions are not supported yet")
            returns, raw = self.parse_type()
            if raw is not None:
                returns = f"{returns}({raw})"

        body_sql = ""
        body_ast = None
        if self.match_keyword("AS"):
            token = self.peek()
            if token.kind is TokenKind.STRING:
                self.advance()
                body_sql = str(token.value)
                if body_sql.lstrip().upper().startswith("SELECT"):
                    body_sql = body_sql.lstrip()[6:].strip()
                if self.match_keyword("LANGUAGE"):
                    self.advance()
            elif self.match_keyword("BEGIN"):
                self.expect_keyword("RETURN")
                body_ast = self.parse_expression()
                self.match_symbol(TokenKind.SEMICOLON)
                self.expect_keyword("END")
            else:
                raise self.error("Expected a function body after AS")
        elif self.match_keyword("RETURN"):
            body_ast = self.parse_expression()
        else:
            raise self.error("A CREATE FUNCTION requires RETURN or AS")

        if body_ast is not None:
            body_sql = ""
        return ast.CreateFunctionStatement(
            name, tuple(parameters), returns, body_sql, body_ast, or_replace,
            or_alter=or_alter,
        )


def parse(sql: str, dialect: Dialect) -> ast.Statement:
    """Parse one statement with the supplied dialect."""

    return Parser(sql, dialect).parse()


def split_statements(sql: str, dialect: Dialect) -> list[str]:
    """Split a batch while keeping procedural BEGIN/END blocks intact."""

    statements: list[str] = []
    start = 0
    index = 0
    length = len(sql)
    quote: str | None = None
    mysql = dialect.name in {"mysql", "mariadb"}
    words: list[str] = []
    procedural = False
    declaration_block = False
    body_seen = False
    begin_depth = 0
    case_depth = 0

    def reset() -> None:
        nonlocal words, procedural, declaration_block, body_seen, begin_depth, case_depth
        words = []
        procedural = False
        declaration_block = False
        body_seen = False
        begin_depth = 0
        case_depth = 0

    while index < length:
        char = sql[index]
        if quote is not None:
            if char == "\\" and mysql and quote in {"'", '"'} and index + 1 < length:
                index += 2
                continue
            if char == quote:
                if index + 1 < length and sql[index + 1] == quote:
                    index += 2
                    continue
                quote = None
            index += 1
            continue
        if char in {"'", '"', "`"}:
            quote = char
            index += 1
            continue
        if char == "[":
            index += 1
            while index < length:
                if sql[index] == "]":
                    if index + 1 < length and sql[index + 1] == "]":
                        index += 2
                        continue
                    break
                index += 1
            index += 1
            continue
        if sql.startswith("--", index):
            newline = sql.find("\n", index + 2)
            index = length if newline < 0 else newline + 1
            continue
        if sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            index = length if end < 0 else end + 2
            continue
        if mysql and char == "#":
            newline = sql.find("\n", index + 1)
            index = length if newline < 0 else newline + 1
            continue
        if char == "$":
            match = re.match(r"\$([A-Za-z_][A-Za-z_0-9]*)?\$", sql[index:])
            if match:
                tag = match.group(0)
                end = sql.find(tag, index + len(tag))
                index = length if end < 0 else end + len(tag)
                continue
        if char.isalpha() or char == "_":
            word_match = re.match(r"[A-Za-z_][A-Za-z_0-9$]*", sql[index:])
            if word_match:
                word = word_match.group(0).upper()
                words.append(word)
                if len(words) >= 2 and words[0] in {
                    "CREATE",
                    "ALTER",
                    "RECREATE",
                } and word in {
                    "TRIGGER",
                    "PROCEDURE",
                    "FUNCTION",
                }:
                    procedural = True
                    if word in {"TRIGGER", "PROCEDURE"}:
                        declaration_block = True
                elif len(words) == 2 and words[0] == "EXECUTE" and word == "BLOCK":
                    procedural = True
                    declaration_block = True
                if procedural:
                    if word == "BEGIN":
                        body_seen = True
                        begin_depth += 1
                    elif word == "CASE":
                        case_depth += 1
                    elif word == "END":
                        if case_depth > 0:
                            case_depth -= 1
                        elif begin_depth > 0:
                            begin_depth -= 1
                index += len(word_match.group(0))
                continue
        if char == ";" and begin_depth == 0:
            if declaration_block and not body_seen:
                index += 1
                continue
            part = sql[start:index].strip()
            if part:
                statements.append(part)
            start = index + 1
            reset()
        index += 1
    tail = sql[start:].strip()
    if tail:
        statements.append(tail)
    return statements


def positional_parameter_count(sql: str, dialect: Dialect) -> int:
    """Return the number of positional placeholders used by one statement."""

    tokens = tokenize(
        sql,
        backslash_escapes=dialect.name in {"mysql", "mariadb"},
        double_quote_identifiers=dialect.name not in {"mysql", "mariadb"},
        bracket_identifiers=dialect.name in {"sqlserver", "sqlazure", "auto"},
        hash_comments=dialect.name in {"mysql", "mariadb"},
        hash_identifiers=dialect.name in {"sqlserver", "sqlazure"},
    )
    keys = [
        token.value
        for token in tokens
        if token.kind is TokenKind.PARAMETER and isinstance(token.value, int)
    ]
    return max(keys) + 1 if keys else 0


def _expr_contains(node: object, predicate) -> bool:
    """Walk a frozen AST node and test every nested expression."""

    if predicate(node):
        return True
    if not is_dataclass(node):
        return False
    for field in fields(node):
        value = getattr(node, field.name)
        if isinstance(value, tuple):
            if any(_expr_contains(item, predicate) for item in value):
                return True
        elif is_dataclass(value) and _expr_contains(value, predicate):
            return True
    return False


def _contains_token(node: object, token: str) -> bool:
    """Detect an OR operator or a ROWNUM reference inside an expression."""

    if token == "OR":
        return _expr_contains(
            node,
            lambda item: isinstance(item, ast.BinaryOp) and item.op == "OR",
        )
    if token == "ROWNUM":
        return _expr_contains(
            node,
            lambda item: isinstance(item, ast.ColumnRef)
            and item.name.upper() == "ROWNUM",
        )
    return False


def _rownum_comparison(node: ast.Expr) -> ast.Expr | None:
    """Extract the row limit from a ``ROWNUM <= n`` comparison."""

    if not (
        isinstance(node, ast.BinaryOp)
        and node.op in {"<=", "<"}
        and isinstance(node.left, ast.ColumnRef)
        and node.left.qualifier is None
        and node.left.name.upper() == "ROWNUM"
    ):
        return None
    if node.op == "<":
        if (
            isinstance(node.right, ast.Literal)
            and isinstance(node.right.value, int)
            and not isinstance(node.right.value, bool)
        ):
            return ast.Literal(max(0, node.right.value - 1))
        return ast.BinaryOp("-", node.right, ast.Literal(1))
    return node.right


def _tighten_row_limit(
    limit: ast.Expr | None, rownum_limit: ast.Expr
) -> ast.Expr:
    """Combine TOP/FIRST and ROWNUM limits using the smaller value."""

    if limit is None:
        return rownum_limit
    if (
        isinstance(limit, ast.Literal)
        and isinstance(rownum_limit, ast.Literal)
        and isinstance(limit.value, int)
        and isinstance(rownum_limit.value, int)
        and not isinstance(limit.value, bool)
        and not isinstance(rownum_limit.value, bool)
    ):
        return ast.Literal(min(limit.value, rownum_limit.value))
    return ast.FunctionCall("LEAST", (limit, rownum_limit))


__all__ = ["ParseError", "Parser", "parse", "positional_parameter_count", "split_statements"]
