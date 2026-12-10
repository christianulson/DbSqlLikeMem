"""AST nodes for the native SQL engine.

The shapes mirror ``Parser/ExprAst.cs`` and ``Parser/SqlQueryAst.cs`` while
staying small enough to grow one statement family at a time.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


# --- expressions ---------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Literal:
    """Represent a parsed SQL literal."""

    value: Any


@dataclass(frozen=True, slots=True)
class ColumnRef:
    """Reference a column, optionally qualified by a table or alias."""

    name: str
    qualifier: str | None = None


@dataclass(frozen=True, slots=True)
class ParameterRef:
    """Reference a bound parameter by position or name."""

    key: int | str
    positional: bool


@dataclass(frozen=True, slots=True)
class UnaryOp:
    """Apply a unary operator such as ``NOT`` or unary minus."""

    op: str
    operand: "Expr"


@dataclass(frozen=True, slots=True)
class BinaryOp:
    """Apply a binary operator."""

    op: str
    left: "Expr"
    right: "Expr"


@dataclass(frozen=True, slots=True)
class IsNull:
    """Test whether an expression is null."""

    operand: "Expr"
    negated: bool = False


@dataclass(frozen=True, slots=True)
class InList:
    """Test membership in a literal list."""

    operand: "Expr"
    items: tuple["Expr", ...]
    negated: bool = False


@dataclass(frozen=True, slots=True)
class Like:
    """Match a value against a SQL LIKE pattern."""

    operand: "Expr"
    pattern: "Expr"
    escape: "Expr | None" = None
    negated: bool = False
    case_insensitive: bool | None = None


@dataclass(frozen=True, slots=True)
class MatchAgainst:
    """Score full-text columns against a MySQL MATCH ... AGAINST query."""

    columns: tuple["Expr", ...]
    query: "Expr"
    boolean_mode: bool = False


@dataclass(frozen=True, slots=True)
class Between:
    """Test whether a value lies inside an inclusive range."""

    operand: "Expr"
    low: "Expr"
    high: "Expr"
    negated: bool = False


@dataclass(frozen=True, slots=True)
class FunctionCall:
    """Call a scalar or aggregate function."""

    name: str
    args: tuple["Expr", ...] = ()
    distinct: bool = False
    filter: "Expr | None" = None
    within_order_by: tuple["OrderByItem", ...] = ()


@dataclass(frozen=True, slots=True)
class Case:
    """Represent a simple or searched CASE expression."""

    operand: "Expr | None"
    branches: tuple[tuple["Expr", "Expr"], ...]
    default: "Expr | None" = None


@dataclass(frozen=True, slots=True)
class Cast:
    """Convert an expression to a SQL type."""

    operand: "Expr"
    type_name: str
    raw_args: str | None = None
    safe: bool = False
    source: str = "CAST"
    is_array: bool = False


@dataclass(frozen=True, slots=True)
class Interval:
    """Represent ``INTERVAL amount unit`` used by temporal arithmetic."""

    value: "Expr"
    unit: str = ""


@dataclass(frozen=True, slots=True)
class ArrayLiteral:
    """Represent ``ARRAY[item, ...]`` used by PostgreSQL array functions."""

    items: tuple["Expr", ...] = ()


@dataclass(frozen=True, slots=True)
class Star:
    """Represent ``*`` or ``alias.*`` in a projection."""

    qualifier: str | None = None


@dataclass(frozen=True, slots=True)
class DefaultValue:
    """Represent the ``DEFAULT`` keyword inside an INSERT value list."""


@dataclass(frozen=True, slots=True)
class NextValue:
    """Read or advance a registered sequence."""

    name: str
    operation: str = "NEXT"


@dataclass(frozen=True, slots=True)
class SubqueryExpr:
    """Represent a scalar subquery expression."""

    select: object


@dataclass(frozen=True, slots=True)
class ExistsExpr:
    """Represent an EXISTS subquery predicate."""

    select: object


@dataclass(frozen=True, slots=True)
class InSubquery:
    """Test membership against a subquery result."""

    operand: "Expr"
    select: object
    negated: bool = False


@dataclass(frozen=True, slots=True)
class AnyAllSubquery:
    """Compare a value against a quantified subquery."""

    operand: "Expr"
    operator: str
    select: object
    quantifier: str = "ANY"


@dataclass(frozen=True, slots=True)
class MemberOf:
    """Test whether a value belongs to a JSON array."""

    operand: "Expr"
    array: "Expr"


@dataclass(frozen=True, slots=True)
class WindowSpec:
    """Describe PARTITION BY and ORDER BY of a window function."""

    partition_by: tuple["Expr", ...] = ()
    order_by: tuple["OrderByItem", ...] = ()
    frame: str | None = None


@dataclass(frozen=True, slots=True)
class WindowFunctionCall:
    """Call a window function over a partition."""

    name: str
    args: tuple["Expr", ...]
    spec: WindowSpec
    distinct: bool = False


Expr = (
    Literal
    | ColumnRef
    | ParameterRef
    | UnaryOp
    | BinaryOp
    | IsNull
    | InList
    | Like
    | MatchAgainst
    | Between
    | FunctionCall
    | Case
    | Cast
    | Interval
    | ArrayLiteral
    | Star
    | DefaultValue
    | NextValue
    | SubqueryExpr
    | ExistsExpr
    | InSubquery
    | WindowFunctionCall
)


# --- statements ----------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TableSource:
    """Reference a table with an optional schema and alias."""

    name: str
    schema: str | None = None
    alias: str | None = None
    partitions: tuple[str, ...] = ()
    index_hints: tuple[str, ...] = ()

    @property
    def effective_name(self) -> str:
        """Return the name used to qualify columns."""

        return self.alias or self.name


@dataclass(frozen=True, slots=True)
class PartitionSpec:
    """Describe one partition declared in CREATE TABLE."""

    name: str
    kind: str
    bound: object = None
    values: tuple[object, ...] = ()


@dataclass(frozen=True, slots=True)
class TableFunctionColumn:
    """Describe one column produced by a table function."""

    name: str
    type_name: str
    raw_args: str | None = None
    path: str | None = None
    as_json: bool = False
    ordinality: bool = False
    exists: bool = False
    default: object = None
    default_error: object = None
    default_on_error: bool = False
    error_on_empty: bool = False
    error_on_error: bool = False


@dataclass(frozen=True, slots=True)
class JsonTableNested:
    """Describe one NESTED PATH branch of JSON_TABLE."""

    path: str
    columns: tuple[TableFunctionColumn, ...] = ()


@dataclass(frozen=True, slots=True)
class TableFunctionSource:
    """Reference a table-valued function such as OPENJSON or JSON_TABLE."""

    name: str
    args: tuple["Expr", ...] = ()
    alias: str | None = None
    columns: tuple[TableFunctionColumn, ...] = ()
    root_path: str | None = None
    nested: tuple[JsonTableNested, ...] = ()

    @property
    def effective_name(self) -> str:
        """Return the name used to qualify columns."""

        return self.alias or self.name


@dataclass(frozen=True, slots=True)
class DerivedTableSource:
    """Reference a parenthesized SELECT used as a table source."""

    select: object
    alias: str | None = None

    @property
    def effective_name(self) -> str:
        """Return the name used to qualify columns."""

        return self.alias or "derived"


@dataclass(frozen=True, slots=True)
class PivotSource:
    """Describe a PIVOT operation over another table source."""

    source: object
    aggregate: "FunctionCall"
    column: str
    values: tuple[str, ...]
    alias: str | None = None
    value_aliases: tuple[str | None, ...] = ()
    aggregates: tuple["FunctionCall", ...] = ()
    aggregate_aliases: tuple[str | None, ...] = ()

    @property
    def effective_name(self) -> str:
        """Return the name used to qualify columns."""

        return self.alias or "pivot"


@dataclass(frozen=True, slots=True)
class UnpivotSource:
    """Describe an UNPIVOT operation over another table source."""

    source: object
    value_column: str
    name_column: str
    columns: tuple[str, ...]
    alias: str | None = None
    include_nulls: bool = False

    @property
    def effective_name(self) -> str:
        """Return the name used to qualify columns."""

        return self.alias or "unpivot"


@dataclass(frozen=True, slots=True)
class Join:
    """Describe one join in a SELECT statement."""

    kind: str
    source: "TableSource | TableFunctionSource"
    on: Expr | None = None
    using: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SelectItem:
    """Describe one projected expression and its alias."""

    expr: Expr
    alias: str | None = None


@dataclass(frozen=True, slots=True)
class OrderByItem:
    """Describe one ORDER BY term."""

    expr: Expr
    desc: bool = False
    nulls_first: bool | None = None


@dataclass(frozen=True, slots=True)
class SelectStatement:
    """Describe a SELECT statement."""

    items: tuple[SelectItem, ...]
    source: "TableSource | TableFunctionSource | None" = None
    joins: tuple[Join, ...] = ()
    where: Expr | None = None
    group_by: tuple[Expr, ...] = ()
    having: Expr | None = None
    order_by: tuple[OrderByItem, ...] = ()
    limit: Expr | None = None
    offset: Expr | None = None
    distinct: bool = False
    distinct_on: tuple[Expr, ...] = ()
    grouping_sets: tuple[tuple[Expr, ...], ...] = ()
    ctes: tuple["Cte", ...] = ()
    for_json: str | None = None
    locking: str | None = None
    into: "TableSource | None" = None
    calc_found_rows: bool = False


@dataclass(frozen=True, slots=True)
class Cte:
    """Describe a common table expression."""

    name: str
    select: "SelectStatement | UnionStatement"
    columns: tuple[str, ...] = ()
    recursive: bool = False


@dataclass(frozen=True, slots=True)
class UnionStatement:
    """Describe a compound query built from set operators."""

    parts: tuple[SelectStatement, ...]
    operators: tuple[str, ...]
    order_by: tuple[OrderByItem, ...] = ()
    limit: Expr | None = None
    offset: Expr | None = None
    ctes: tuple[Cte, ...] = ()
    locking: str | None = None


@dataclass(frozen=True, slots=True)
class InsertStatement:
    """Describe an INSERT statement."""

    source: TableSource
    rows: tuple[tuple[Expr, ...], ...] = ()
    columns: tuple[str, ...] = ()
    select: "SelectStatement | UnionStatement | None" = None
    default_values: bool = False
    returning: tuple[SelectItem, ...] = ()
    on_conflict_do_nothing: bool = False
    on_conflict_assignments: tuple[tuple[str, Expr], ...] = ()
    on_duplicate_assignments: tuple[tuple[str, Expr], ...] = ()
    conflict_action: str | None = None
    partition_names: tuple[str, ...] = ()
    ctes: tuple["Cte", ...] = ()
    conflict_target_columns: tuple[str, ...] = ()
    conflict_constraint: str | None = None
    conflict_target_where: Expr | None = None
    conflict_update_where: Expr | None = None


@dataclass(frozen=True, slots=True)
class UpdateStatement:
    """Describe an UPDATE statement."""

    source: TableSource
    assignments: tuple[tuple[str, Expr], ...]
    where: Expr | None = None
    returning: tuple[SelectItem, ...] = ()
    from_source: TableSource | None = None
    ctes: tuple["Cte", ...] = ()
    leading_joins: tuple["Join", ...] = ()
    from_joins: tuple["Join", ...] = ()


@dataclass(frozen=True, slots=True)
class DeleteStatement:
    """Describe a DELETE statement."""

    source: TableSource
    where: Expr | None = None
    returning: tuple[SelectItem, ...] = ()
    using_source: TableSource | None = None
    ctes: tuple["Cte", ...] = ()
    delete_joins: tuple["Join", ...] = ()


@dataclass(frozen=True, slots=True)
class MergeClause:
    """Describe one ordered WHEN action of a MERGE statement."""

    kind: str
    condition: Expr | None = None
    action: str = "UPDATE"
    assignments: tuple[tuple[str, Expr], ...] = ()
    columns: tuple[str, ...] = ()
    values: tuple[Expr, ...] = ()
    delete_condition: Expr | None = None


@dataclass(frozen=True, slots=True)
class MergeStatement:
    """Describe a MERGE statement with ordered matched and not-matched actions."""

    target: TableSource
    source: object
    on: Expr
    clauses: tuple[MergeClause, ...] = ()


@dataclass(frozen=True, slots=True)
class CallStatement:
    """Describe a CALL statement for a registered procedure."""

    name: str
    args: tuple[Expr, ...] = ()


@dataclass(frozen=True, slots=True)
class FunctionParameterSpec:
    """Describe one parameter of a CREATE FUNCTION signature."""

    name: str
    type_name: str | None = None
    default: Expr | None = None


@dataclass(frozen=True, slots=True)
class CreateProcedureStatement:
    """Describe a CREATE PROCEDURE signature and body."""

    name: str
    parameters: tuple["FunctionParameterSpec", ...] = ()
    out_parameters: tuple["FunctionParameterSpec", ...] = ()
    body_sql: str = ""
    or_replace: bool = False
    if_not_exists: bool = False


@dataclass(frozen=True, slots=True)
class DropProcedureStatement:
    """Describe a DROP PROCEDURE statement."""

    name: str
    if_exists: bool = False


@dataclass(frozen=True, slots=True)
class CreateFunctionStatement:
    """Describe a CREATE FUNCTION statement with a scalar body."""

    name: str
    parameters: tuple[FunctionParameterSpec, ...] = ()
    returns: str | None = None
    body_sql: str = ""
    body_ast: Expr | None = None
    or_replace: bool = False
    if_not_exists: bool = False
    or_alter: bool = False


@dataclass(frozen=True, slots=True)
class CreateTriggerStatement:
    """Describe a CREATE TRIGGER statement."""

    name: str
    timing: str
    event: str
    source: TableSource
    body_sql: str
    when: Expr | None = None
    if_not_exists: bool = False
    or_replace: bool = False


@dataclass(frozen=True, slots=True)
class DropTriggerStatement:
    """Describe a DROP TRIGGER statement."""

    name: str
    source: TableSource | None = None
    if_exists: bool = False


@dataclass(frozen=True, slots=True)
class ExecuteBlockStatement:
    """Describe a procedural EXECUTE BLOCK body."""

    body_sql: str
    parameters: tuple["FunctionParameterSpec", ...] = ()
    returns: tuple["FunctionParameterSpec", ...] = ()


@dataclass(frozen=True, slots=True)
class AlterFunctionStatement:
    """Describe an ALTER FUNCTION RENAME statement."""

    name: str
    new_name: str


@dataclass(frozen=True, slots=True)
class ExecuteStatement:
    """Describe an EXECUTE STATEMENT dynamic SQL command."""

    sql: Expr


@dataclass(frozen=True, slots=True)
class PragmaStatement:
    """Describe a PRAGMA accepted by DB-API adapters."""

    name: str
    value: str | None = None
    schema: str | None = None
    argument: str | None = None


@dataclass(frozen=True, slots=True)
class DropFunctionStatement:
    """Describe a DROP FUNCTION statement."""

    name: str
    parameters: tuple[str, ...] = ()
    if_exists: bool = False


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    """Describe one column definition inside CREATE TABLE."""

    name: str
    sql_type: str
    raw_args: str | None = None
    nullable: bool = True
    primary_key: bool = False
    identity: bool = False
    unique: bool = False
    default: Expr | None = None
    references: "ForeignKeySpec | None" = None
    check: Expr | None = None
    enum_values: tuple[str, ...] = ()
    computed: str | None = None


@dataclass(frozen=True, slots=True)
class ForeignKeySpec:
    """Describe a foreign key declared inline or as a table constraint."""

    columns: tuple[str, ...]
    referenced_table: TableSource
    referenced_columns: tuple[str, ...]
    on_delete: str = "NO ACTION"
    on_update: str = "NO ACTION"
    name: str | None = None


@dataclass(frozen=True, slots=True)
class CheckSpec:
    """Describe a check constraint expression."""

    expression: Expr
    name: str | None = None


@dataclass(frozen=True, slots=True)
class UniqueSpec:
    """Describe a unique constraint over one or more columns."""

    columns: tuple[str, ...]
    name: str | None = None


@dataclass(frozen=True, slots=True)
class CreateTableStatement:
    """Describe a CREATE TABLE statement."""

    source: TableSource
    columns: tuple[ColumnSpec, ...]
    primary_key: tuple[str, ...] = ()
    if_not_exists: bool = False
    temporary: bool = False
    unique_constraints: tuple[UniqueSpec, ...] = ()
    foreign_keys: tuple[ForeignKeySpec, ...] = ()
    check_constraints: tuple[CheckSpec, ...] = ()
    as_select: "SelectStatement | UnionStatement | None" = None
    partition_clause: str | None = None
    partition_names: tuple[str, ...] = ()
    partition_kind: str | None = None
    partition_column: str | None = None
    partitions: tuple[PartitionSpec, ...] = ()
    partition_count: int = 0
    partition_function: str | None = None


@dataclass(frozen=True, slots=True)
class DropTableStatement:
    """Describe a DROP TABLE statement."""

    source: TableSource
    if_exists: bool = False
    temporary: bool = False


@dataclass(frozen=True, slots=True)
class TruncateTableStatement:
    """Describe a TRUNCATE TABLE statement."""

    source: TableSource


@dataclass(frozen=True, slots=True)
class CreateSchemaStatement:
    """Describe a CREATE SCHEMA statement."""

    name: str
    if_not_exists: bool = False


@dataclass(frozen=True, slots=True)
class CreateSequenceStatement:
    """Describe a CREATE SEQUENCE statement."""

    name: str
    start: int = 1
    increment: int = 1
    if_not_exists: bool = False
    owned_by: str | None = None


@dataclass(frozen=True, slots=True)
class CreateViewStatement:
    """Describe a CREATE VIEW statement."""

    source: TableSource
    select: SelectStatement | "UnionStatement"
    columns: tuple[str, ...] = ()
    or_replace: bool = False
    if_not_exists: bool = False


@dataclass(frozen=True, slots=True)
class DropViewStatement:
    """Describe a DROP VIEW statement."""

    source: TableSource
    if_exists: bool = False


@dataclass(frozen=True, slots=True)
class CreateIndexStatement:
    """Describe a CREATE INDEX statement."""

    name: str
    source: TableSource
    columns: tuple[str, ...]
    unique: bool = False
    if_not_exists: bool = False
    expressions: tuple[Expr, ...] = ()
    include_columns: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class DropIndexStatement:
    """Describe a DROP INDEX statement."""

    name: str
    source: TableSource | None = None
    if_exists: bool = False


@dataclass(frozen=True, slots=True)
class DropSequenceStatement:
    """Describe a DROP SEQUENCE statement."""

    name: str
    if_exists: bool = False


@dataclass(frozen=True, slots=True)
class AlterSequenceStatement:
    """Describe an ALTER SEQUENCE statement."""

    name: str
    restart: int | None = None
    increment: int | None = None
    set_current: bool = False
    owned_by: str | None = None


@dataclass(frozen=True, slots=True)
class AlterTableAddColumnStatement:
    """Add one column to an existing table."""

    source: TableSource
    column: ColumnSpec


@dataclass(frozen=True, slots=True)
class AlterTableAddConstraintStatement:
    """Add constraints to an existing table."""

    source: TableSource
    primary_key: tuple[str, ...] = ()
    unique_constraints: tuple[UniqueSpec, ...] = ()
    foreign_keys: tuple[ForeignKeySpec, ...] = ()
    check_constraints: tuple[CheckSpec, ...] = ()


@dataclass(frozen=True, slots=True)
class AlterTableDropColumnStatement:
    """Remove one column from an existing table."""

    source: TableSource
    column: str
    if_exists: bool = False


@dataclass(frozen=True, slots=True)
class AlterTableRenameColumnStatement:
    """Rename one column of an existing table."""

    source: TableSource
    old_name: str
    new_name: str


@dataclass(frozen=True, slots=True)
class AlterTableRenameStatement:
    """Rename an existing table."""

    source: TableSource
    new_name: str


@dataclass(frozen=True, slots=True)
class TransactionStatement:
    """Describe a transaction-control command handled by the connection."""

    kind: str
    name: str | None = None


@dataclass(frozen=True, slots=True)
class RawStatement:
    """Hold a statement that the parser does not understand yet."""

    sql: str
    keyword: str = ""


Statement = (
    SelectStatement
    | UnionStatement
    | InsertStatement
    | UpdateStatement
    | DeleteStatement
    | MergeStatement
    | CallStatement
    | CreateTableStatement
    | DropTableStatement
    | TruncateTableStatement
    | CreateSchemaStatement
    | CreateSequenceStatement
    | CreateViewStatement
    | CreateIndexStatement
    | CreateProcedureStatement
    | CreateFunctionStatement
    | CreateTriggerStatement
    | DropViewStatement
    | DropIndexStatement
    | DropFunctionStatement
    | DropTriggerStatement
    | DropSequenceStatement
    | ExecuteBlockStatement
    | ExecuteStatement
    | AlterFunctionStatement
    | PragmaStatement
    | AlterSequenceStatement
    | AlterTableAddColumnStatement
    | AlterTableAddConstraintStatement
    | AlterTableDropColumnStatement
    | AlterTableRenameColumnStatement
    | AlterTableRenameStatement
    | TransactionStatement
    | RawStatement
)


__all__ = [
    "AlterSequenceStatement",
    "AlterFunctionStatement",
    "AlterTableAddColumnStatement",
    "AlterTableAddConstraintStatement",
    "AlterTableDropColumnStatement",
    "AlterTableRenameColumnStatement",
    "AlterTableRenameStatement",
    "ArrayLiteral",
    "Between",
    "BinaryOp",
    "CallStatement",
    "Case",
    "Cast",
    "ColumnRef",
    "ColumnSpec",
    "CreateSchemaStatement",
    "Cte",
    "CreateSequenceStatement",
    "CreateTableStatement",
    "CreateViewStatement",
    "CreateIndexStatement",
    "CreateFunctionStatement",
    "CreateProcedureStatement",
    "CreateTriggerStatement",
    "DefaultValue",
    "DeleteStatement",
    "DerivedTableSource",
    "DropFunctionStatement",
    "DropIndexStatement",
    "DropTriggerStatement",
    "DropSequenceStatement",
    "DropTableStatement",
    "DropViewStatement",
    "ExistsExpr",
    "ExecuteBlockStatement",
    "ExecuteStatement",
    "Expr",
    "ForeignKeySpec",
    "FunctionCall",
    "InList",
    "InSubquery",
    "InsertStatement",
    "Interval",
    "IsNull",
    "Join",
    "Like",
    "MatchAgainst",
    "Literal",
    "MergeClause",
    "MergeStatement",
    "NextValue",
    "OrderByItem",
    "ParameterRef",
    "PartitionSpec",
    "PivotSource",
    "PragmaStatement",
    "RawStatement",
    "SelectItem",
    "SelectStatement",
    "Star",
    "Statement",
    "SubqueryExpr",
    "TableFunctionColumn",
    "TableFunctionSource",
    "TableSource",
    "TransactionStatement",
    "TruncateTableStatement",
    "UnaryOp",
    "UnionStatement",
    "UnpivotSource",
    "UpdateStatement",
    "WindowFunctionCall",
    "WindowSpec",
]
