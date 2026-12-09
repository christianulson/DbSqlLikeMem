"""Serialize procedure and function details in the Explorer protocol."""

import re


_DB_TYPES = {
    "Byte": "tinyint",
    "Int16": "smallint",
    "Int32": "mediumint int integer year",
    "Int64": "bigint",
    "Boolean": "bit bool boolean",
    "Decimal": "decimal numeric",
    "Double": "double",
    "Single": "float real",
    "Date": "date",
    "DateTime": "datetime timestamp",
    "Time": "time",
    "String": "char nchar varchar varchar2 nvarchar text tinytext mediumtext longtext json enum set clob",
    "Binary": "binary varbinary blob tinyblob mediumblob longblob bytea",
    "Guid": "uniqueidentifier uuid",
}
_DEFAULT_TYPE = {source: target for target, names in _DB_TYPES.items() for source in names.split()}
_FIREBIRD_SQL = {
    7: "SMALLINT", 8: "INTEGER", 10: "FLOAT", 12: "DATE", 13: "TIME", 14: "CHAR", 16: "BIGINT",
    23: "BOOLEAN", 24: "DECFLOAT(16)", 25: "DECFLOAT(34)", 26: "INT128", 27: "DOUBLE PRECISION",
    28: "TIME WITH TIME ZONE", 29: "TIMESTAMP WITH TIME ZONE", 35: "TIMESTAMP", 37: "VARCHAR",
    40: "CSTRING", 261: "BLOB",
}
_FIREBIRD_DBTYPE = {
    7: "Int16", 8: "Int32", 10: "Single", 12: "Date", 13: "Time", 14: "String", 16: "Int64",
    23: "Boolean", 24: "Decimal", 25: "Decimal", 26: "Decimal", 27: "Double", 28: "Time",
    29: "DateTime", 35: "DateTime", 37: "String", 261: "Binary",
}
_FIREBIRD_NAMED_TYPES = {
    "cstring": "String", "decfloat": "Decimal", "double precision": "Double",
    "time with time zone": "Time", "timestamp with time zone": "DateTime",
}
_ESCAPE = str.maketrans({character: "\\" + character for character in "\\|;,"})


def read_text(row: dict, key: str) -> str:
    value = row.get(key.casefold())
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    return "" if value is None else str(value).strip()


def read_int(row: dict, key: str, default: int | None = 0) -> int | None:
    try:
        return int(read_text(row, key))
    except ValueError:
        return default


def _bool(row: dict, key: str) -> str:
    return "1" if read_text(row, key).casefold() in {"1", "true", "yes", "y"} else "0"


def _dbtype(provider: str, row: dict) -> str:
    name = read_text(row, "datatype").casefold()
    if not name:
        return "String"
    precision = read_int(row, "numprecision")
    length = read_int(row, "charmaxlen")
    scale = read_int(row, "numscale")
    if provider in {"oracle", "firebird"}:
        name = name.partition("(")[0]
    if provider in {"mysql", "mariadb", "oracle"}:
        if name == "tinyint":
            return "Boolean" if precision == 1 or length == 1 else "Byte"
        if name == "bit":
            return "Boolean" if precision == 1 else "UInt64"
    if provider == "oracle":
        if name == "number":
            if scale > 0:
                return "Decimal"
            if precision == 1:
                return "Byte"
            if 0 < precision <= 4:
                return "Int16"
            if 0 < precision <= 8:
                return "Int32"
            return "Int64"
        if name in {"timestamp", "raw"}:
            return {"timestamp": "Time", "raw": "Binary"}[name]
    if provider == "firebird":
        field_code = read_int(row, "datatype", None)
        if precision > 0 and (field_code in {7, 8, 16} or name in {"smallint", "integer", "bigint"}):
            return "Decimal"
        if field_code in _FIREBIRD_DBTYPE:
            return _FIREBIRD_DBTYPE[field_code]
        if name in _FIREBIRD_NAMED_TYPES:
            return _FIREBIRD_NAMED_TYPES[name]
    if (name in {"binary", "varbinary"} and length == 16
        or name == "char" and length == 36 and read_text(row, "parametername").casefold().endswith(("guid", "uuid"))):
        return "Guid"
    return _DEFAULT_TYPE.get(name, "Object")


def _function_type(provider: str, row: dict) -> str:
    data_type = read_text(row, "datatype")
    if provider != "firebird":
        return data_type
    code = read_int(row, "datatype", None)
    name = _FIREBIRD_SQL.get(code)
    if name is None:
        return data_type
    if code in {14, 37}:
        length = read_int(row, "charmaxlen")
        return f"{name}({length})" if length > 0 else name
    if code in {7, 8, 16, 26}:
        precision = read_int(row, "numprecision")
        scale = read_int(row, "numscale", None)
        if precision > 0:
            return f"NUMERIC({precision})" if scale is None else f"NUMERIC({precision}, {abs(scale)})"
    return name


def _is_return(row: dict) -> bool:
    mode = read_text(row, "parametermode").upper()
    return mode == "RETURN" or read_int(row, "ordinal") == 0 and mode not in {"IN", "OUT", "INOUT"}


def _is_output(row: dict) -> bool:
    return not _is_return(row) and "OUT" in read_text(row, "parametermode").upper()


def _escape(value: str) -> str:
    return value.translate(_ESCAPE)


def _procedure_parameter(provider: str, row: dict) -> str:
    default = read_text(row, "defaultvalue")
    required = "1" if not (_is_output(row) or _is_return(row) or default) else "0"
    return "|".join((_escape(read_text(row, "parametername")), _escape(_dbtype(provider, row)), required, _escape(default)))


def _function_parameter(provider: str, row: dict) -> str:
    default = read_text(row, "defaultvalue")
    return "|".join((
        _escape(read_text(row, "parametername")), _escape(_function_type(provider, row)),
        "0" if default else "1", _bool(row, "isvariadic"), _bool(row, "isorderbyclause"),
        _bool(row, "isframeclause"), _escape(default),
    ))


def _body_sql(text: str) -> str:
    if block := re.search(r"\bBEGIN\b.*?\bRETURN\b(.*)", text, flags=re.IGNORECASE | re.DOTALL):
        body = re.sub(r"(?:\s*;|\s*\bEND\b)+\s*$", "", block[1], flags=re.IGNORECASE).strip()
        if body:
            return body
    if re.match(r"(?:CREATE|ALTER)\b", text, flags=re.IGNORECASE):
        words = list(re.finditer(r"\bRETURN\b", text, flags=re.IGNORECASE))
        if words:
            body = re.sub(r"^(?:SELECT|RETURN)\b", "", text[words[-1].end():].strip(), flags=re.IGNORECASE)
            if body.strip().removesuffix(";").strip():
                return body.strip().removesuffix(";").strip()
    return re.sub(r"^(?:RETURN|SELECT)\b", "", text, flags=re.IGNORECASE).strip()


def routine_details(provider: str, kind: str, metadata: list[dict], parameters: list[dict]) -> dict[str, str]:
    """Map parameter modes, defaults and SQL bodies to the C# bridge fields."""
    rows = sorted(parameters, key=lambda row: read_int(row, "ordinal"))
    routine = metadata[0] if metadata else {}
    return_type = read_text(routine, "returntypesql")
    result = next((row for row in rows if _is_return(row)), None)
    if kind == "Function":
        return {
            "parameters": ";".join(_function_parameter(provider, row) for row in rows if not _is_return(row)),
            "returnTypeSql": _function_type(provider, result) if result is not None else return_type,
            "bodySql": _body_sql(read_text(routine, "bodysql")),
            "requiredIn": "", "optionalIn": "", "outParams": "", "returnParam": "",
        }

    inputs = [row for row in rows if not _is_output(row) and not _is_return(row)]
    if result is None and return_type:
        result = {"parametername": "return", "datatype": return_type, "parametermode": "RETURN"}
    return {
        "requiredIn": ";".join(_procedure_parameter(provider, row) for row in inputs if not read_text(row, "defaultvalue")),
        "optionalIn": ";".join(_procedure_parameter(provider, row) for row in inputs if read_text(row, "defaultvalue")),
        "outParams": ";".join(_procedure_parameter(provider, row) for row in rows if _is_output(row)),
        "returnParam": "" if result is None else _procedure_parameter(provider, result),
    }
