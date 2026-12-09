"""Translate Explorer connection strings into optional Python DB-API drivers."""

from importlib import import_module
import re
import ssl

from dbsqllikemem_explorer_core.catalog import CatalogError


_OPTION = re.compile(
    r"""\s*(?:;+\s*)*([^=;]+?)\s*=\s*(?:"((?:[^"]|"")*)"|'((?:[^']|'')*)'|\{((?:[^}]|}})*)\}|([^;]*?))\s*(?=;|$)"""
)


def connection_options(text: str) -> dict[str, str]:
    """Parse ADO.NET or ODBC options, preserving quoted and escaped values."""
    options = {}
    position = 0
    while text[position:].strip(" ;\t\r\n"):
        match = _OPTION.match(text, position)
        if match is None:
            raise CatalogError("Invalid database connection string")
        name, double_quoted, single_quoted, braced, unquoted = match.groups()
        key = re.sub(r"[\s_-]+", "", name.casefold())
        if not key:
            raise CatalogError("Invalid database connection option")
        if double_quoted is not None:
            value = double_quoted.replace('""', '"')
        elif single_quoted is not None:
            value = single_quoted.replace("''", "'")
        elif braced is not None:
            value = braced.replace("}}", "}")
        else:
            value = unquoted.strip()
            if value.startswith(('"', "'", "{")):
                raise CatalogError("Unclosed quoted database connection value")
        options[key] = value
        position = match.end()
    return options


def _get(options: dict[str, str], *keys: str) -> str:
    return next((options[key] for key in keys if key in options), "")


def _credentials(options: dict[str, str]) -> dict[str, str]:
    result = {}
    user = _get(options, "userid", "user", "username", "uid")
    if user:
        result["user"] = user
    if {"password", "pwd"} & options.keys():
        result["password"] = _get(options, "password", "pwd")
    return result


def _number(value: str, label: str) -> int:
    try:
        return int(value)
    except ValueError as error:
        raise CatalogError(f"Invalid {label} in database connection options") from error


def _boolean(value: str) -> bool:
    return value.casefold() in {"true", "yes", "1", "sspi"}


def _odbc_string(fields: dict[str, str]) -> str:
    return ";".join(key + "={" + value.replace("}", "}}") + "}" for key, value in fields.items()) + ";"


def _mysql(driver, _raw: str, options: dict[str, str], database: str):
    config = _credentials(options)
    source = _get(options, "server", "host", "datasource")
    if source:
        config["host"] = source
    if database:
        config["database"] = database
    for key, target in (("characterset", "charset"), ("charset", "charset"), ("unixsocket", "unix_socket")):
        if key in options:
            config[target] = options[key]
    if port := options.get("port"):
        config["port"] = _number(port, "port")
    if timeout := _get(options, "connectiontimeout", "connecttimeout"):
        config["connect_timeout"] = _number(timeout, "connection timeout")

    mode = re.sub(r"[\s_-]+", "", options.get("sslmode", "preferred").casefold())
    if mode in {"none", "disabled"}:
        return driver.connect(**config, ssl_disabled=True)
    if mode == "preferred":
        return driver.connect(**config)
    if mode not in {"required", "verifyca", "verifyfull"}:
        raise CatalogError("Invalid MySQL or MariaDB SSL mode")

    ca_file = _get(options, "sslca", "cacertificatefile")
    context = ssl.create_default_context(cafile=ca_file or None)
    context.check_hostname = mode == "verifyfull"
    if mode == "required" and not ca_file:
        context.verify_mode = ssl.CERT_NONE
    if cert := options.get("sslcert"):
        context.load_cert_chain(cert, options.get("sslkey"))
    from pymysql.constants import CLIENT

    class EncryptedConnection(driver.connections.Connection):
        def _request_authentication(self):
            if not self.server_capabilities & CLIENT.SSL:
                raise CatalogError("MySQL or MariaDB server does not support the requested TLS mode")
            super()._request_authentication()

    return EncryptedConnection(**config, ssl=context)


def _postgresql(driver, raw: str, options: dict[str, str], database: str):
    if raw.casefold().startswith(("postgresql://", "postgres://")):
        return driver.connect(raw)
    config = _credentials(options)
    for aliases, key in (
        (("host", "server", "datasource"), "host"), (("port",), "port"),
        (("rootcertificate", "sslrootcert"), "sslrootcert"),
        (("sslcertificate", "sslcert"), "sslcert"), (("sslkey",), "sslkey"),
        (("applicationname",), "application_name"),
        (("timeout", "connectiontimeout", "connecttimeout"), "connect_timeout"),
    ):
        if value := _get(options, *aliases):
            config[key] = value
    if database:
        config["dbname"] = database
    if mode := options.get("sslmode"):
        config["sslmode"] = {"verifyca": "verify-ca", "verifyfull": "verify-full"}.get(mode.casefold(), mode.casefold())
    return driver.connect(**config)


def _sqlserver(driver, raw: str, options: dict[str, str], database: str):
    if {"driver", "dsn"} & options.keys():
        return driver.connect(raw)
    server = _get(options, "server", "datasource", "address", "addr", "networkaddress")
    if not server:
        raise CatalogError("SQL Server or SQL Azure connection requires Server or Data Source")
    available = set(driver.drivers())
    choices = ("ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server")
    fields = {"DRIVER": next((name for name in choices if name in available), choices[0]), "SERVER": server}
    if database:
        fields["DATABASE"] = database
    if _boolean(_get(options, "integratedsecurity", "trustedconnection")):
        fields["Trusted_Connection"] = "yes"
    else:
        credentials = _credentials(options)
        if "user" in credentials:
            fields["UID"] = credentials["user"]
        if "password" in credentials:
            fields["PWD"] = credentials["password"]
    if mode := options.get("authentication"):
        token = re.sub(r"\s+", "", mode)
        fields["Authentication"] = "ActiveDirectoryMsi" if token.casefold() == "activedirectorymanagedidentity" else token
    if "applicationintent" in options:
        fields["ApplicationIntent"] = options["applicationintent"]
    if "encrypt" in options:
        encrypt = options["encrypt"].casefold()
        fields["Encrypt"] = {"true": "yes", "false": "no"}.get(encrypt, encrypt)
    if "trustservercertificate" in options:
        fields["TrustServerCertificate"] = "yes" if _boolean(options["trustservercertificate"]) else "no"
    timeout = _get(options, "connecttimeout", "connectiontimeout")
    return driver.connect(_odbc_string(fields), timeout=_number(timeout, "connection timeout") if timeout else 15)


def _oracle(driver, _raw: str, options: dict[str, str], database: str):
    target = _get(options, "datasource", "dsn") or database
    if not target:
        raise CatalogError("Oracle connection requires Data Source or DSN")
    config = _credentials(options)
    for key, native in (
        ("walletlocation", "wallet_location"), ("walletpassword", "wallet_password"),
        ("configdir", "config_dir"), ("sslservercertdn", "ssl_server_cert_dn"),
    ):
        if key in options:
            config[native] = options[key]
    if "sslserverdnmatch" in options:
        config["ssl_server_dn_match"] = _boolean(options["sslserverdnmatch"])
    return driver.connect(dsn=target, **config)


def _firebird(driver, _raw: str, options: dict[str, str], database: str):
    target = database or _get(options, "dsn")
    if not target:
        raise CatalogError("Firebird connection requires Database or DSN")
    if host := _get(options, "datasource", "server", "host"):
        port = _number(options["port"], "port") if "port" in options else None
        endpoint = f"{host}/{port}" if port is not None else host
        target = f"{endpoint}:{target}"
    config = _credentials(options)
    for key in ("charset", "role"):
        if key in options:
            config[key] = options[key]
    return driver.connect(target, **config)


def _db2(driver, raw: str, options: dict[str, str], database: str):
    if "dsn" in options or {"hostname", "protocol"} <= options.keys():
        return driver.connect(raw)
    server = _get(options, "hostname", "server", "host")
    credentials = _credentials(options)
    if not server:
        if database:
            return driver.connect(database, **credentials)
        raise CatalogError("Db2 connection requires a database or DSN")
    if not database:
        raise CatalogError("Db2 TCP/IP connection requires Database")
    port = options.get("port", "50000")
    if address := re.fullmatch(r"(\[[^\]]+\]|[^:]+):([0-9]+)", server):
        server, port = address.groups()
    fields = {"DATABASE": database, "HOSTNAME": server, "PORT": str(_number(port, "port")), "PROTOCOL": "TCPIP"}
    if "user" in credentials:
        fields["UID"] = credentials["user"]
    if "password" in credentials:
        fields["PWD"] = credentials["password"]
    for key, native in (("security", "SECURITY"), ("sslservercertificate", "SSLServerCertificate")):
        if key in options:
            fields[native] = options[key]
    return driver.connect(_odbc_string(fields))


_DRIVERS = {
    "mysql": ("pymysql", "metadata-mysql", "format", _mysql),
    "mariadb": ("pymysql", "metadata-mysql", "format", _mysql),
    "postgresql": ("psycopg", "metadata-postgresql", "format", _postgresql),
    "sqlserver": ("pyodbc", "metadata-sqlserver", "qmark", _sqlserver),
    "sqlazure": ("pyodbc", "metadata-sqlserver", "qmark", _sqlserver),
    "oracle": ("oracledb", "metadata-oracle", "numeric", _oracle),
    "firebird": ("firebird.driver", "metadata-firebird", "qmark", _firebird),
    "db2": ("ibm_db_dbi", "metadata-db2", "qmark", _db2),
}


def connect_catalog(provider: str, connection_string: str, fallback_database: str = "") -> tuple:
    """Open the optional driver and return its connection, marker style and catalog name."""
    module, extra, style, open_driver = _DRIVERS[provider]
    try:
        driver = import_module(module)
    except (ImportError, OSError) as error:
        raise CatalogError(f"Install the [{extra}] extra and its client libraries to use {provider}") from error
    options = {} if provider == "postgresql" and connection_string.casefold().startswith(("postgresql://", "postgres://")) else (
        connection_options(connection_string)
    )
    database = _get(options, "database", "initialcatalog", "dbname") or fallback_database
    try:
        connection = open_driver(driver, connection_string, options, database)
    except CatalogError:
        raise
    except Exception as error:
        raise CatalogError(f"Unable to open the {provider} database connection") from error
    return connection, style, database
