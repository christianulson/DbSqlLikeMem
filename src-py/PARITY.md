# Matriz de paridade C# -> Python

Status: `ok` implementado e testado, `parcial` cobre o caminho principal mas nao
todas as variacoes, `pendente` ainda nao portado.

## Nucleo

| Recurso C# | Python nativo | Status |
| --- | --- | --- |
| Parser de `SELECT`/`INSERT`/`UPDATE`/`DELETE` | `engine/parser.py` | ok |
| `CREATE TABLE`, `DROP TABLE`, `ALTER TABLE` | `engine/executor.py` | ok |
| Constraints (`PK`, `UNIQUE`, `FK`, `CHECK`) | `engine/models.py` | ok |
| Identity e defaults | `engine/models.py` | ok |
| Views e `CREATE OR REPLACE VIEW` | `engine/models.py` | ok |
| Indexes e unique indexes | `engine/models.py` | ok |
| Tabelas temporarias por conexao | `engine/connection.py` | ok |
| Sequences (`NEXT VALUE FOR`, `nextval`, `currval`, `setval`, `NEXTVAL`, `GEN_ID`) | `engine/executor.py` | ok |
| Transacoes por snapshot e savepoints | `engine/connection.py` | ok |
| `UNION`/`INTERSECT`/`EXCEPT` | `engine/executor.py` | ok |
| CTEs e `WITH RECURSIVE` | `engine/executor.py` | ok |
| Subqueries escalares, `EXISTS`, `IN (SELECT)` | `engine/executor.py` | ok |
| Window functions principais | `engine/executor.py` | ok |
| JSON operators, funcoes e `->`/`->>` | `engine/executor.py` | ok |
| `JSON_TABLE`, `OPENJSON`, `STRING_SPLIT`, `FOR JSON` | `engine/executor.py` | ok |
| `PIVOT` / `UNPIVOT` | `engine/executor.py` | ok |
| `APPLY`, `MATCH AGAINST`, `REGEXP` | `engine/executor.py` | ok |
| Triggers AFTER INSERT/UPDATE/DELETE | `engine/executor.py` | ok |
| `EXECUTE BLOCK` com variaveis, `IF`, `WHILE`, `FOR`, `SELECT INTO` | `engine/procedural.py` | ok |
| `EXECUTE STATEMENT INTO` | `engine/procedural.py` | ok |
| `ALTER FUNCTION` | `engine/executor.py` | ok |
| Particionamento RANGE/LIST/HASH com routing, `PARTITION (...)`, coluna direta e expressao `YEAR(col)` | `engine/models.py`, `engine/parser.py` | ok |
| Funcoes temporais `YEAR`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND`, `EXTRACT(unit FROM expr)` e literais `DATE`/`TIME`/`TIMESTAMP` | `engine/executor.py`, `engine/parser.py` | ok |
| Catalogo de funcoes textuais compartilhadas e temporais/texto por provider | `engine/provider_functions.py` | ok |
| `INTERVAL` em `DATE_ADD`/`DATE_SUB`/`ADDDATE`/`SUBDATE` | `engine/ast.py`, `engine/parser.py`, `engine/provider_functions.py` | ok |
| Formatos de `TO_CHAR`, `DATE_FORMAT`, `TIME_FORMAT`, `STR_TO_DATE`, `FROM_UNIXTIME`, `FROM_DAYS`, `GET_FORMAT` e `CONVERT_TZ` | `engine/provider_functions.py` | ok |
| JSON (`ISJSON`, `JSON_PRETTY`, `JSON_QUOTE`, `JSON_UNQUOTE`, `JSON_KEYS`, `JSON_CONTAINS`, `JSON_CONTAINS_PATH`, `JSON_SET`, `JSON_REMOVE`, `JSON_SEARCH`, `JSONB_EXTRACT`, `JSON_DATAGUIDE`, `JSON_TRANSFORM`, `REGEXP_SPLIT_TO_ARRAY`, `STRING_TO_ARRAY`) e binario/compressao/hash (`HEX`, `UNHEX`, `TO_HEX`, `BIT_COUNT`, `CRC32`, `COMPRESS`, `UNCOMPRESS`) | `engine/provider_functions.py` | ok |
| Funcoes tabulares JSON (`JSON_EACH`, `JSONB_EACH`, `JSON_TREE`, `JSONB_TREE`) | `engine/parser.py`, `engine/executor.py` | ok |
| UUID/rede (`UUID`, `UUID_SHORT`, `IS_UUID`, `CHAR_TO_UUID`, `UUID_TO_CHAR`, `GEN_UUID`, `INET_ATON`, `INET_NTOA`, `INET6_ATON`, `INET6_NTOA`, `IS_IPV4`, `IS_IPV6`, `IS_IPV4_COMPAT`, `IS_IPV4_MAPPED`) | `engine/provider_functions.py` | ok |
| Arrays PostgreSQL/DB2: literal `ARRAY[...]`/multidimensional, coluna `TIPO[]`, cast textual `{...}`, dimensoes por eixo (`ARRAY_LENGTH`, `ARRAY_UPPER`, `ARRAY_DIMS`, `ARRAY_NDIMS`), `ARRAY_POSITION`, `ARRAY_POSITIONS`, `ARRAY_TO_STRING`, `ARRAY_TO_JSON`, `ARRAY_APPEND`, `ARRAY_PREPEND`, `ARRAY_CAT`, `ARRAY_REMOVE`, `ARRAY_REPLACE`, `CARDINALITY` | `engine/ast.py`, `engine/parser.py`, `engine/db_types.py`, `engine/provider_functions.py` | ok |
| XML (`EXTRACTVALUE`, `UPDATEXML`, `XML*`) com o mesmo retorno nulo do mock C# | `engine/provider_functions.py` | ok |
| Criptografia MySQL (`AES_ENCRYPT`/`AES_DECRYPT`, `DES_ENCRYPT`/`DES_DECRYPT` com DES ECB/PKCS#7 real, `ENCODE`/`DECODE`, `ENCRYPT`) com gating de versao | `engine/_des.py`, `engine/provider_functions.py` | ok |
| Funcoes de sistema (`VERSION`, `DATABASE`, `SCHEMA`, `CONNECTION_ID`, `USER`, `CURRENT_USER`, `SESSION_USER`, `SYSTEM_USER`) | `engine/executor.py` | ok |
| Funcoes numericas compartilhadas (`BIN`, `ACOS`, `ASIN`, `ATAN`, `ATAN2`, `COS`, `COSH`, `COT`, `DEGREES`, `RADIANS`, `EXP`, `LN`, `LOG`, `LOG10`, `LOG2`, `PI`, `RAND`, `SIN`, `SINH`, `TAN`, `TANH`, `ACOSH`, `ASINH`, `ATANH`) | `engine/provider_functions.py` | ok |
| Agregados estatisticos/bitwise (`STDDEV*`, `VARIANCE*`, `VAR*`, `BIT_AND`, `BIT_OR`, `BIT_XOR`, `BOOL_AND`, `BOOL_OR`, `MEDIAN`, `ANY_VALUE`, `CORR`, `COVAR_*`, `REGR_*`, `APPROX_*`, `STATS_*`) | `engine/executor.py` | ok |
| Agregados de string/JSON (`STRING_AGG`, `GROUP_CONCAT`, `LISTAGG`, `LIST`, `JSON_ARRAYAGG`, `JSON_AGG`, `JSONB_AGG`, `JSON_OBJECTAGG`, `JSON_GROUP_OBJECT`, `ARRAY_AGG`, `COLLECT`) | `engine/executor.py` | ok |
| `PERCENTILE`, `PERCENTILE_CONT`, `PERCENTILE_DISC` e `CHECKSUM_AGG` | `engine/executor.py` | ok |
| Formatacao (`FORMAT` numerico MySQL, mascaras `N/F/D/X/E/custom`, datas .NET customizadas e padrao (`d`, `D`, `t`, `T`, `f`, `F`, `g`, `G`, `s`, `u`, `o`, `R`) com culturas `en-US`, `pt-BR`, `de-DE`, `fr-FR`, `ru-RU`, `de-CH`, `ja-JP`, `th-TH`, `ar-SA` (Hijri), `fa-IR` (persa), `he-IL` (hebraico) e eras japonesas, `PRINTF`, `FORMAT_BYTES`, `FORMAT_PICO_TIME`) | `engine/provider_functions.py` | ok |
| Utilitarios comuns/MySQL/SQL Server (`CHR`, `DATALENGTH`, `ISNUMERIC`, `ISDATE`, `LCM`, `DIV`, `ELT`, `MAKE_SET`, `EXPORT_SET`, `HEXTORAW`, `RAWTOHEX`, `FORMATMESSAGE`, `CONV`, `MAKE_DATE`, `MAKE_TIME`, `MAKE_TIMESTAMP`, `EOMONTH`, `JULIANDAY`) | `engine/provider_functions.py` | ok |
| Metadata SQL Server (`DB_ID`, `DB_NAME`, `OBJECT_ID`/`OBJECT_NAME`/`OBJECTPROPERTY` para tabelas/views/procedures/funcoes, `COLUMNPROPERTY`, `COL_LENGTH`, `COL_NAME`, `SCHEMA_*`, `USER_*`, `SUSER_*`, `SERVERPROPERTY`, `DATABASEPROPERTYEX`, `TYPE_ID`/`TYPE_NAME`, `TYPEPROPERTY`, `CONTEXT_INFO`, `SESSION_CONTEXT`, `HOST_ID`/`HOST_NAME`, `IS_MEMBER`/`IS_ROLEMEMBER`/`IS_SRVROLEMEMBER`, `SESSION_ID`, `XACT_STATE`, `CURRENT_TRANSACTION_ID`, `GETANSINULL`, `GROUPING*`, `SESSIONPROPERTY`, propriedades adicionais de `OBJECTPROPERTY`/`COLUMNPROPERTY`/`TYPEPROPERTY`/`SERVERPROPERTY`/`DATABASEPROPERTYEX`) | `engine/executor.py` | ok |
| Metadata Oracle/DB2 (`SYS_CONTEXT`, `USERENV`, `ORA_INVOKING_USER`, `ORA_INVOKING_USERID`) | `engine/executor.py` | ok |
| Regex (`REGEXP_LIKE`, `REGEXP_MATCH`, `REGEXP_REPLACE`, `REGEXP_SUBSTR`, `REGEXP_INSTR`, `REGEXP_COUNT`) | `engine/provider_functions.py` | ok |
| Plataforma/NLS (`NLS_*`, `NLSSORT`, `APPLOCK_MODE`, `APPLOCK_TEST`, `FILE_*`, `GET_FILESTREAM_TRANSACTION_CONTEXT`, `CHECKSUM`, `BINARY_CHECKSUM`, `ORA_HASH`, `STANDARD_HASH`, `NEWID`, `SQUARE`, `REMAINDER`, `WIDTH_BUCKET`, `STR`, `TYPEOF`, `UNIXEPOCH`, `FROM_TZ`, `TO_DSINTERVAL`, `TO_YMINTERVAL`, `DECOMPRESS`, `LNNVL`, `MAKE_INTERVAL`, `DEPTH`, `DEREF`, `DUMP`, `EXISTSNODE`, `LIKELY`/`UNLIKELY`/`LIKELIHOOD`, `CONTAINS`/`FREETEXT`/`MATCH_AGAINST`, `ROW_COUNT`/`FOUND_ROWS`, rede (`HOST`, `HOSTMASK`, `NETMASK`, `NETWORK`, `MASKLEN`, `INET_SAME_FAMILY`), conversao/intervalo (`VALIDATE_CONVERSION`, `NEW_TIME`, `NUMTODSINTERVAL`, `NUMTOYMINTERVAL`, `TIMEDIFF`, `DATETIMEOFFSETFROMPARTS`), `MEMBER_OF`, `NORMALIZE`, `MIN_SCALE`, `CHARSET`, `COLLATION`, `COERCIBILITY`, `UNISTR`, `TO_ASCII`, fuso horario (`SWITCHOFFSET`, `TODATETIMEOFFSET`, `DATEPART`/`DATENAME` com `tz`/`tzoffset`, `SYS_EXTRACT_UTC`, `TO_TIMESTAMP_TZ`), `DATALENGTH`, `CHR`, `AGE`, `PARSE_IDENT`, `MAKE_TIMESTAMPTZ`, `QUOTE`, `ORD`, `NANVL`, `ERROR_*`, `SCN_*`, `TO_BINARY_DOUBLE`/`TO_BINARY_FLOAT`) com testes de comportamento e de stubs equivalentes ao C# | `engine/provider_functions.py`, `engine/executor.py` | ok |
| Mascaras numericas de `TO_CHAR` (`9999D00`, `FM`, separadores), `TO_NUMBER`/`DEC` com `D`/`G`/parenteses e timezone real (`TZH`, `TZM`, `TZR`, `TZD`, `TZH:TZM`) | `engine/provider_functions.py` | ok |
| Timing estilo MiniProfiler (`Profiler`, `ProfiledConnection`, passos e metricas) | `engine/profiler.py` | ok |
| Pruning de particao por `=`, `<>`, `IN`, `NOT IN`, `BETWEEN`, `NOT BETWEEN`, comparacoes, `LIKE`, `REGEXP`, `IS NULL`/`IS NOT NULL`, `CAST`, `UPPER`/`LOWER`, colunas qualificadas, parametros e `AND`/`OR`/`NOT` | `engine/executor.py` | ok |
| `MERGE` com clausulas ordenadas, condicoes por clausula, `UPDATE`/`DELETE`/`INSERT`/`DO NOTHING`, `WHEN NOT MATCHED BY SOURCE`/`BY TARGET` e fonte por subquery | `engine/parser.py`, `engine/executor.py` | ok |
| `ON CONFLICT` / `ON DUPLICATE KEY UPDATE` | `engine/executor.py` | ok |
| `RETURNING` | `engine/executor.py` | ok |
| `INSERT ... SELECT` / `DEFAULT VALUES` | `engine/executor.py` | ok |
| `UPDATE ... FROM` / `DELETE ... USING` | `engine/executor.py` | ok |
| Procedures e funcoes armazenadas | `engine/routines.py` | ok |
| Batches, `nextset`, `execute_batch`, `executescript` | `engine/connection.py` | ok |
| Planos e metricas | `engine/connection.py` | ok |
| Mensagens localizadas pt/en/es/fr/it/de | `engine/messages.py` | ok |
| Rotinas com `LEAVE`, `EXCEPTION` nomeada/mensagem, `WHEN ... DO`, `WHEN SQLCODE`/`SQLSTATE`/`GDSCODE`, `SQLERRM` | `engine/procedural.py` | ok |
| Interceptacao nativa | `engine/interception.py` | ok |
| SQLAlchemy | `engine/integrations.py` | ok |
| CLI, gerador local e catalogo | `cli.py`, `generator.py`, `catalog_generator.py` | ok |

## Providers

| Provider | Versoes | Status |
| --- | --- | --- |
| SQLite | 3.24-3.51 | ok |
| MySQL | 3.0-8.4 | ok |
| MariaDB | 10.3-11.0 | ok |
| PostgreSQL/Npgsql | 6-17 | ok |
| SQL Server | 7-2022 | ok |
| SQL Azure | 100-170 | ok |
| Oracle | 7-23 | ok |
| Firebird | 2.1-5.0 | ok |
| Db2 | 8-11 | ok |

## Recursos por provider ainda pendentes

- Calendários exóticos além dos cobertos (hebraico, islâmico, persa, budista, japonês).
- Integrações .NET específicas (Dapper, EF Core, NHibernate, UI) são N/A no runtime Python; os equivalentes são SQLAlchemy e DB-API, já cobertos.

## Ferramentas e integracoes

| Area C# | Python | Status |
| --- | --- | --- |
| Dapper/EF Core/LinqToDB/NHibernate | N/A em Python | - |
| SQLAlchemy | `dbsqllikemem.engine.integrations` | ok |
| xUnit/MSTest | `unittest`/pytest | ok |
| MiniProfiler | `engine.profiler` e `engine.metrics` | ok |
| Explorer/metadata bridge/benchmark | CLI, gerador, `apply_catalog_object`, benchmark e metadata bridge (`render-fixture`) aceitam motor nativo | ok |
| Extensoes VS/VS Code | N/A | - |
| Comparacao automatizada do catalogo C# x nativo | `src-py/tools/catalog_audit.py` | ok |

## Testes

- `src-py/code/tests/test_engine_native.py`: 49 casos do motor nativo.
- `src-py/code/tests/test_engine_fidelity.py`: 63 cenarios por categoria C#.
- Suite do motor: 112 casos. Suite completa de `code/tests`: 203 casos.
- Extensoes (Explorer/metadata bridge): 22 casos. Benchmark: 1 caso.
- `tools/catalog_audit.py`: 449 funcoes C#, 592 nomes nativos, **0 ausentes**.
  A auditoria prova cobertura de nomes; o comportamento e verificado caso a caso
  pelos testes de fidelidade por provider.

## Como executar

```powershell
py -m unittest discover -s .\src-py\code\tests -p "test_engine_*.py"
py -m unittest discover -s .\src-py\code\tests -p "test_*.py"
py -m unittest discover -s .\src-py\extensions\tests -p "test_*.py"
py -m unittest discover -s .\src-py\benchmark\tests -p "test_*.py"
```

Para usar o motor nativo pela API publica:

```python
from dbsqllikemem import Database

with Database("postgresql", 17, engine="native") as database:
    with database.session() as connection:
        connection.execute("SELECT 1")
```

A API antiga continua disponivel sem `engine` para compatibilidade.
