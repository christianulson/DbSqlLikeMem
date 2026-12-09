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
| Indexes, unique indexes e indices funcionais por expressao | `engine/models.py`, `engine/parser.py`, `engine/executor.py` | ok |
| Tabelas temporarias por conexao | `engine/connection.py` | ok |
| Sequences (`NEXT VALUE FOR`, `nextval`, `currval`, `setval`, `NEXTVAL`, `GEN_ID`) | `engine/executor.py` | ok |
| Transacoes por snapshot e savepoints, tabelas temporarias por conexao e release por provider | `engine/connection.py` | ok |
| `UNION`/`INTERSECT`/`EXCEPT` com `ALL` (multiset), `UNION` deduplicando o acumulado, precedencia de `INTERSECT`, `ORDER BY` por ordinal/nome e `LIMIT`/`OFFSET` apos o composto | `engine/executor.py` | ok |
| CTEs e `WITH RECURSIVE` (recursiva, aninhada, reutilizada e CTE com `UNION`) | `engine/executor.py` | ok |
| Subqueries escalares, `EXISTS`, `IN (SELECT)` | `engine/executor.py` | ok |
| Window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST` com peer groups, `NTILE`, `LAG`/`LEAD` com offset/default, `FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE`, agregados `OVER` com frames `ROWS`/`RANGE`) e validacao de offset/bucket/nth positivos | `engine/executor.py` | ok |
| JSON operators, funcoes e `->`/`->>` | `engine/executor.py` | ok |
| `JSON_TABLE`, `OPENJSON`, `STRING_SPLIT`, `FOR JSON` | `engine/executor.py` | ok |
| `PIVOT` / `UNPIVOT` com multiagregado, aliases e `INCLUDE NULLS` | `engine/executor.py` | ok |
| `APPLY`, `MATCH AGAINST`, `REGEXP` | `engine/executor.py` | ok |
| Triggers AFTER/BEFORE/INSTEAD OF INSERT/UPDATE/DELETE com `WHEN`, multi-row, ordem de criacao, `IF NOT EXISTS`, `CREATE OR ALTER`, `ALTER`, `RECREATE` e `DROP TRIGGER IF EXISTS` | `engine/executor.py`, `engine/parser.py` | ok |
| `EXECUTE BLOCK` com variaveis, `IF`, `WHILE`, `FOR`, `SELECT INTO` | `engine/procedural.py` | ok |
| `EXECUTE STATEMENT INTO` | `engine/procedural.py` | ok |
| `ALTER FUNCTION` | `engine/executor.py` | ok |
| Particionamento RANGE/LIST/HASH com routing, `PARTITION (...)`, coluna direta e expressao `YEAR(col)` | `engine/models.py`, `engine/parser.py` | ok |
| Funcoes temporais `YEAR`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND`, `EXTRACT(unit FROM expr)` e literais `DATE`/`TIME`/`TIMESTAMP` | `engine/executor.py`, `engine/parser.py` | ok |
| Catalogo de funcoes textuais compartilhadas e temporais/texto por provider | `engine/provider_functions.py` | ok |
| `INTERVAL` em `DATE_ADD`/`DATE_SUB`/`ADDDATE`/`SUBDATE` | `engine/ast.py`, `engine/parser.py`, `engine/provider_functions.py` | ok |
| Funcoes temporais MySQL/Oracle/DB2 (`MAKEDATE`, `MAKETIME`/`SEC_TO_TIME` como `TimeSpan`, `TIME_TO_SEC`, `ADDTIME`/`SUBTIME`, `PERIOD_ADD`/`PERIOD_DIFF` com validacao de mes, `LAST_DAY`, `NEXT_DAY` com abreviacoes e normalizacao de data, `MONTHS_BETWEEN` com sinal esquerda-direita, `MIDNIGHT_SECONDS`, `WEEKOFYEAR`/`YEARWEEK` ISO, `ADD_HOURS`/`ADD_MINUTES`/`ADD_SECONDS`/`ADD_YEARS` DB2) | `engine/provider_functions.py` | ok |
| Formatos de `TO_CHAR`, `DATE_FORMAT`, `TIME_FORMAT`, `STR_TO_DATE`, `FROM_UNIXTIME`, `FROM_DAYS`, `GET_FORMAT` e `CONVERT_TZ` com bordas verificadas (`FROM_UNIXTIME` invalido/format vazio, offsets `UTC`/`GMT`/`SYSTEM`/`±HH:MM`) | `engine/provider_functions.py` | ok |
| JSON (`ISJSON`, `JSON_VALID`, `JSON_TYPE`, `JSON_LENGTH`, `JSON_EXTRACT`/`JSON_VALUE`/`JSON_QUERY`, `JSON_PRETTY`, `JSON_QUOTE`, `JSON_UNQUOTE`, `JSON_KEYS`, `JSON_CONTAINS` com contencao profunda, `JSON_CONTAINS_PATH`, `JSON_SET`, `JSON_REMOVE`, `JSON_SEARCH`, `JSONB_EXTRACT`, `JSON_DATAGUIDE`, `JSON_TRANSFORM`, `REGEXP_SPLIT_TO_ARRAY`, `STRING_TO_ARRAY`) com tipos/escaping alinhados ao C# (OBJECT/ARRAY/INTEGER/DOUBLE/BOOLEAN/NULL, `\u00XX`, pretty 2 espacos) e binario/compressao/hash (`HEX`, `UNHEX`, `TO_HEX`, `BIT_COUNT`, `CRC32`, `COMPRESS`, `UNCOMPRESS`) | `engine/provider_functions.py`, `engine/executor.py` | ok |
| Funcoes tabulares JSON (`JSON_EACH`, `JSONB_EACH`, `JSON_TREE`, `JSONB_TREE`) | `engine/parser.py`, `engine/executor.py` | ok |
| UUID/rede (`UUID`, `UUID_SHORT`, `IS_UUID`, `CHAR_TO_UUID`, `UUID_TO_CHAR`, `GEN_UUID`, `INET_ATON`, `INET_NTOA`, `INET6_ATON`, `INET6_NTOA`, `IS_IPV4`, `IS_IPV6`, `IS_IPV4_COMPAT`, `IS_IPV4_MAPPED`) | `engine/provider_functions.py` | ok |
| Arrays PostgreSQL/DB2: literal `ARRAY[...]`/multidimensional, coluna `TIPO[]`, cast textual `{...}`, dimensoes por eixo (`ARRAY_LENGTH`, `ARRAY_UPPER`, `ARRAY_DIMS`, `ARRAY_NDIMS`), `ARRAY_POSITION`, `ARRAY_POSITIONS`, `ARRAY_TO_STRING`, `ARRAY_TO_JSON`, `ARRAY_APPEND`, `ARRAY_PREPEND` (ordem `elemento, array`), `ARRAY_CAT`, `ARRAY_REMOVE`, `ARRAY_REPLACE`, `CARDINALITY`, preservando elementos `NULL` em append/prepend/remove/replace/position | `engine/ast.py`, `engine/parser.py`, `engine/db_types.py`, `engine/provider_functions.py` | ok |
| XML (`EXTRACTVALUE`, `UPDATEXML`, `XML*`) com o mesmo retorno nulo do mock C# | `engine/provider_functions.py` | ok |
| Criptografia MySQL (`AES_ENCRYPT`/`AES_DECRYPT`, `DES_ENCRYPT`/`DES_DECRYPT` com DES ECB/PKCS#7 real, `ENCODE`/`DECODE`, `ENCRYPT`) com gating de versao, chaves XOR zero-padded/recicladas e hash SHA-256 de salt+texto | `engine/_des.py`, `engine/provider_functions.py` | ok |
| Funcoes de sistema (`VERSION`, `DATABASE`, `SCHEMA`, `CONNECTION_ID`, `USER`, `CURRENT_USER`, `SESSION_USER`, `SYSTEM_USER`) | `engine/executor.py` | ok |
| Funcoes numericas compartilhadas (`BIN`, `ACOS`, `ASIN`, `ATAN`, `ATAN2`, `COS`, `COSH`, `COT`, `DEGREES`, `RADIANS`, `EXP`, `LN`, `LOG`, `LOG10`, `LOG2`, `PI`, `RAND`, `SIN`, `SINH`, `TAN`, `TANH`, `ACOSH`, `ASINH`, `ATANH`) | `engine/provider_functions.py` | ok |
| Agregados estatisticos/bitwise (`STDDEV*`, `STDEV` amostral, `VARIANCE*`, `VAR*`, `BIT_AND`, `BIT_OR`, `BIT_XOR`, `BOOL_AND`, `BOOL_OR`, `EVERY`, `MEDIAN`, `ANY_VALUE`, `CV`, `CORR`, `COVAR_*`, `REGR_*`, `APPROX_*`, `STATS_*`) | `engine/executor.py` | ok |
| Agregados de string/JSON (`STRING_AGG`, `GROUP_CONCAT`, `LISTAGG`, `LIST`, `JSON_ARRAYAGG`, `JSON_AGG`, `JSONB_AGG`, `JSON_OBJECTAGG`, `JSON_GROUP_OBJECT`, `ARRAY_AGG`, `COLLECT`) | `engine/executor.py` | ok |
| `PERCENTILE`, `PERCENTILE_CONT`, `PERCENTILE_DISC` e `CHECKSUM_AGG` com componentes por tipo (float/decimal/data/string) iguais ao `CHECKSUM` escalar | `engine/executor.py` | ok |
| Formatacao (`FORMAT` numerico MySQL, mascaras `N/F/D/X/E/custom`, datas .NET customizadas e padrao (`d`, `D`, `t`, `T`, `f`, `F`, `g`, `G`, `s`, `u`, `o`, `R`) com culturas `en-US`, `pt-BR`, `de-DE`, `fr-FR`, `ru-RU`, `de-CH`, `ja-JP`, `th-TH`, `ar-SA` (Hijri/UmAlQura), `fa-IR` (persa), `he-IL` (gregoriano) e eras por cultura, `PRINTF`, `FORMAT_BYTES`, `FORMAT_PICO_TIME`) | `engine/provider_functions.py` | ok |
| Utilitarios comuns/MySQL/SQL Server (`CHR`, `DATALENGTH`, `ISNUMERIC`, `ISDATE`, `LCM`, `DIV`, `ELT`, `MAKE_SET`, `EXPORT_SET`, `HEXTORAW`, `RAWTOHEX`, `FORMATMESSAGE`, `CONV`, `MAKE_DATE`, `MAKE_TIME`, `MAKE_TIMESTAMP`, `EOMONTH`, `JULIANDAY`) | `engine/provider_functions.py` | ok |
| Metadata SQL Server (`DB_ID`, `DB_NAME`, `OBJECT_ID`/`OBJECT_NAME`/`OBJECTPROPERTY` para tabelas/views/procedures/funcoes, `COLUMNPROPERTY` por id ou nome, `COL_LENGTH` com nome qualificado/colchetes, `COL_NAME`, `SCHEMA_*`, `USER_*`, `SUSER_*`, `SERVERPROPERTY`, `DATABASEPROPERTYEX`, `TYPE_ID`/`TYPE_NAME` completos, `TYPEPROPERTY` com precisao por tipo, `CONTEXT_INFO`, `SESSION_CONTEXT`, `HOST_ID`/`HOST_NAME`, `IS_MEMBER`/`IS_ROLEMEMBER` com `DB_OWNER`/`DB_DATAREADER` variando entre SQL Server e SQL Azure, `IS_SRVROLEMEMBER`, `SESSION_ID`, `XACT_STATE`, `CURRENT_TRANSACTION_ID`, `GETANSINULL`, `GROUPING*`, `SESSIONPROPERTY`, propriedades adicionais de `OBJECTPROPERTY`/`COLUMNPROPERTY`/`TYPEPROPERTY`/`SERVERPROPERTY`/`DATABASEPROPERTYEX`) | `engine/executor.py` | ok |
| Sistema PostgreSQL/Firebird (`CURRENT_DATABASE`/`CURRENT_CATALOG`, `CURRENT_ROLE`, `CURRENT_USER`, `CURRENT_SCHEMAS`, `CURRENT_SETTING`, `CURRENT_SCHEMA`, `GEN_UUID`, `CURRENT_*` do Firebird) e SQL Server (`TRY_CONVERT`/`TRY_CAST`, `GROUP_ID`, `LENGTH` de blob/binario, `CURRENT_REQUEST_ID`, `SESSION_USER`, `LAST_INSERT_ID`/`SCOPE_IDENTITY`) | `engine/executor.py`, `engine/parser.py` | ok |
| Metadata Oracle/DB2 (`SYS_CONTEXT`, `USERENV`, `ORA_INVOKING_USER`, `ORA_INVOKING_USERID`) | `engine/executor.py` | ok |
| Regex (`REGEXP_LIKE`, `REGEXP_MATCH`, `REGEXP_REPLACE`, `REGEXP_SUBSTR`, `REGEXP_INSTR`, `REGEXP_COUNT`) com posicao, ocorrencia, `return_option` e `match_type` por provider (MySQL case-insensitive por padrao; Oracle/DB2 case-sensitive; flags PostgreSQL) | `engine/provider_functions.py` | ok |
| Plataforma/NLS (`NLS_*`, `NLSSORT`, `APPLOCK_MODE`, `APPLOCK_TEST`, `FILE_*`, `GET_FILESTREAM_TRANSACTION_CONTEXT`, `CHECKSUM`, `BINARY_CHECKSUM`, `ORA_HASH`, `STANDARD_HASH`, `NEWID`, `SQUARE`, `REMAINDER`, `WIDTH_BUCKET`, `STR`, `TYPEOF`, `ZEROBLOB`, `UNIXEPOCH`, `FROM_TZ`, `TO_DSINTERVAL`, `TO_YMINTERVAL`, `COMPRESS`/`DECOMPRESS`, `LNNVL`, `MAKE_INTERVAL`, `DEPTH`, `DEREF`, `DUMP`, `EXISTSNODE`, `LIKELY`/`UNLIKELY`/`LIKELIHOOD`, `CONTAINS`/`FREETEXT`/`MATCH_AGAINST`, `ROW_COUNT`/`FOUND_ROWS`, rede (`HOST`, `HOSTMASK`, `NETMASK`, `NETWORK`, `MASKLEN`, `INET_SAME_FAMILY`), conversao/intervalo (`VALIDATE_CONVERSION`, `NEW_TIME`, `NUMTODSINTERVAL`, `NUMTOYMINTERVAL`, `TIMEDIFF`, `DATETIMEOFFSETFROMPARTS`), `MEMBER_OF`, `NORMALIZE`, `MIN_SCALE`, `CHARSET`, `COLLATION`, `COERCIBILITY`, `UNISTR`, `TO_ASCII`, fuso horario (`SWITCHOFFSET`, `TODATETIMEOFFSET`, `DATEPART`/`DATENAME` com `tz`/`tzoffset`, `SYS_EXTRACT_UTC`, `TO_TIMESTAMP_TZ`), `DATALENGTH`, `CHR`, `AGE`, `PARSE_IDENT`, `PARSENAME`, `MAKE_TIMESTAMPTZ`, `QUOTE`, `ORD`, `NANVL`, `ERROR_*`, `SCN_*`, `TO_BINARY_DOUBLE`/`TO_BINARY_FLOAT`, `STRFTIME`, `STRING_ESCAPE`) com testes de comportamento e de stubs equivalentes ao C# | `engine/provider_functions.py`, `engine/executor.py` | ok |
| "Agora" temporal por provider (UTC em SQLite/SQL Server/SQL Azure/PostgreSQL/MySQL/MariaDB/Db2; local em Oracle/Firebird), incluindo `CURRENT_*`, `GETDATE`, `SYSDATE`, `SYSTIMESTAMP`, `SYSUTCDATETIME`, `SYSDATETIMEOFFSET`, `STATEMENT_TIMESTAMP`, `TRANSACTION_TIMESTAMP`, `CLOCK_TIMESTAMP` | `engine/executor.py` | ok |
| Utilitarios de texto/numéricos (`ASCII`/`CHAR`, `LEFT`/`RIGHT`, `LPAD`/`RPAD`, `STUFF`, `CHARINDEX`/`PATINDEX`, `QUOTENAME`, `SOUNDEX`/`DIFFERENCE`, `TRANSLATE`, `SPLIT_PART`/`SUBSTRING_INDEX`, `BIT_LENGTH`/`OCTET_LENGTH`, `BIN`/`DIV`, `MD5`/`SHA1`/`SHA2`, `INITCAP`/`NLS_INITCAP`, `RAND(seed)` com sequencia .NET/SQL Server, `CONV`, `ELT`/`MAKE_SET`/`EXPORT_SET`, `MOD` com sinal do dividendo, `ROUND`/`TRUNC` away-from-zero/truncado, `POWER`/`SQRT`, `GREATEST`/`LEAST` com `NULL`) com bordas verificadas contra o C# | `engine/provider_functions.py`, `engine/executor.py` | ok |
| Familia Oracle/DB2 (`ASCIISTR`, `BIN_TO_NUM`, `BITAND`/`BITOR`/`BITXOR`/`BITNOT`/`BITANDNOT`, `CHARTOROWID`, `COMPOSE`/`DECOMPOSE`, `DBTIMEZONE`, `EMPTY_BLOB`/`EMPTY_CLOB`/`EMPTY_DBCLOB`/`EMPTY_NCLOB`, `TRUNC`, `NVL`/`NVL2`, `MAKE_REF`, `RATIO_TO_REPORT`, `SYS_*`, `SCN_*`, `TO_APPROX_*`, analytics/cluster/prediction e XML Oracle/DB2) com stubs `NULL` equivalentes ao C# | `engine/provider_functions.py`, `engine/executor.py`, `tests/test_engine_fidelity.py` | ok |
| MySQL/MariaDB (`BENCHMARK`, `FIELD`, `FIND_IN_SET`, `FROM_BASE64`/`TO_BASE64`, `STRCMP`, `UUID_TO_BIN`/`BIN_TO_UUID`, `WEIGHT_STRING`, `JSON_INSERT`/`JSON_REPLACE`/`JSON_APPEND`/`JSON_ARRAY_APPEND`/`JSON_ARRAY_INSERT`/`JSON_MERGE*`/`JSON_DEPTH`/`JSON_OVERLAPS`/`JSON_STORAGE_SIZE`, `EXTRACTVALUE`/`UPDATEXML` com validacao de aridade) | `engine/provider_functions.py` | ok |
| Metadados e stubs SQL Server/SQL Azure (`ASSEMBLYPROPERTY`, `CERTENCODED`, `CERTPRIVATEKEY`, `CURSOR_STATUS`, `FULLTEXT*`, `HAS_PERMS_BY_NAME`, `INDEX*`, `MIN_ACTIVE_ROWVERSION`, `OBJECT_DEFINITION`, `PWD*`, `STATS_DATE`, `ROWCOUNT`/`ROWCOUNT_BIG`, `NEWSEQUENTIALID`, `PARSE`/`TRY_PARSE`, `DATETRUNC`, `ORIGINAL_DB_NAME`, `JSON_MODIFY`) | `engine/provider_functions.py`, `engine/executor.py`, `engine/parser.py` | ok |
| PostgreSQL JSON/JSONB (`TO_JSON*`, `ROW_TO_JSON`, `JSON_SCALAR`, `JSON_SERIALIZE`, `JSON_TYPEOF`, `JSON_ARRAY_LENGTH`, `JSON_BUILD_ARRAY`, `JSON_BUILD_OBJECT`, `JSON_EXTRACT_PATH*`, `JSON_STRIP_NULLS`, `JSONB_OBJECT`, `JSONB_SET*`, `JSONB_INSERT`, `JSONB_PRETTY`, `JSONB_PATH_*`, `CBRT`, `RANDOM`, `GEN_RANDOM_UUID`) | `engine/provider_functions.py` | ok |
| MariaDB dinamico (`LENGTHB`, `DECODE_ORACLE`, `NATURAL_SORT_KEY`, `SFORMAT`, `KDF` PBKDF2/HKDF, `TRIM_ORACLE`, `CRC32C`, `COLUMN_*`, `VECTOR`/`VEC_*`, `WSREP_*`, JSON compact/pretty/loose/normalize/equals/schema/intersect/filter/key-value) | `engine/provider_functions.py` | ok |
| Mascaras numericas de `TO_CHAR` (`9999D00`, `FM`, separadores), `TO_NUMBER`/`DEC` com `D`/`G`/parenteses e timezone real (`TZH`, `TZM`, `TZR`, `TZD`, `TZH:TZM`) | `engine/provider_functions.py` | ok |
| Timing estilo MiniProfiler (`Profiler`, `ProfiledConnection`, passos e metricas) | `engine/profiler.py` | ok |
| Pruning de particao por `=`, `<>`, `IN`, `NOT IN`, `BETWEEN`, `NOT BETWEEN`, comparacoes, `LIKE`, `REGEXP`, `IS NULL`/`IS NOT NULL`, `CAST`, `UPPER`/`LOWER`, colunas qualificadas, parametros e `AND`/`OR`/`NOT` | `engine/executor.py` | ok |
| `MERGE` com clausulas ordenadas, condicoes por clausula, `UPDATE`/`DELETE`/`INSERT`/`DO NOTHING`, `WHEN NOT MATCHED BY SOURCE`/`BY TARGET` e fonte por subquery | `engine/parser.py`, `engine/executor.py` | ok |
| `ON CONFLICT` / `ON DUPLICATE KEY UPDATE` | `engine/executor.py` | ok |
| `RETURNING` | `engine/executor.py` | ok |
| `INSERT ... SELECT` / `DEFAULT VALUES` | `engine/executor.py` | ok |
| `UPDATE ... FROM` / `DELETE ... USING` | `engine/executor.py` | ok |
| Procedures e funcoes armazenadas (contrato IN/OUT/return, callbacks retornando tupla/`ProcedureResult`, erros de parametro ausente/nulo, funcoes com defaults/aridade, corpo com `DECLARE`/`SET`/`IF`/`WHILE`, `CREATE OR REPLACE`, `CREATE OR ALTER`, `ALTER PROCEDURE`, `RECREATE PROCEDURE` e `DROP PROCEDURE`) | `engine/routines.py`, `engine/procedural.py`, `engine/parser.py` | ok |
| Batches, `nextset`, `execute_batch`, `executescript` | `engine/connection.py` | ok |
| Planos e metricas com correlation id, flags, band, cause group, delta e texto formatado | `engine/connection.py` | ok |
| Mensagens localizadas pt/en/es/fr/it/de | `engine/messages.py` | ok |
| Rotinas com `LEAVE`, `EXCEPTION` nomeada/mensagem, `WHEN ... DO`, `WHEN SQLCODE`/`SQLSTATE`/`GDSCODE`, `SQLERRM` | `engine/procedural.py` | ok |
| Interceptacao nativa | `engine/interception.py` | ok |
| SQLAlchemy Core, Inspector e `PRAGMA table_info`/`table_xinfo` | `engine/integrations.py`, `engine/executor.py` | ok |
| Introspeccao SQLite (`sqlite_master`, `sqlite_temp_master`, `index_list`, `index_info`, `foreign_key_list`, `database_list`, `LIKE ... ESCAPE`) | `engine/executor.py` | ok |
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

- Nenhuma pendencia funcional conhecida no escopo do motor SQL. A cobertura
  comportamental e incremental e cresce com os testes de fidelidade por provider.
- Calendarios nao-gregorianos padrao do .NET estao cobertos: `ar-SA` (UmAlQura),
  `fa-IR` (persa), `th-TH` (budista). `he-IL` e `ja-JP` usam o calendario
  gregoriano como padrao no runtime .NET e foram alinhados a ele; eras e nomes
  localizados seguem o `CultureInfo` correspondente.

## Escopo das integracoes .NET

Dapper, EF Core, NHibernate, LinqToDB e as extensoes VS/VS Code dependem do
runtime .NET e nao possuem equivalente 1:1 em Python. Eles nao fazem parte do
motor SQL simulado e nao sao objetos de migracao. O contrato coberto no lado
Python e:

- DB-API 2.0 (`connect`, cursor, `fetch*`, transacoes, `executemany`);
- SQLAlchemy (dialect/driver) como equivalente a Dapper/EF Core/NHibernate;
- CLI, Explorer, metadata bridge e benchmark como equivalentes das ferramentas
  de inspecao e geracao;
- MiniProfiler via `Profiler`/`ProfiledConnection`.

Assim, a compatibilidade avaliada e a do comportamento SQL e da API de acesso a
dados, nao a de frameworks especificos do ecossistema .NET.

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
| Inventario de cobertura funcional com trace de execucao real (teste, stub C# ou sintaxe documentada) | `src-py/tools/function_coverage.py --trace`, `src-py/FUNCTION_COVERAGE.md` | ok |

## Testes

- `src-py/code/tests/test_engine_native.py`: 50 casos do motor nativo.
- `src-py/code/tests/test_engine_fidelity.py`: 71 cenarios por categoria C#.
- `test_engine_provider_matrix.py`: 3 casos que executam o nucleo escalar,
  agregados e sequencias sob os 9 providers.
- `test_engine_parser_features.py`: 24 cenarios de sintaxe/dialeto portados dos
  testes C# (`TOP`, `FIRST`, `ROWS`, pseudo-tabelas, `INSERT/REPLACE ... SET`,
  upsert, `RETURNING`, `MERGE`, CTE recursiva, `MATERIALIZED`, ownership de
  sequence, `ALTER TABLE` invalido, indices/MERGE invalidos, `CREATE PROCEDURE
  ... CALL` com parametros IN/OUT e corpo procedural, `ALTER`/`CREATE OR ALTER`/
  `RECREATE`/`DROP PROCEDURE`, DDL de triggers com `ALTER`/`CREATE OR ALTER`/
  `RECREATE`/`DROP`, `EXECUTE BLOCK` com parametros default/`?`, `RETURNS` e
  `rowcount` de DML interno, procedures `RETURNS` com `SELECT INTO` e
  `FOR SELECT`, gating de feature por versao simulada e rejeicao por dialeto).
- `test_engine_core_features.py`: 12 cenarios de constraints, joins, grouping,
  `ROLLUP`/`GROUPING SETS`, set operations, subqueries, window frames, views,
  DDL, identity/defaults, `NULLS FIRST/LAST`, `COUNT(DISTINCT)`, agregados
  condicionais, `FILTER (WHERE ...)`, CTE com INSERT/UPDATE/DELETE,
  `UPDATE ... FROM`, `DELETE ... USING` e `INSERT ... SELECT`.
- `test_engine_transactions_native.py`: 8 cenarios de commit, rollback,
  savepoints, release por provider, redefinicao de savepoint, handles de
  transacao, isolamento, close, tabelas temporarias por conexao e validacao
  de nome de savepoint.
- `test_engine_plans.py`: 6 cenarios de historico de planos, warnings
  (`TABLE_SCAN`, `SORT_WITHOUT_LIMIT`, `UNBOUNDED_MUTATION`), recomendacoes,
  metricas, partition pruning e metadados (`risk_score`, `quality_grade`,
  `noise_score`, resumos, top actions, correlation id, cause group, delta e
  linhas formatadas en/pt/es/fr/it/de).
- `test_engine_integrations.py`: 13 cenarios do adaptador SQLAlchemy nativo e
  DB-API (DDL/DML parametrizado, rollback/commit, savepoint, sessao com
  `text()`, metadata Core, Inspector (`get_table_names`, `get_columns`,
  `get_indexes`, `get_foreign_keys`), estilos `?`/`%s`/`:named`,
  `executemany`, `description`/`rowcount`/`lastrowid`, `PRAGMA`
  (`table_info`, `table_xinfo`, `index_list`, `index_info`,
  `foreign_key_list`, `database_list`), `sqlite_master`, `LIKE ... ESCAPE`,
  interceptor/metricas e CLI `query --engine native`).
- `test_engine_ddl_scenarios.py`: 10 cenarios de indices UNIQUE, indices
  funcionais (`((UPPER(col)))` e unique com `LOWER`), CREATE OR
  REPLACE VIEW, lista de colunas de view, CREATE/DROP idempotente, ADD/DROP
  CONSTRAINT/COLUMN, RENAME COLUMN/TABLE, TRUNCATE, CTAS, `SELECT ... INTO`
  (SQL Server/SQL Azure/PostgreSQL) e funcoes de janela
  (`RANK`, `DENSE_RANK`, `NTILE`, `FIRST_VALUE`) em 8 providers.
- `test_engine_provider_scenarios.py`: 11 cenarios de JSON/OPENJSON,
  `JSON_TABLE` correlacionado, `CROSS APPLY`/`OUTER APPLY` correlacionados,
  `CROSS APPLY OPENJSON WITH`, `LATERAL`, PIVOT com `SUM`/`COUNT_BIG`/aliases
  e multiagregado, UNPIVOT com `INCLUDE NULLS`, FIRST/SKIP/FETCH, JSON do MySQL,
  arrays/JSONB, `ANY`/`ALL`, `DISTINCT ON` com multiplas colunas/limite no
  PostgreSQL, locking clauses (`FOR UPDATE`/`FOR SHARE`/`NOWAIT`/
  `SKIP LOCKED`/`LOCK IN SHARE MODE`), regressoes MySQL (charset introducer,
  predicado OR parentetizado e soft-delete com flag Byte) e capabilities de
  `FOUND_ROWS`/`ROW_COUNT`/`SQL_CALC_FOUND_ROWS`.
- `test_engine_dml_scenarios.py`: 13 cenarios de UPDATE/DELETE RETURNING,
  `UPDATE ... FROM ... JOIN` (PostgreSQL/SQL Server/SQL Azure),
  `UPDATE ... JOIN ... SET` (MySQL/MariaDB), `DELETE ... USING (SELECT ...)`
  (PostgreSQL), `DELETE alias FROM ... JOIN` (SQL Server/SQL Azure/MySQL/
  MariaDB), `ON CONFLICT ON CONSTRAINT`, target `WHERE` e update `WHERE`,
  `INSERT OR REPLACE/IGNORE`, upsert multi-linha com `rowcount` MySQL
  (1 insert, 2 update, 0 sem alteracao), `ALTER TABLE ADD COLUMN` com
  backfill/default e validacoes, MERGE BY SOURCE/TARGET,
  `MERGE ... DELETE WHERE` do Oracle, `OUTPUT` do SQL Server (multi-linha,
  alias e `*`) e preservacao de metadados em `ALTER TABLE ADD COLUMN`.
- `test_engine_schema.py`: 4 cenarios de metadados, constraints, views,
  sequencias, snapshots de linhas e FKs entre schemas.
- `test_engine_universal_equivalence.py`: 3 testes que provam que as 320
  funcoes universais sao expostas pelos 9 profiles, resolvem pelo mesmo
  caminho de dispatch e tem o handler universal executado em cada provider.
- `test_engine_stub_contracts.py`: 150 verificacoes comportamentais dos 99
  stubs `NULL` documentados, cobrindo todos os providers que registram cada
  funcao (`EXTRACTVALUE` e `UPDATEXML` com aridade correta).
- Suite do motor: 229 casos. Suite completa de `code/tests`: 320 casos.
- Extensoes (Explorer/metadata bridge): 22 casos. Benchmark: 1 caso.
- `tools/test_inventory.py`: inventario de 30 projetos C# e 4521 cenarios
  `[Fact]`/`[Theory]`, comparado com os 23 arquivos de teste Python. O relatorio
  fica em `src-py/TEST_INVENTORY.md`.
- `tools/catalog_audit.py`: 692 funcoes C# (registros multilinha e atributos
  `[ScalarFunction]`), 764 nomes nativos, **0 ausentes**.
- `tools/function_coverage.py --trace`: executa as suites normal, com
  `mysql -> mariadb` e com `sqlserver -> sqlazure`, registrando cada funcao
  realmente avaliada. Resultado: **762 de 764 funcoes executadas**,
  **99 stubs documentados do C#**, **2 construcoes de sintaxe**
  (`DEFAULT`, `EXTRACT`) e **0 sem cobertura ou justificativa**.
- A matriz por provider, excluindo as 320 funcoes universais compartilhadas,
  ficou **sem lacunas**: MariaDB 140/140, SQL Azure 86/86, DB2 84/84 e
  Firebird 4/4 nomes especificos executados.
  O inventario completo fica em `src-py/FUNCTION_COVERAGE.md`.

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
