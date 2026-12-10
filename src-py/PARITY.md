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
| Indexes, unique indexes e indices funcionais por expressao, incluindo MySQL multi-valued (`CAST(... AS CHAR(n) ARRAY)` em `json_extract`/`->` com charset introducer) | `engine/models.py`, `engine/parser.py`, `engine/executor.py`, `engine/ast.py` | ok |
| Tabelas temporarias por conexao e globais (`#tmp`, `##tmp`, `CREATE TEMPORARY TABLE ... AS SELECT`, `INTO #tmp`) | `engine/connection.py`, `engine/parser.py`, `engine/executor.py`, `engine/tokenizer.py` | ok |
| Sequences (`NEXT VALUE FOR`, `nextval`, `currval`, `setval`, `NEXTVAL`, `GEN_ID`, `CREATE/ALTER/DROP GENERATOR`, `SET GENERATOR`) e rollback de `ALTER SEQUENCE RESTART WITH` | `engine/executor.py`, `engine/parser.py`, `engine/models.py` | ok |
| Dialeto Auto (base SQLite com `TOP`, `FETCH FIRST`, `ILIKE`, `MEMBER OF`, sequências e `CHANGES`) | `engine/dialect.py`, `engine/parser.py` | ok |
| Transacoes por snapshot e savepoints, tabelas temporarias por conexao e release por provider | `engine/connection.py` | ok |
| `UNION`/`INTERSECT`/`EXCEPT` com `ALL` (multiset), `UNION` deduplicando o acumulado, precedencia de `INTERSECT`, `ORDER BY` por ordinal/nome e `LIMIT`/`OFFSET` apos o composto | `engine/executor.py` | ok |
| CTEs e `WITH RECURSIVE` (recursiva, aninhada, reutilizada e CTE com `UNION`) | `engine/executor.py` | ok |
| Subqueries escalares, `EXISTS`, `IN (SELECT)` | `engine/executor.py` | ok |
| Window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST` com peer groups, `NTILE`, `LAG`/`LEAD` com offset/default, `FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE`, agregados `OVER` com frames `ROWS`/`RANGE`, frame default `RANGE UNBOUNDED PRECEDING TO CURRENT ROW` respeitando peers) e validacao de offset/bucket/nth positivos | `engine/executor.py`, `engine/parser.py` | ok |
| JSON operators, funcoes e `->`/`->>` | `engine/executor.py` | ok |
| `JSON_TABLE` (NESTED PATH/ramos irmaos, `FOR ORDINALITY`, `EXISTS PATH`, `DEFAULT`/`ERROR`/`NULL ... ON EMPTY/ON ERROR`), `OPENJSON` (schema-qualificado, `WITH` tipado, `AS JSON`, `lax`/`strict`, paths com chave entre aspas e indice), `STRING_SPLIT` (schema-qualificado, `enable_ordinal` 0/1, coluna `ordinal` 1-based, NULL em `OUTER APPLY` e validacao de flag textual), `FOR JSON PATH`/`AUTO` com aliases aninhados, `ROOT`, `WITHOUT_ARRAY_WRAPPER`, `INCLUDE_NULL_VALUES`, fragmentos `JSON_QUERY`/`OPENJSON AS JSON` e deteccao de ordem conflitante | `engine/executor.py`, `engine/parser.py`, `engine/db_types.py`, `engine/ast.py` | ok |
| Table hints SQL Server (`WITH (NOLOCK)`, `(NOLOCK)` sem `WITH` apos alias, `INDEX(...)`, `READPAST`, antes ou depois do alias) e `OPTION (...)` de consulta no fim do SELECT/UNION | `engine/parser.py` | ok |
| `PIVOT` / `UNPIVOT` com multiagregado, aliases, `INCLUDE NULLS`, agregados `STDEV`/`STDEVP`/`VAR`/`VARP`, metadados `COUNT`/`COUNT_BIG`/`SUM`/`MAX` por tipo de entrada, preservacao de tipo das colunas copiadas, tipo comum/misto de `UNPIVOT` e nulabilidade de `FieldName`/`FieldValue` | `engine/executor.py` | ok |
| `APPLY`, `MATCH ... AGAINST` (`BOOLEAN`/`NATURAL`, termos `+`/`-`, score, `WHERE`, `ORDER BY`, alias e `LIMIT` parametrizado), `REGEXP` | `engine/parser.py`, `engine/executor.py` | ok |
| Triggers AFTER/BEFORE/INSTEAD OF INSERT/UPDATE/DELETE com `WHEN`, multi-row, ordem de criacao, `IF NOT EXISTS`, `CREATE OR ALTER`, `ALTER`, `RECREATE`, `DROP TRIGGER IF EXISTS` e contexto Firebird `INSERTING`/`UPDATING`/`DELETING` | `engine/executor.py`, `engine/parser.py` | ok |
| `EXECUTE BLOCK` com variaveis, `IF`/`ELSE`, `WHILE`, loops `FOR SELECT`/`FOR EXECUTE STATEMENT` com/sem cursor, `SELECT INTO`, parametros default/`RETURNS`, `SUSPEND` ignorado, `CREATE OR ALTER PROCEDURE` no corpo, `BREAK`/`EXIT`, blocos aninhados e handlers `WHEN ANY`/`SQLCODE`/`GDSCODE`/`SQLSTATE`/`EXCEPTION` com listas e aliases GDS (`no_dup`, `primary_key*`, `foreign_key*`, `not_null*`, `referenced_row`) | `engine/procedural.py` | ok |
| `EXECUTE STATEMENT` simples/parametrizado, `INTO`, `WITH AUTONOMOUS/COMMON TRANSACTION`, `ON EXTERNAL DATA SOURCE`, identidade externa (`AS USER`/`ROLE`/`PASSWORD`/`WITH CALLER PRIVILEGES`) e `FOR EXECUTE STATEMENT ... INTO ... AS CURSOR` | `engine/procedural.py`, `engine/executor.py` | ok |
| `ALTER FUNCTION` | `engine/executor.py` | ok |
| `CREATE`/`DROP FUNCTION` escalar (`RETURN` SQL Server com parametros `@nome`, `RETURNS ... AS 'SELECT ...' LANGUAGE SQL` PostgreSQL, `CREATE OR REPLACE`, defaults e `DROP IF EXISTS` com assinatura) | `engine/parser.py`, `engine/executor.py` | ok |
| Particionamento RANGE/LIST/HASH com routing, `PARTITION (...)`, coluna direta e expressao `YEAR(col)` | `engine/models.py`, `engine/parser.py` | ok |
| Funcoes temporais `YEAR`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND`, `EXTRACT(unit FROM expr)` e literais `DATE`/`TIME`/`TIMESTAMP` | `engine/executor.py`, `engine/parser.py` | ok |
| Catalogo de funcoes textuais compartilhadas e temporais/texto por provider | `engine/provider_functions.py` | ok |
| `INTERVAL` em `DATE_ADD`/`DATE_SUB`/`ADDDATE`/`SUBDATE` | `engine/ast.py`, `engine/parser.py`, `engine/provider_functions.py` | ok |
| Funcoes temporais MySQL/Oracle/DB2 (`MAKEDATE`, `MAKETIME`/`SEC_TO_TIME` como `TimeSpan`, `TIME_TO_SEC`, `ADDTIME`/`SUBTIME`, `PERIOD_ADD`/`PERIOD_DIFF` com validacao de mes, `LAST_DAY`, `NEXT_DAY` com abreviacoes e normalizacao de data, `MONTHS_BETWEEN` com sinal esquerda-direita, `MIDNIGHT_SECONDS`, `WEEKOFYEAR`/`YEARWEEK` ISO, `ADD_HOURS`/`ADD_MINUTES`/`ADD_SECONDS`/`ADD_YEARS` DB2) | `engine/provider_functions.py` | ok |
| Formatos de `TO_CHAR`, `DATE_FORMAT`, `TIME_FORMAT`, `STR_TO_DATE`, `FROM_UNIXTIME`, `FROM_DAYS`, `GET_FORMAT`, `CONVERT(expr, tipo)` do MySQL e `CONVERT_TZ` com bordas verificadas (`FROM_UNIXTIME` invalido/format vazio, offsets `UTC`/`GMT`/`SYSTEM`/`±HH:MM`) | `engine/provider_functions.py` | ok |
| JSON (`ISJSON`, `JSON_VALID`, `JSON_TYPE`, `JSON_LENGTH`, `JSON_EXTRACT`/`JSON_VALUE`/`JSON_QUERY`, `JSON_PRETTY`, `JSON_QUOTE`, `JSON_UNQUOTE`, `JSON_KEYS`, `JSON_CONTAINS` com contencao profunda, `JSON_CONTAINS_PATH`, `JSON_SET`, `JSON_REMOVE`, `JSON_SEARCH`, `JSONB_EXTRACT`, `JSON_DATAGUIDE`, `JSON_TRANSFORM`, `REGEXP_SPLIT_TO_ARRAY`, `STRING_TO_ARRAY`) com tipos/escaping alinhados ao C# (OBJECT/ARRAY/INTEGER/DOUBLE/BOOLEAN/NULL, `\u00XX`, pretty 2 espacos) e binario/compressao/hash (`HEX`, `UNHEX`, `TO_HEX` numerico em hexadecimal minúsculo no PostgreSQL, `BIT_COUNT`, `CRC32`, `COMPRESS`, `UNCOMPRESS`) | `engine/provider_functions.py`, `engine/executor.py` | ok |
| Funcoes tabulares JSON (`JSON_EACH`, `JSONB_EACH`, `JSON_TREE`, `JSONB_TREE`) | `engine/parser.py`, `engine/executor.py` | ok |
| UUID/rede (`UUID`, `UUID_SHORT`, `IS_UUID`, `CHAR_TO_UUID`, `UUID_TO_CHAR`, `GEN_UUID`, `INET_ATON`, `INET_NTOA`, `INET6_ATON`, `INET6_NTOA`, `IS_IPV4`, `IS_IPV6`, `IS_IPV4_COMPAT`, `IS_IPV4_MAPPED`) | `engine/provider_functions.py` | ok |
| Arrays PostgreSQL/DB2: literal `ARRAY[...]`/multidimensional, coluna `TIPO[]`, cast textual `{...}`, dimensoes por eixo (`ARRAY_LENGTH`, `ARRAY_UPPER`, `ARRAY_DIMS`, `ARRAY_NDIMS`), `ARRAY_POSITION`, `ARRAY_POSITIONS`, `ARRAY_TO_STRING`, `ARRAY_TO_JSON`, `ARRAY_APPEND`, `ARRAY_PREPEND` (ordem `elemento, array`), `ARRAY_CAT`, `ARRAY_REMOVE`, `ARRAY_REPLACE`, `CARDINALITY`, preservando elementos `NULL` em append/prepend/remove/replace/position | `engine/ast.py`, `engine/parser.py`, `engine/db_types.py`, `engine/provider_functions.py` | ok |
| XML (`EXTRACTVALUE`, `UPDATEXML`, `XML*`) com o mesmo retorno nulo do mock C# | `engine/provider_functions.py` | ok |
| Criptografia MySQL (`AES_ENCRYPT`/`AES_DECRYPT`, `DES_ENCRYPT`/`DES_DECRYPT` com DES ECB/PKCS#7 real, `ENCODE`/`DECODE`, `ENCRYPT`) com gating de versao, chaves XOR zero-padded/recicladas e hash SHA-256 de salt+texto | `engine/_des.py`, `engine/provider_functions.py` | ok |
| Funcoes de sistema (`VERSION`, `DATABASE`, `SCHEMA`, `CONNECTION_ID`, `USER`, `CURRENT_USER`, `SESSION_USER`, `SYSTEM_USER`) | `engine/executor.py` | ok |
| Funcoes numericas compartilhadas (`BIN`, `ACOS`, `ASIN`, `ATAN`, `ATAN2`, `COS`, `COSH`, `COT`, `DEGREES`, `RADIANS`, `EXP`, `LN`, `LOG`, `LOG10`, `LOG2`, `PI`, `RAND`, `SIN`, `SINH`, `TAN`, `TANH`, `ACOSH`, `ASINH`, `ATANH`) | `engine/provider_functions.py` | ok |
| Agregados estatisticos/bitwise (`STDDEV*`, `STDEV` amostral, `VARIANCE*`, `VAR*`, `BIT_AND`, `BIT_OR`, `BIT_XOR`, `BOOL_AND`, `BOOL_OR`, `EVERY`, `MEDIAN`, `ANY_VALUE`, `CV`, `CORR`, `COVAR_*`, `REGR_*`, `APPROX_*`, `STATS_*`) | `engine/executor.py` | ok |
| Agregados de string/JSON (`STRING_AGG`, `GROUP_CONCAT`, `LISTAGG`, `LIST`, `JSON_ARRAYAGG`, `JSON_AGG`, `JSONB_AGG`, `JSON_OBJECTAGG`, `JSON_GROUP_OBJECT`, `JSON_OBJECT_AGG*`/`JSONB_OBJECT_AGG*` com variantes `STRICT`/`UNIQUE`, `ARRAY_AGG`, `COLLECT`; `JSON_OBJECTAGG`/`JSON_ARRAYAGG` com gate MySQL >= 5.6) | `engine/executor.py` | ok |
| `PERCENTILE`, `PERCENTILE_CONT`, `PERCENTILE_DISC` e `CHECKSUM_AGG` com componentes por tipo (float/decimal/data/string) iguais ao `CHECKSUM` escalar | `engine/executor.py` | ok |
| Formatacao (`FORMAT` numerico MySQL, mascaras `N/F/D/X/E/custom`, datas .NET customizadas e padrao (`d`, `D`, `t`, `T`, `f`, `F`, `g`, `G`, `s`, `u`, `o`, `R`) com culturas `en-US`, `pt-BR`, `de-DE`, `fr-FR`, `ru-RU`, `de-CH`, `ja-JP`, `th-TH`, `ar-SA` (Hijri/UmAlQura), `fa-IR` (persa), `he-IL` (gregoriano) e eras por cultura, `PRINTF`, `FORMAT_BYTES`, `FORMAT_PICO_TIME`) | `engine/provider_functions.py` | ok |
| Utilitarios comuns/MySQL/SQL Server (`CHR`, `DATALENGTH`, `ISNUMERIC`, `ISDATE`, `LCM`, `DIV`, `ELT`, `MAKE_SET`, `EXPORT_SET`, `HEXTORAW`, `RAWTOHEX`, `FORMATMESSAGE`, `CONV`, `MAKE_DATE`, `MAKE_TIME`, `MAKE_TIMESTAMP`, `EOMONTH`, `JULIANDAY`) | `engine/provider_functions.py` | ok |
| Metadata SQL Server (`DB_ID`, `DB_NAME`, `OBJECT_ID`/`OBJECT_NAME`/`OBJECTPROPERTY` para tabelas/views/procedures/funcoes, `COLUMNPROPERTY` por id ou nome, `COL_LENGTH` com nome qualificado/colchetes, `COL_NAME`, `SCHEMA_*`, `USER_*`, `SUSER_*`, `SERVERPROPERTY`, `DATABASEPROPERTYEX`, `TYPE_ID`/`TYPE_NAME` completos, `TYPEPROPERTY` com precisao por tipo, `CONTEXT_INFO`, `SESSION_CONTEXT`, `HOST_ID`/`HOST_NAME`, `IS_MEMBER`/`IS_ROLEMEMBER` com `DB_OWNER`/`DB_DATAREADER` variando entre SQL Server e SQL Azure, `IS_SRVROLEMEMBER`, `SESSION_ID`, `XACT_STATE`, `CURRENT_TRANSACTION_ID`, `@@TEXTSIZE`/`TEXTSIZE`, `@@DATEFIRST`, `@@SPID`, `@@MAX_PRECISION`, `GETANSINULL`, `GROUPING*`, `SESSIONPROPERTY`, propriedades adicionais de `OBJECTPROPERTY`/`COLUMNPROPERTY`/`TYPEPROPERTY`/`SERVERPROPERTY`/`DATABASEPROPERTYEX`) | `engine/executor.py` | ok |
| Sistema PostgreSQL/Firebird (`CURRENT_DATABASE`/`CURRENT_CATALOG`, `CURRENT_ROLE`, `CURRENT_USER`, `CURRENT_SCHEMAS`, `CURRENT_SETTING`, `CURRENT_SCHEMA`, `GEN_UUID`, `CURRENT_*` do Firebird) e SQL Server (`TRY_CONVERT`/`TRY_CAST`, `GROUP_ID`, `LENGTH` de blob/binario, `CURRENT_REQUEST_ID`, `SESSION_USER`, `LAST_INSERT_ID`/`SCOPE_IDENTITY`) | `engine/executor.py`, `engine/parser.py` | ok |
| Firebird escalar (`EXTRACT` com `WEEK`/`WEEKDAY`/`YEARDAY`/`MILLISECOND`, `DECODE`, `MAXVALUE`/`MINVALUE`, `ASCII_*`/`UNICODE_*`, `HEX*`/`BASE64_*`, `CRYPT_HASH`/`HASH`, `BIN_*`, `OVERLAY PLACING/FROM/FOR`, `SUBSTRING FROM/FOR`, `DATEADD ... TO`, `RDB$SET_CONTEXT`/`RDB$GET_CONTEXT` com namespaces `SYSTEM`/`USER_SESSION`/`USER_TRANSACTION`, `SQLSTATE`/`SQLCODE`/`GDSCODE`/`RESETTING`, `TODAY`/`TOMORROW`/`YESTERDAY`/`NOW`) | `engine/executor.py`, `engine/parser.py`, `engine/provider_functions.py` | ok |
| Metadata Oracle/DB2 (`SYS_CONTEXT`, `USERENV`, `ORA_INVOKING_USER`, `ORA_INVOKING_USERID`) | `engine/executor.py` | ok |
| Regex (`REGEXP_LIKE`, `REGEXP_MATCH` com array de grupos no PostgreSQL, `REGEXP_REPLACE`, `REGEXP_SUBSTR`, `REGEXP_INSTR`, `REGEXP_COUNT`) com posicao, ocorrencia, `return_option`, `match_type` e `DECODE(texto, 'hex'/'base64')` do PostgreSQL (MySQL case-insensitive por padrao; Oracle/DB2 case-sensitive; flags PostgreSQL) | `engine/provider_functions.py` | ok |
| `LIKE`/`NOT LIKE` e `ILIKE`/`NOT ILIKE` (PostgreSQL, case-insensitive) com `ESCAPE` explicito, escape padrao `\` no MySQL/MariaDB (preservando `\%`/`\_` no literal) e respeito a colacao do dialeto | `engine/parser.py`, `engine/executor.py` | ok |
| Plataforma/NLS (`NLS_*`, `NLSSORT`, `APPLOCK_MODE`, `APPLOCK_TEST`, `FILE_*`, `GET_FILESTREAM_TRANSACTION_CONTEXT`, `CHECKSUM`, `BINARY_CHECKSUM`, `ORA_HASH`, `STANDARD_HASH`, `NEWID`, `SQUARE`, `REMAINDER`, `WIDTH_BUCKET`, `STR`, `TYPEOF`, `ZEROBLOB`, `UNIXEPOCH`, `FROM_TZ`, `TO_DSINTERVAL`, `TO_YMINTERVAL`, `COMPRESS`/`DECOMPRESS`, `LNNVL`, `MAKE_INTERVAL`, `DEPTH`, `DEREF`, `DUMP`, `EXISTSNODE`, `LIKELY`/`UNLIKELY`/`LIKELIHOOD`, `CONTAINS`/`FREETEXT`/`MATCH_AGAINST`, `ROW_COUNT`/`FOUND_ROWS`, rede (`HOST`, `HOSTMASK`, `NETMASK`, `NETWORK`, `MASKLEN`, `INET_SAME_FAMILY`), conversao/intervalo (`VALIDATE_CONVERSION`, `NEW_TIME`, `NUMTODSINTERVAL`, `NUMTOYMINTERVAL`, `TIMEDIFF`, `DATETIMEOFFSETFROMPARTS`), `MEMBER_OF`, `NORMALIZE`, `MIN_SCALE`, `CHARSET`, `COLLATION`, `COERCIBILITY`, `UNISTR`, `TO_ASCII`, fuso horario (`SWITCHOFFSET`, `TODATETIMEOFFSET`, `DATEPART`/`DATENAME` com `tz`/`tzoffset`, aliases SQL Server `y`/`dy`/`dayofyear`, `w`/`dw`/`weekday`, `iso_week`/`isowk`/`isoww`, `SYS_EXTRACT_UTC`, `TO_TIMESTAMP_TZ`), `DATALENGTH`, `CHR`, `AGE`, `PARSE_IDENT`, `PARSENAME`, `MAKE_TIMESTAMPTZ`, `QUOTE`, `ORD`, `NANVL`, `ERROR_*`, `SCN_*`, `TO_BINARY_DOUBLE`/`TO_BINARY_FLOAT`, `STRFTIME`, `STRING_ESCAPE`) com testes de comportamento e de stubs equivalentes ao C# | `engine/provider_functions.py`, `engine/executor.py` | ok |
| "Agora" temporal por provider (UTC em SQLite/SQL Server/SQL Azure/PostgreSQL/MySQL/MariaDB/Db2; local em Oracle/Firebird), incluindo `CURRENT_*`, `GETDATE`, `SYSDATE`, `SYSTIMESTAMP`, `SYSUTCDATETIME`, `SYSDATETIMEOFFSET`, `STATEMENT_TIMESTAMP`, `TRANSACTION_TIMESTAMP`, `CLOCK_TIMESTAMP` | `engine/executor.py` | ok |
| Utilitarios de texto/numéricos (`ASCII`/`CHAR`, `LEFT`/`RIGHT`, `LPAD`/`RPAD`, `STUFF`, `CHARINDEX`/`PATINDEX`, `QUOTENAME`, `SOUNDEX`/`DIFFERENCE`, `TRANSLATE`, `SPLIT_PART`/`SUBSTRING_INDEX`, `BIT_LENGTH`/`OCTET_LENGTH`, `BIN`/`DIV`, `MD5`/`SHA1`/`SHA2`, `INITCAP`/`NLS_INITCAP`, `RAND(seed)` com sequencia .NET/SQL Server, `CONV`, `ELT`/`MAKE_SET`/`EXPORT_SET`, `MOD` com sinal do dividendo, `ROUND`/`TRUNC` away-from-zero/truncado, `POWER`/`SQRT`, `GREATEST`/`LEAST` com `NULL`) com bordas verificadas contra o C# | `engine/provider_functions.py`, `engine/executor.py` | ok |
| Familia Oracle/DB2 (`ASCIISTR`, `BIN_TO_NUM`, `BITAND`/`BITOR`/`BITXOR`/`BITNOT`/`BITANDNOT`, `CHARTOROWID`, `COMPOSE`/`DECOMPOSE`, `DBTIMEZONE`, `EMPTY_BLOB`/`EMPTY_CLOB`/`EMPTY_DBCLOB`/`EMPTY_NCLOB`, `TRUNC`, `NVL`/`NVL2`, `MAKE_REF`, `RATIO_TO_REPORT`, `SYS_*`, `SCN_*`, `TO_APPROX_*`, analytics/cluster/prediction e XML Oracle/DB2) com stubs `NULL` equivalentes ao C# | `engine/provider_functions.py`, `engine/executor.py`, `tests/test_engine_fidelity.py` | ok |
| MySQL/MariaDB (`BENCHMARK`, `FIELD`, `FIND_IN_SET`, `FROM_BASE64`/`TO_BASE64`, `STRCMP`, `UUID_TO_BIN`/`BIN_TO_UUID`, `WEIGHT_STRING`, `JSON_INSERT`/`JSON_REPLACE`/`JSON_APPEND`/`JSON_ARRAY_APPEND`/`JSON_ARRAY_INSERT`/`JSON_MERGE*`/`JSON_DEPTH`/`JSON_OVERLAPS`/`JSON_STORAGE_SIZE`, `EXTRACTVALUE`/`UPDATEXML` com validacao de aridade) | `engine/provider_functions.py` | ok |
| Metadados e stubs SQL Server/SQL Azure (`ASSEMBLYPROPERTY`, `CERTENCODED`, `CERTPRIVATEKEY`, `CURSOR_STATUS`, `FULLTEXT*`, `HAS_PERMS_BY_NAME`, `INDEX*`, `MIN_ACTIVE_ROWVERSION`, `OBJECT_DEFINITION`, `PWD*`, `STATS_DATE`, `ROWCOUNT`/`ROWCOUNT_BIG`, `NEWSEQUENTIALID` version 1, `PARSE`/`TRY_PARSE`, `DATETRUNC`, `ORIGINAL_DB_NAME`, `JSON_MODIFY`) | `engine/provider_functions.py`, `engine/executor.py`, `engine/parser.py` | ok |
| Gating de versao SQL Server/SQL Azure (window >= 2012/CL110, `APPROX_*` >= 2019/CL150, `STRING_AGG`/`TRANSLATE` >= 2017/CL140, JSON/`STRING_ESCAPE`/`COMPRESS`/`DECOMPRESS`/`DATEDIFF_BIG`/`SESSION_CONTEXT` >= 2016/CL130, `DATETRUNC` e `STRING_SPLIT` com `enable_ordinal` >= 2022/CL160, `FORMAT`/`PARSE`/`TRY_PARSE`/`TRY_CONVERT`/`EOMONTH`/`*FROMPARTS` >= 2012/CL110, com compatibilidade 100-170 mapeada para anos) | `engine/dialect.py`, `engine/executor.py` | ok |
| PostgreSQL JSON/JSONB (`TO_JSON*`, `ROW_TO_JSON`, `JSON_SCALAR`, `JSON_SERIALIZE`, `JSON_TYPEOF`, `JSON_ARRAY_LENGTH`, `JSON_BUILD_ARRAY`, `JSON_BUILD_OBJECT`, `JSON_EXTRACT_PATH*`, `JSON_STRIP_NULLS`, `JSONB_OBJECT`, `JSONB_SET*` com `delete_key`, `JSONB_INSERT`, `JSONB_PRETTY`, `JSONB_PATH_*`, `CBRT`, `RANDOM`, `GEN_RANDOM_UUID`) | `engine/provider_functions.py` | ok |
| MariaDB dinamico (`LENGTHB`, `DECODE_ORACLE`, `NATURAL_SORT_KEY`, `SFORMAT`, `KDF` PBKDF2/HKDF, `TRIM_ORACLE`, `CRC32C`, `COLUMN_*`, `VECTOR`/`VEC_*`, `WSREP_*`, JSON compact/pretty/loose/normalize/equals/schema/intersect/filter/key-value) | `engine/provider_functions.py` | ok |
| Mascaras numericas de `TO_CHAR` (`9999D00`, `FM`, separadores), `TO_NUMBER`/`DEC` com `D`/`G`/parenteses e timezone real (`TZH`, `TZM`, `TZR`, `TZD`, `TZH:TZM`) | `engine/provider_functions.py` | ok |
| Timing estilo MiniProfiler (`Profiler`, `ProfiledConnection`, passos e metricas) | `engine/profiler.py` | ok |
| Pruning de particao por `=`, `<>`, `IN`, `NOT IN`, `BETWEEN`, `NOT BETWEEN`, comparacoes, `LIKE`, `REGEXP`, `IS NULL`/`IS NOT NULL`, `CAST`, `UPPER`/`LOWER`, `YEAR`/`EXTRACT`, colunas qualificadas, parametros, `AND`/`OR`/`NOT` e `LESS THAN MAXVALUE` | `engine/executor.py`, `engine/parser.py` | ok |
| `MERGE` com clausulas ordenadas, condicoes por clausula, `UPDATE`/`DELETE`/`INSERT`/`DO NOTHING`, `WHEN NOT MATCHED BY SOURCE`/`BY TARGET` e fonte por subquery | `engine/parser.py`, `engine/executor.py` | ok |
| `ON CONFLICT` / `ON DUPLICATE KEY UPDATE` | `engine/executor.py` | ok |
| `RETURNING` | `engine/executor.py` | ok |
| `INSERT ... SELECT` / `DEFAULT VALUES` | `engine/executor.py` | ok |
| `UPDATE ... FROM` / `DELETE ... USING` (`UPDATE ... FROM ... JOIN` aceito em PostgreSQL/SQL Server/SQL Azure e rejeitado em MySQL/MariaDB) | `engine/parser.py`, `engine/executor.py` | ok |
| Procedures e funcoes armazenadas (contrato IN/OUT/return com `rowcount` 0, return opcional, callbacks retornando tupla/`ProcedureResult`, defaults tipados e default de DDL com `=`/`DEFAULT`, erros de parametro ausente/nulo/direcao, politicas de Guid e DateTimeOffset input-output por provider, rollback transacional de procedures/funcoes/triggers, funcoes com defaults/aridade, corpo com `DECLARE`/`SET`/`IF`/`WHILE`, `CREATE OR REPLACE`, `CREATE OR ALTER`, `ALTER PROCEDURE`, `RECREATE PROCEDURE` e `DROP PROCEDURE`) | `engine/routines.py`, `engine/procedural.py`, `engine/parser.py`, `engine/dialect.py`, `engine/models.py` | ok |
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
- `test_engine_core_features.py`: 14 cenarios de constraints, joins, grouping,
  `GROUP BY` ordinal, `ROLLUP`/`GROUPING SETS`, set operations, subqueries,
  `EXISTS`/`NOT EXISTS`, anti-join, `ANY`/`SOME`/`ALL` com subquery, semantica
  `NULL`/conjunto vazio, window frames, views, DDL, identity/defaults,
  `NULLS FIRST/LAST`, `COUNT(DISTINCT)`, agregados condicionais,
  `FILTER (WHERE ...)`, CTE com INSERT/UPDATE/DELETE, `UPDATE ... FROM`,
  `DELETE ... USING` e `INSERT ... SELECT`.
- `test_engine_transactions_native.py`: 8 cenarios de commit, rollback,
  savepoints, release por provider, redefinicao de savepoint, handles de
  transacao, isolamento, close, tabelas temporarias por conexao e validacao
  de nome de savepoint.
- `test_engine_plans.py`: 7 cenarios de historico de planos, warnings
  (`TABLE_SCAN`, `SORT_WITHOUT_LIMIT`, `UNBOUNDED_MUTATION`), recomendacoes,
  metricas, partition pruning e metadados (`risk_score`, `quality_grade`,
  `noise_score`, resumos, top actions, correlation id, cause group, contagem
  de warnings, severity hint, delta e linhas formatadas en/pt/es/fr/it/de).
- `test_engine_integrations.py`: 13 cenarios do adaptador SQLAlchemy nativo e
  DB-API (DDL/DML parametrizado, rollback/commit, savepoint, sessao com
  `text()`, metadata Core, Inspector (`get_table_names`, `get_columns`,
  `get_indexes`, `get_foreign_keys`), estilos `?`/`%s`/`:named`,
  `executemany`, `description`/`rowcount`/`lastrowid`, `PRAGMA`
  (`table_info`, `table_xinfo`, `index_list`, `index_info`,
  `foreign_key_list`, `database_list`), `sqlite_master`, `LIKE ... ESCAPE`,
  interceptor/metricas e CLI `query --engine native`).
- `test_engine_ddl_scenarios.py`: 12 cenarios de indices UNIQUE, indices
  funcionais (`((UPPER(col)))` e unique com `LOWER`), `INCLUDE` com
  validacao de colunas duplicadas/sobrepostas/desconhecidas, `DROP INDEX`
  ambíguo exigindo `ON <tabela>`, CREATE OR
  REPLACE VIEW, lista de colunas de view, CREATE/DROP idempotente, ADD/DROP
  CONSTRAINT/COLUMN, RENAME COLUMN/TABLE, TRUNCATE, CTAS, `SELECT ... INTO`
  (SQL Server/SQL Azure/PostgreSQL) e funcoes de janela
  (`RANK`, `DENSE_RANK`, `NTILE`, `FIRST_VALUE`) em 8 providers.
- `test_engine_sqlazure_metadata_scenarios.py`: 8 cenarios SQL Azure de
  `OUTPUT` em INSERT/UPDATE/DELETE, `UNPIVOT` com nomes/tipos/nulabilidade,
  metadados de colunas copiadas no PIVOT, `FOUND_ROWS()` rejeitado,
  `ROWCOUNT()`/`@@ROWCOUNT` e `@@ROWCOUNT` zero apos comandos de transacao.
- `test_engine_sqlazure_versioned_functions.py`: 5 cenarios de gating
  `FORMAT`/`PARSE`/`TRY_*`/`EOMONTH`/`*FROMPARTS` por compatibility level,
  precisao de fracoes de segundo, funcoes de fuso e helpers de metadata.
- `test_engine_mysql_update_from_join.py`: 2 cenarios de `UPDATE ... FROM ...
  JOIN` rejeitado em MySQL/MariaDB e aceito em PostgreSQL/SQL Server/SQL Azure.
- `test_engine_like_escape.py`: 4 cenarios de escape padrao (`\` no MySQL/
  MariaDB, ausente em PostgreSQL/SQLite), `ESCAPE` explicito e rejeicao de
  escape com mais de um caractere.
- `test_engine_auto_dialect.py`: 13 cenarios do dialeto Auto com `TOP`,
  `FETCH FIRST`, `INSERT ... SELECT TOP`, `ILIKE`, `MEMBER OF`, sequencias,
  `CHANGES`, `DATE_ADD`/`DATEADD`/`TIMESTAMPADD`/`DATEDIFF`, `JSON_VALUE`
  com `RETURNING NUMBER`, `SQL_CALC_FOUND_ROWS`/`FOUND_ROWS`, agregados de
  string (`GROUP_CONCAT` com `DISTINCT`/`ORDER BY`/`SEPARATOR`, `STRING_AGG`,
  `LISTAGG`), `OPENJSON` escalar, DML com `RETURNING`, `ALTER TABLE ADD`,
  `SYSDATE` e identificadores entre colchetes com `FOR JSON PATH`.
- `test_engine_auto_firebird_functions.py`: 2 cenarios de funcoes Firebird
  (`DATEADD`, `HASH`, `CRYPT_HASH`, `GEN_ID`, `MAXVALUE`/`MINVALUE`) no
  dialeto Auto com `RDB$DATABASE`; `LOG2` tambem passa a valer no SQLite.
- `test_engine_postgresql_regex_log.py`: 4 cenarios de `REGEXP_COUNT`/
  `REGEXP_INSTR`/`REGEXP_LIKE`/`REGEXP_MATCH`/`REGEXP_REPLACE`/
  `REGEXP_SPLIT_TO_ARRAY`/`REGEXP_SUBSTR`, flags de replace e `LOG`
  (base 10 no PostgreSQL, natural no MySQL).
- `test_engine_postgresql_function_families.py`: 6 cenarios de sistema,
  data/formatacao, texto/unicode/arrays, agregados/window, sequencias/
  condicionais e `JSONB_PRETTY`.
- `test_engine_db2_scalar_functions.py`: 11 cenarios de `CURRENT DATE/TIME/
  TIMESTAMP`, `CURDATE` sem parenteses, `VALUE`, conversoes nomeadas por tipo,
  `CHAR(numero)`, datas, `TIMESTAMPADD`/`TIMESTAMPDIFF` por codigo numerico,
  `DECODE`/`DEC`, LOBs/graficos, `CARDINALITY` de array, `REGR_ICPT`,
  `ROW_COUNT` e rejeicao de `IIF`.
- `test_engine_firebird_temporal_keywords.py`: 1 cenario de `CURRENT DATE`,
  `CURRENT TIME` e `CURRENT TIMESTAMP` com espaco.
- `test_engine_oracle_decode.py`: 1 cenario de `DECODE` condicional no Oracle,
  incluindo match, default e ausencia de resultado.
- `test_engine_oracle_temporal_and_convert.py`: 3 cenarios de `SYSDATE` em
  projecao/`WHERE`, `CONVERT(texto, charset[, origem])` e
  `CARDINALITY(COLLECT(...))`.
- `test_engine_auto_rownum.py`: 6 cenarios de `ROWNUM <= n`/`ROWNUM < n`,
  `AND` mantendo o predicado restante, `TOP` combinado, `OR` e `OFFSET`
  sem reescrita e limite parametrizado.
- `test_engine_mariadb_misc.py`: 4 cenarios de `SOUNDS LIKE`, sequencias
  (`NEXT`/`PREVIOUS VALUE FOR`) dentro de INSERT e `_ROWID` resolvendo a PK.
- `test_engine_mariadb_json_table_strict.py`: 3 cenarios de `strict` path
  na raiz (erro quando ausente) e path nested strict com linha complementar
  nula.
- `test_engine_mariadb_insert_extras.py`: 4 cenarios de `INSERT ... SET` com
  `LOW_PRIORITY` + `ON DUPLICATE`, `INSERT ... SELECT ... RETURNING`,
  `INSERT ... PARTITION ... VALUE` e `REPLACE ... SET` com modificadores.
- `test_engine_mariadb_insert_select_returning.py`: 3 cenarios de
  `INSERT ... SELECT ... ON DUPLICATE`/`REPLACE ... SELECT`/`INSERT IGNORE ...
  SELECT` com `RETURNING` e ordem das projecoes preservada.
- `test_engine_mariadb_insert_modifiers.py`: 4 cenarios de `INSERT/REPLACE
  LOW_PRIORITY`/`DELAYED`/`HIGH_PRIORITY`, `VALUE` e `RETURNING` no MariaDB.
- `test_engine_sqlserver_ddl_validations.py`: 4 cenarios de `ALTER TABLE`
  rejeitando alias/derived, argumentos de tipo vazios/coma final e gate de
  `CREATE/DROP/ALTER SEQUENCE` antes de 2012.
- `test_engine_sqlserver_parser_rules.py`: 3 cenarios de sequencia
  PostgreSQL (`NEXTVAL`/`CURRVAL`/`SETVAL`/`LASTVAL`) rejeitada no SQL
  Server/SQL Azure e `OFFSET` exigindo `ORDER BY`.
- `test_engine_sqlserver_function_ddl.py`: 2 cenarios de `CREATE OR REPLACE
  FUNCTION` rejeitado no SQL Server/SQL Azure, `CREATE OR ALTER` aceito e
  `OR REPLACE` preservado em PostgreSQL/Oracle.
- `test_engine_sequence_ownership.py`: 4 cenarios de `OWNED BY` no
  PostgreSQL (create/alter/none) e rejeicao em SQL Server/SQL Azure/Oracle/
  DB2/Firebird/MariaDB.
- `test_engine_sqlserver_table_hints.py`: 3 cenarios de hints com e sem
  `WITH`, antes/depois do alias e `INDEX(...)` em SQL Azure.
- `test_engine_firebird_parser_edges.py`: 6 cenarios de `ROWS a TO b`,
  `ROWS n`, `FIRST ... SKIP`, `ORDER BY ... NULLS FIRST/LAST`, defaults
  fora do final e rejeicao de `OWNED BY`.
- `test_engine_sqlserver_option_hints.py`: 3 cenarios de `OPTION
  (MAXDOP/RECOMPILE/HASH JOIN)` em SELECT, UNION e consulta com ORDER BY.
- `test_engine_sqlserver_temp_tables.py`: 6 cenarios de `#tmp`/`##tmp`,
  `CREATE TEMPORARY TABLE ... AS SELECT`, lista explicita de colunas,
  `SELECT INTO #tmp`, isolamento por conexao e `CREATE OR REPLACE TABLE`
  rejeitado.
- `test_engine_sqlserver_rowcount_batches.py`: 4 cenarios de `@@ROWCOUNT`
  apos `BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT`/`RELEASE`, `CALL`, batch misto
  e inicio/commit direto da conexao.
- `test_engine_mysql_datetimeoffset.py`: 3 cenarios de insercao de
  `DateTimeOffset` em colunas MySQL/MariaDB `DATETIME` (offset descartado) e
  preservacao em `DATETIMEOFFSET` do SQL Server.
- `test_engine_mysql_binary_expression.py`: 3 cenarios de `BINARY expr` em
  MySQL, comparacao case-sensitive com `JSON_UNQUOTE(JSON_EXTRACT(...))` e
  contraste com a comparacao textual padrao.
- `test_engine_mysql_json_aggregates.py`: 4 cenarios de `JSON_OBJECTAGG`/
  `JSON_ARRAYAGG` com gate MySQL 5.6, formato compacto e disponibilidade em 8.4.
- `test_engine_firebird_execute_block_loops.py`: 7 cenarios de `EXECUTE
  BLOCK` com cursores (`FOR SELECT ... AS CURSOR`, `FOR EXECUTE STATEMENT
  ... AS CURSOR`), loops parametrizados, transacao autonoma, data source
  externo, múltiplas colunas e `INTO`/`WITH CALLER PRIVILEGES`.
- `test_engine_firebird_function_ddl.py`: 5 cenarios Firebird de
  `CREATE FUNCTION` com gate 3.0, `DEFAULT`/`=`, `CREATE OR ALTER`, rejeicao
  de `CREATE OR REPLACE FUNCTION`, `DROP FUNCTION` e `GEN_ID`.
- `test_engine_mariadb_json_table_nested.py`: 10 cenarios MariaDB de
  `JSON_TABLE` correlacionado com `NESTED PATH`, ramos irmaos, `FOR
  ORDINALITY`, `EXISTS PATH`, `DEFAULT`/`ERROR`/`NULL ... ON EMPTY/ON ERROR`
  e documento externo `NULL`.
- `test_engine_mysql_functional_indexes.py`: 8 cenarios de indices funcionais
  MySQL (`UPPER`, `CONCAT`, `CAST ... AS CHAR(n) ARRAY` com `json_extract` e
  `->`, charset introducer `_cp850`, cast escalar e versao 8.4), incluindo
  rejeicao do `ARRAY` fora de MySQL/MariaDB.
- `test_engine_mysql_partition_pruning.py`: 8 cenarios de particionamento
  MySQL com `LESS THAN MAXVALUE`, `PARTITION (pmax)`, `BETWEEN` inclusivo,
  comparacoes, `EXTRACT(YEAR ...)`, ordem invertida, `OR` unindo particoes e
  `NOT BETWEEN` por complemento.
- `test_engine_provider_scenarios.py`: 63 cenarios de JSON/OPENJSON,
  `JSON_TABLE` correlacionado, `CROSS APPLY`/`OUTER APPLY` correlacionados,
  `CROSS APPLY OPENJSON WITH`, `LATERAL`, PIVOT com `SUM`/`COUNT_BIG`/aliases
  e multiagregado, UNPIVOT com `INCLUDE NULLS`, FIRST/SKIP/FETCH, JSON do MySQL,
  arrays/JSONB, `ANY`/`ALL`, `DISTINCT ON` com multiplas colunas/limite no
  PostgreSQL, locking clauses (`FOR UPDATE`/`FOR SHARE`/`NOWAIT`/
  `SKIP LOCKED`/`LOCK IN SHARE MODE`), regressoes MySQL (charset introducer,
  predicado OR parentetizado e soft-delete com flag Byte), capabilities de
  `FOUND_ROWS`/`ROW_COUNT`/`SQL_CALC_FOUND_ROWS`, `DEFAULT(col)`, index hints
  (`USE`/`FORCE`/`IGNORE INDEX`), funcoes temporais MySQL
  (`DATETIME(..., '+1 day')`, `SYSTEMDATE`, `NOW`/`CURRENT_*`), gating de
  versao para JSON, base64 (`FROM_BASE64`/`TO_BASE64` >= 5.6), INET6
  (5.6-8.3), UUID binario (>= 8.0), `REGEXP_*`,
  `FORMAT_BYTES`/`FORMAT_PICO_TIME`/`GROUPING`, `RANDOM_BYTES`, `MEMBER OF`
  (>= 8.0, `NotSupportedError` nas versoes anteriores),
  `SLEEP(NULL)`, `COMPRESS`/`UNCOMPRESS`,
  `TRY_CAST(... AS SIGNED)`/`CAST(... AS UNSIGNED)`, `INSERT ... SELECT`,
  alias com backtick, upsert JSON com parametro, catalogos de string/math,
  hash/time e utilitarios (`LAST_INSERT_ID`, `LAST_DAY`, `LOCATE`, `LOG*`,
  `LPAD`, `MAKEDATE`/`MAKETIME`, `MICROSECOND`, `MD5`), `SUBDATE`/`SUBTIME`/
  `SUBSTRING_INDEX`/`TIME_FORMAT`/`TIME_TO_SEC`/`TIMEDIFF`/`TAN`/`SYSTEM_USER`,
  `COALESCE`/`IFNULL`/`IF`/`TRIM`/`CHAR_LENGTH`, `PERCENTILE_CONT`/`PERCENTILE_DISC`/
  `STRING_AGG ... WITHIN GROUP`, `APPROX_COUNT_DISTINCT`, `STDEV`/`VAR`,
  `DIFFERENCE`/`SQUARE`/`ERROR_*`, `JSON_QUERY` sem path, `JSON_VALUE` escalar,
  modificadores `strict`/`append`, limite de 4000 caracteres e
  `JSON_MODIFY` SET/REMOVE/APPEND do SQL Server, `UUID_SHORT` monotonico
  limitado a Int64, conversao/RAW/USER/`FROM_TZ`/`NEXT_DAY`/metadata do
  Oracle e helpers MySQL de data/semana/variancia (`TIMESTAMPDIFF`, `TO_DAYS`,
  `TO_SECONDS`, `TRUNCATE`, `UNIX_TIMESTAMP`, `USER`, `UTC_*`, `WEEKDAY`,
  `WEEK`, `WEEKOFYEAR`, `YEARWEEK`, `VAR_POP`/`VAR_SAMP`/`VARIANCE`).
  Firebird cobre `EXECUTE STATEMENT` dinamico com bindings nomeados,
  transacao autonoma/comum, `ON EXTERNAL DATA SOURCE`, identidade externa
  (`AS USER`/`ROLE`) refletida em `CURRENT_USER`/`CURRENT_ROLE`, loops
  `FOR SELECT`/`FOR EXECUTE STATEMENT ... AS CURSOR`, `BREAK`/`EXIT`,
  blocos `BEGIN` aninhados e handlers `WHEN SQLCODE`/`GDSCODE`/`SQLSTATE`/
  `EXCEPTION` com seletores e listas.
- `test_engine_procedure_signatures.py`: 7 cenarios nativos dos contratos
  `StoredProcedureSignatureTestsBase` em 9 providers, incluindo IN/OUT/return,
  `rowcount` 0, defaults tipados, `INPUT_OUTPUT` de temporal/decimal/boolean/
  texto/binario/Int64/float, politicas de Guid (Oracle/Firebird/Db2 rejeitam)
  e DateTimeOffset (Firebird rejeita).
- `test_engine_firebird_procedure_ddl.py`: 12 cenarios Firebird de
  `CREATE OR ALTER`/`ALTER`/`RECREATE`/`DROP PROCEDURE` e triggers, incluindo
  parametro default (`IN tenantId INT = 1`), rollback de DROP PROCEDURE/DROP
  TRIGGER e restauracao da execucao do trigger apos rollback.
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
- Suite do motor: 472 casos. Suite completa de `code/tests`: 563 casos.
- Extensoes (Explorer/metadata bridge): 22 casos. Benchmark: 1 caso.
- `tools/test_inventory.py`: inventario de 30 projetos C# e 4521 cenarios
  `[Fact]`/`[Theory]`, comparado com os 28 arquivos de teste Python. O relatorio
  fica em `src-py/TEST_INVENTORY.md`.
- `tools/catalog_audit.py`: 692 funcoes C# (registros multilinha e atributos
  `[ScalarFunction]`), 788 nomes nativos, **0 ausentes**.
- `tools/function_coverage.py --trace`: executa as suites normal, com
  `mysql -> mariadb` e com `sqlserver -> sqlazure`, registrando cada funcao
  realmente avaliada. Resultado: **787 de 788 funcoes executadas**,
  **99 stubs documentados do C#**, **2 construcoes de sintaxe**
  (`DEFAULT`, `EXTRACT`) e **0 sem cobertura ou justificativa**.
- A matriz por provider, excluindo as 329 funcoes universais compartilhadas,
  ficou **sem lacunas**: MariaDB 140/140, SQL Azure 84/84, PostgreSQL 58/58,
  DB2 84/84 e Firebird 25/25 nomes especificos executados.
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
