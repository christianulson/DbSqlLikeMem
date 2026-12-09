# Plano de porte do motor C# para Python

## Objetivo

Substituir a execucao baseada em `sqlite3` + SQLGlot por um motor nativo em Python,
com o mesmo modelo de schema, o mesmo parser, as mesmas validacoes e os mesmos
erros por provider do projeto `src`.

O motor antigo continua disponivel enquanto o novo nao atinge paridade. O pacote
publico `dbsqllikemem` so passa a usar o motor nativo quando a suite de
conformidade cobrir o mesmo conjunto de cenarios.

## Mapa de modulos

| Area no C# | Modulo Python |
| --- | --- |
| `Models/ColumnDef.cs` | `dbsqllikemem/engine/models.py` (`ColumnDef`) |
| `Models/TableMock.cs` | `dbsqllikemem/engine/models.py` (`TableMock`) |
| `Models/SchemaMock.cs` | `dbsqllikemem/engine/models.py` (`SchemaMock`) |
| `Models/DbMock.cs` | `dbsqllikemem/engine/models.py` (`DatabaseMock`) |
| `Models/SequenceDef.cs` | `dbsqllikemem/engine/models.py` (`SequenceDef`) |
| `Extensions/DbTypeParser.cs` | `dbsqllikemem/engine/db_types.py` |
| `Resources/SqlExceptionMessages.*` | `dbsqllikemem/engine/errors.py` |
| `Parser/SqlToken.cs`, `SqlTokenizer.cs` | `dbsqllikemem/engine/tokenizer.py` |
| `Parser/SqlQueryAst.cs`, `ExprAst.cs` | `dbsqllikemem/engine/ast.py` |
| `Parser/SqlQueryParser.cs` e helpers | `dbsqllikemem/engine/parser.py` |
| `Dialect/SqlDialectBase*.cs` | `dbsqllikemem/engine/dialect.py` |
| `Query/Execution/*` | `dbsqllikemem/engine/executor.py` |
| `Base/DbConnectionMockBase.cs` | `dbsqllikemem/engine/connection.py` |
| `Base/DbTransactionMockBase.cs` | `dbsqllikemem/engine/connection.py` (`Transaction`) |
| `Base/DbDataReaderMockBase.cs` | `dbsqllikemem/engine/connection.py` (`Cursor`) |
| `Interception/*` | `dbsqllikemem/engine/interception.py` (fase 5) |

## Fases

### Fase 0 - Fundacao

- [x] `DbType` com mapeamento para tipos Python.
- [x] Mensagens e codigos de erro por provider.
- [x] `ColumnDef`, `TableMock`, `SchemaMock`, `DatabaseMock`, `SequenceDef`.
- [x] Validacoes de coluna: tamanho obrigatorio, casas decimais, enum duplicado.
- [x] Coercao de valores e validacao de tamanho/precisao.
- [x] Tokenizer e AST.
- [x] Parser de `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `CREATE TABLE`,
      `DROP TABLE`, `CREATE SCHEMA` e comandos de transacao.
- [x] Executor do subconjunto inicial com `WHERE`, `ORDER BY`, `LIMIT/OFFSET`,
      agregados e `GROUP BY`.
- [x] Conexao DB-API nativa com transacoes por snapshot e savepoints.
- [ ] Suite de conformidade.

### Fase 1 - DDL e DML completos

- [x] `CREATE VIEW`, `CREATE INDEX`, `CREATE TEMPORARY TABLE`, `ALTER TABLE`.
- [x] `INSERT ... SELECT`.
- [x] `UPDATE ... FROM`, `DELETE ... USING`.
- [x] `RETURNING` / `OUTPUT`.
- [x] `ON DUPLICATE KEY UPDATE`, `ON CONFLICT`.
- [x] `MERGE`.
- [x] Chaves estrangeiras, indices unicos e checks.
- [x] Identity com override e geracao de valores.
- [x] `ALTER TABLE ADD CONSTRAINT`.

### Fase 2 - Consultas

- [x] `JOIN` (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `USING`).
- [x] Subqueries, `EXISTS`, `IN (SELECT ...)`.
- [x] CTEs e `WITH RECURSIVE` (recursiva, aninhada, reutilizada e CTE com `UNION`).
- [x] `UNION` / `INTERSECT` / `EXCEPT` com `ALL` (multiset), deduplicacao do acumulado em `UNION`, precedencia de `INTERSECT` e `ORDER BY`/`LIMIT` finais.
- [x] Window functions e frames basicos.
- [x] JSON (`->`, `->>`, `JSON_VALUE`, `OPENJSON`, `JSON_TABLE`, `FOR JSON`).
- [x] `APPLY`, `PIVOT` com multiagregado/aliases, `UNPIVOT` com `INCLUDE NULLS`, `STRING_SPLIT`.
- [x] Funcoes de tabela principais por provider.
- [ ] `OPENJSON` com `WITH` completo e `JSON_TABLE` com `NESTED PATH`.

### Fase 3 - Dialetos e versoes

- [ ] Regras de versao comportamentais por provider.
- [ ] Tipos nativos por provider.
- [ ] Mensagens e codigos de erro por provider.
- [ ] Sintaxe especifica: `LIMIT`/`FETCH`, `TOP`, `ROWNUM`, `FIRST/SKIP`,
      `NEXTVAL`, `NEXT VALUE FOR`, `GEN_ID`, `DUAL`, `RDB$`.

### Fase 4 - Estado e transacoes

- [ ] Isolamento por provider.
- [x] Savepoints com `release` suportado/nao suportado.
- [x] Tabelas temporarias de conexao e globais (conexao).
- [x] Triggers `AFTER`/`BEFORE`/`INSTEAD OF` `INSERT/UPDATE/DELETE` com `WHEN`, multi-row, ordem de criacao, `IF NOT EXISTS` e `DROP TRIGGER IF EXISTS`.
- [x] Particionamento de tabelas RANGE/LIST/HASH com roteamento e `PARTITION (...)`.
- [x] Sequencias com semantica transacional por provider (contador compartilhado).

### Fase 5 - Diagnostico

- [x] `ExecutionPlan` com historico, custo estimado, linhas, seletividade, throughput, avisos e recomendacoes.
- [x] Metricas por fase no formato do mock C#.
- [x] Interceptacao nativa (eventos, pipeline, fault injection, logging).
- [x] Mensagens localizadas em pt/en/es/fr/it/de.

### Fase 6 - Integracoes e ferramentas

- [x] Adaptador DB-API do motor nativo na API publica (`engine="native"`).
- [x] SQLAlchemy usando o motor nativo, incluindo metadata Core e `PRAGMA table_info`.
- [x] CLI, gerador local, gerador de catalogo, `apply_catalog_object` e benchmark com `engine="native"`.
- [x] Template do Explorer executado no motor nativo.
- [ ] Metadata bridge lendo catalogos externos (fora do motor de execucao).
- [x] Suite de conformidade espelhando os testes do `src` (cenarios representativos).

## Estado atual

- Fundacao concluida: tipos, erros, modelos, tokenizer, AST, parser, dialeto,
  executor e conexao DB-API nativa.
- Subconjunto executavel: `SELECT` (joins, filtros, `ORDER BY`, `LIMIT/OFFSET`,
  agregados, `GROUP BY`, `HAVING`, `DISTINCT`, `UNION`/`INTERSECT`/`EXCEPT`,
  CTEs recursivas e subqueries), `INSERT`/`UPDATE`/`DELETE` com `RETURNING`,
  `INSERT ... SELECT`, `INSERT DEFAULT VALUES`, `ON CONFLICT`, `MERGE` com
  clausulas ordenadas e condicionais (`WHEN MATCHED`/`NOT MATCHED BY TARGET`/
  `BY SOURCE`, `UPDATE`/`DELETE`/`INSERT`/`DO NOTHING`) e fonte por subquery,
  `CREATE TABLE [AS SELECT]`, `CREATE TEMPORARY TABLE`, `CREATE SCHEMA`,
  `CREATE VIEW`, `CREATE INDEX`, `CREATE SEQUENCE`, `ALTER TABLE` e `DROP`.
- Constraints: chave primaria, `UNIQUE`, `FOREIGN KEY` com
  `ON DELETE`/`ON UPDATE` (`NO ACTION`, `RESTRICT`, `CASCADE`, `SET NULL`,
  `SET DEFAULT`) e `CHECK`.
- Estado: identity, defaults escalares e temporais, transacoes por snapshot,
  savepoints e comandos SQL de transacao, tabelas temporarias por conexao.
- Rotinas: procedures com assinatura/direcoes/valores padrao tipados
  (`int`, `float`, `Decimal`, `bool`, `UUID`, `datetime`, `bytes`, `str`),
  `INPUT_OUTPUT` preservando o valor inicial, callbacks Python
  (tupla, `ProcedureResult`), validacao de parametro ausente/nulo,
  `CREATE OR REPLACE`/`CREATE OR ALTER`/`ALTER`/`RECREATE`/`DROP PROCEDURE` e funcoes com
  defaults/aridade,
  `CREATE FUNCTION`/`DROP FUNCTION` escalares, funcoes por schema, `ALTER FUNCTION`,
  triggers `AFTER`/`BEFORE`/`INSTEAD OF` com `ALTER`/`CREATE OR ALTER`/
  `RECREATE`/`DROP`, e `EXECUTE BLOCK` com variaveis, `IF`, `WHILE`, `FOR SELECT`,
  `SELECT INTO`, `EXECUTE STATEMENT INTO`, `LEAVE`, `EXCEPTION` nomeada,
  `WHEN ... DO`, `WHEN SQLCODE`, `WHEN SQLSTATE`, `WHEN GDSCODE`, mensagens
  personalizadas e `SQLERRM`.
- Consultas analiticas: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`,
  `PERCENT_RANK`, `CUME_DIST`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`,
  `NTH_VALUE` e agregados com `OVER`. Bordas: `CUME_DIST` considera peer groups
  anteriores e posteriores, offsets/buckets/nth negativos ou zero sao rejeitados
  como no C#, `LAG`/`LEAD` aceitam offset 0 e default, e frames
  `ROWS`/`RANGE`/`UNBOUNDED`/`CURRENT ROW` sao suportados.
- JSON: operadores `->`/`->>`, funcoes escalares, `JSON_TABLE`, `OPENJSON`,
  `STRING_SPLIT` e `FOR JSON`.
- Tabelas: `PIVOT`, `UNPIVOT`, `APPLY`, derivadas (`FROM (SELECT ...) x`) e
  particionamento RANGE/LIST/HASH com roteamento, `PARTITION (...)`, coluna
  direta ou expressao `YEAR(col)` e pruning por predicados (`=`, `<>`, `IN`,
  `NOT IN`, `BETWEEN`, `NOT BETWEEN`, comparacoes, `LIKE`, `REGEXP`,
  `IS NULL`/`IS NOT NULL`, `CAST`, `UPPER`/`LOWER`, colunas qualificadas,
  parametros e `AND`/`OR`/`NOT`).
- Funcoes temporais comuns: `YEAR`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND`,
  `EXTRACT(unit FROM expr)`, literais `DATE`/`TIME`/`TIMESTAMP` e
  `INTERVAL amount unit` em `DATE_ADD`/`DATE_SUB`/`ADDDATE`/`SUBDATE`,
  aceitando `date`/`datetime` e texto ISO.
- Catalogo de funcoes em `engine/provider_functions.py`: texto compartilhado
  (`ASCII`, `CHAR`, `LEFT`, `RIGHT`, `INSTR`, `LOCATE`, `POSITION`, `LPAD`,
  `RPAD`, `REVERSE`, `REPEAT`, `REPLICATE`, `SPACE`, `TRANSLATE`,
  `BIT_LENGTH`, `OCTET_LENGTH`, `SPLIT_PART`, `STUFF`, `CHARINDEX`,
  `PATINDEX`, `QUOTENAME`, `SUBSTRING_INDEX`, `INITCAP`, `CONCAT_WS`, `MD5`,
  `SHA*`, `SOUNDEX`, `DIFFERENCE`, `MID`) e temporais por provider
  (`DATE_ADD`/`DATE_SUB`, `DATEADD`, `TIMESTAMPADD`, `DATEDIFF`,
  `TIMESTAMPDIFF`, `DATEPART`, `DATENAME`, `DATE_TRUNC`, `DATE_FORMAT`,
  `STR_TO_DATE`, `TO_CHAR`, `TO_DATE`, `TO_TIMESTAMP`, `LAST_DAY`, `NEXT_DAY`,
  `ADD_MONTHS`, `MONTHS_BETWEEN`, `ADD_DAYS`, `TO_DAYS`, `TO_SECONDS`,
  `UNIX_TIMESTAMP`, `SEC_TO_TIME`, `TIME_TO_SEC`, `PERIOD_ADD`, `PERIOD_DIFF`
  e partes como `DAYNAME`, `MONTHNAME`, `DAYOFWEEK`, `DAYOFYEAR`, `WEEK`,
  `WEEK_ISO`, `QUARTER`; bordas conferidas: `MAKETIME`/`SEC_TO_TIME` retornam
  `TimeSpan` (`timedelta`), `PERIOD_*` validam mes, `NEXT_DAY` normaliza a data e
  aceita abreviacoes, `MIDNIGHT_SECONDS` cobre DB2 e MySQL, `WEEKOFYEAR`/`YEARWEEK`
  usam semana ISO), JSON/MySQL (`JSON_PRETTY`, `JSON_QUOTE`,
  `JSON_UNQUOTE`, `JSON_KEYS`, `JSON_CONTAINS`, `JSON_CONTAINS_PATH`,
  `JSON_SET`, `JSON_REMOVE`, `JSON_SEARCH`, `JSONB_EXTRACT`, `JSON_DATAGUIDE`,
  `JSON_TRANSFORM`, `REGEXP_SPLIT_TO_ARRAY`, `STRING_TO_ARRAY`, funcoes
  tabulares `JSON_EACH`/`JSONB_EACH`/`JSON_TREE`/`JSONB_TREE`). Bordas
  conferidas: `JSON_TYPE` com tipos maiusculos (`OBJECT`, `INTEGER`, `DOUBLE`,
  `BOOLEAN`, `NULL`), `JSON_CONTAINS` com contencao profunda e path, `JSON_VALID`
  retornando 1/0, `JSON_PRETTY` com 2 espacos e `JSON_QUOTE` com escaping do
  `System.Text.Json` (`\u00XX`)), binario/compressao/hash (`HEX`,
  `UNHEX`, `TO_HEX`, `BIT_COUNT`, `CRC32`, `COMPRESS`, `UNCOMPRESS`,
  `UNCOMPRESSED_LENGTH`), UUID/rede (`UUID`, `UUID_SHORT`, `IS_UUID`,
  `CHAR_TO_UUID`, `UUID_TO_CHAR`, `GEN_UUID`, `INET_ATON`, `INET_NTOA`,
  `INET6_ATON`, `INET6_NTOA`, `IS_IPV4`, `IS_IPV6`, `IS_IPV4_COMPAT`,
  `IS_IPV4_MAPPED`), arrays (`ARRAY[...]`/multidimensional, colunas `TIPO[]`, cast textual `{...}`, dimensoes por eixo, `ARRAY_LENGTH`, `ARRAY_UPPER`, `ARRAY_LOWER`,
  `ARRAY_DIMS`, `ARRAY_NDIMS`, `ARRAY_POSITION`, `ARRAY_POSITIONS`,
  `ARRAY_TO_STRING`, `ARRAY_TO_JSON`, `ARRAY_APPEND`, `ARRAY_PREPEND`,
  `ARRAY_CAT`, `ARRAY_REMOVE`, `ARRAY_REPLACE`, `CARDINALITY`). Bordas:
  `ARRAY_PREPEND` usa `(elemento, array)` e elementos `NULL` sao preservados em
  append/prepend/remove/replace/position; XML (mesmo
  retorno nulo do C#), criptografia MySQL (`AES_ENCRYPT`/`AES_DECRYPT`,
  `DES_ENCRYPT`/`DES_DECRYPT` com DES ECB/PKCS#7 real em `_des.py`,
  `ENCODE`/`DECODE`, `ENCRYPT`). Bordas: chave XOR zero-padded/reciclada,
  `ENCRYPT` = SHA-256 de salt+texto, padding DES invalido -> `NULL`), funcoes de
  sistema (`VERSION`, `DATABASE`, `SCHEMA`, `CONNECTION_ID`, usuarios, metadata
  SQL Server `DB_ID`/`OBJECT_ID`/`OBJECT_NAME`/`COLUMNPROPERTY` (por id ou nome)/
  `COL_LENGTH` qualificado/`TYPE_ID`/`TYPE_NAME`/`TYPEPROPERTY`/`SUSER_*`,
  `CONTEXT_INFO`/`SESSION_CONTEXT`/`HOST_*`/roles (`IS_MEMBER`, `IS_ROLEMEMBER`,
  `IS_SRVROLEMEMBER` com diferenca SQL Server/SQL Azure) e Oracle
  `SYS_CONTEXT`/`USERENV`) e
  formatos de `TO_CHAR` com mascaras numericas e timezone (`TZH`, `TZM`,
  `TZR`, `TZD`), `TO_NUMBER`/`DEC`, `DATE_FORMAT`, `TIME_FORMAT`,
  `STR_TO_DATE`, `FROM_UNIXTIME`, `FROM_DAYS`, `GET_FORMAT` e `CONVERT_TZ`
  (bordas: entrada invalida/format vazio -> `NULL`, offsets `UTC`/`GMT`/`SYSTEM`/`±HH:MM`),
  funcoes numericas (`BIN`, trigonometria, `DEGREES`, `RADIANS`, `EXP`, `LN`,
  `LOG`, `LOG10`, `LOG2`, `PI`, `RAND`), agregados estatisticos/bitwise
  (`STDDEV*`, `STDEV` amostral, `VARIANCE*`, `VAR*`, `BIT_AND`/`BIT_OR`/`BIT_XOR`,
  `BOOL_AND`/`BOOL_OR`/`EVERY`, `MEDIAN`, `ANY_VALUE`, `CV`, `CORR`, `COVAR_*`,
  `REGR_*`, `APPROX_*`, `STATS_*`), agregados de string/JSON
  (`STRING_AGG`, `GROUP_CONCAT`, `LISTAGG`, `LIST`, `JSON_ARRAYAGG`, `JSON_AGG`,
  `JSONB_AGG`, `JSON_OBJECTAGG`, `JSON_GROUP_OBJECT`, `ARRAY_AGG`, `COLLECT`),
  `PERCENTILE`/`PERCENTILE_CONT`/`PERCENTILE_DISC`, `CHECKSUM_AGG` com componentes
  por tipo (float/decimal/data/string) iguais ao `CHECKSUM` escalar e formatacao
  (`FORMAT` numerico MySQL, mascaras .NET de data/numero, formatos padrao
  `d`/`D`/`t`/`T`/`f`/`F`/`g`/`G`/`s`/`u`/`o`/`R`, culturas
  `en-US`/`pt-BR`/`de-DE`/`fr-FR`/`ru-RU`/`de-CH`/`ja-JP`/`th-TH`/`ar-SA`/`fa-IR`/`he-IL`
  e eras japonesas, `PRINTF`, `FORMAT_BYTES`, `FORMAT_PICO_TIME`), utilitarios (`CHR`, `DATALENGTH`,
  `ISNUMERIC`, `ISDATE`, `LCM`, `DIV`, `ELT`, `MAKE_SET`, `EXPORT_SET`,
  `HEXTORAW`, `RAWTOHEX`, `FORMATMESSAGE`, `CONV`, `MAKE_*`, `EOMONTH`,
  `JULIANDAY`), regex (`REGEXP_LIKE`, `REGEXP_REPLACE`, `REGEXP_SUBSTR`,
  `REGEXP_INSTR`, `REGEXP_COUNT`, `REGEXP_MATCH`, com posicao/ocorrencia/
  `return_option`/flags por provider) e plataforma (`NLS_*`, `NLSSORT`, `APPLOCK_*`,
  `FILE_*`, `CHECKSUM`/`BINARY_CHECKSUM`, `ORA_HASH`, `STANDARD_HASH`, `NEWID`,
  `SQUARE`, `REMAINDER`,
  `WIDTH_BUCKET`, `STR`, `TYPEOF`, `UNIXEPOCH`, `FROM_TZ`, `TO_DSINTERVAL`,
  `TO_YMINTERVAL`, `DECOMPRESS`, `COMPRESS`, `LNNVL`, `MAKE_INTERVAL`, `DEPTH`, `DEREF`,
  `DUMP`, `EXISTSNODE`, `LIKELY`/`UNLIKELY`/`LIKELIHOOD`, `CONTAINS`/`FREETEXT`/
  `MATCH_AGAINST`, `ROW_COUNT`/`FOUND_ROWS`, rede (`HOST`, `HOSTMASK`, `NETMASK`,
  `NETWORK`, `MASKLEN`, `INET_SAME_FAMILY`), conversao/intervalo (`VALIDATE_CONVERSION`,
  `NEW_TIME`, `NUMTODSINTERVAL`, `NUMTOYMINTERVAL`, `TIMEDIFF`,
  `DATETIMEOFFSETFROMPARTS`), `MEMBER_OF`, `NORMALIZE`, `MIN_SCALE`, `CHARSET`,
  `COLLATION`, `COERCIBILITY`, `UNISTR`, `UNISTR_QUOTE`, `TO_ASCII`, fuso
  horario (`SWITCHOFFSET`, `TODATETIMEOFFSET`, `DATEPART`/`DATENAME` com
  `tz`/`tzoffset`, `SYS_EXTRACT_UTC`, `TO_TIMESTAMP_TZ`), `DATALENGTH`, `CHR`,
  `AGE`, `PARSE_IDENT`, `PARSENAME`, `MAKE_TIMESTAMPTZ`, `QUOTE`, `ORD`, `NANVL`,
  `ERROR_*`, `SCN_*`, `TO_BINARY_DOUBLE`/`TO_BINARY_FLOAT`, `TYPEOF`, `ZEROBLOB`).
- "Agora" temporal por provider: UTC em SQLite/SQL Server/SQL Azure/PostgreSQL/
  MySQL/MariaDB/Db2 e local em Oracle/Firebird, incluindo `CURRENT_*`, `GETDATE`,
  `SYSDATE`, `SYSTIMESTAMP`, `SYSUTCDATETIME`, `SYSDATETIMEOFFSET`,
  `STATEMENT_TIMESTAMP`, `TRANSACTION_TIMESTAMP` e `CLOCK_TIMESTAMP`.
- Utilitarios de texto/numéricos com bordas conferidas no C#: `ASCII`/`CHAR`,
  `LEFT`/`RIGHT`, `LPAD`/`RPAD`, `STUFF`, `CHARINDEX`/`PATINDEX`, `QUOTENAME`,
  `SOUNDEX`/`DIFFERENCE`, `TRANSLATE`, `SPLIT_PART`/`SUBSTRING_INDEX`,
  `BIT_LENGTH`/`OCTET_LENGTH`, `BIN`/`DIV`, `MD5`/`SHA1`/`SHA2`,
  `INITCAP`/`NLS_INITCAP`, `RAND(seed)` (sequencia .NET e formula SQL Server),
  `CONV`, `ELT`/`MAKE_SET`/`EXPORT_SET`, `MOD` (sinal do dividendo),
  `ROUND`/`TRUNC` (away-from-zero/truncado), `POWER`/`SQRT` e
  `GREATEST`/`LEAST` com `NULL`.
- Provedores: nove perfis com versoes simuladas, collation, tipos nativos,
  paginacao (`LIMIT`/`OFFSET`/`FETCH`/`FIRST`/`SKIP`) e sequencias por sintaxe.
- Diagnostico: historico de planos com custo estimado, linhas lidas, seletividade,
  throughput, avisos e recomendacoes; metadados formatados em en/pt/es/fr/it/de;
  metricas por fase; interceptacao nativa;
  wrapper de timing estilo MiniProfiler (`Profiler`, `ProfiledConnection`,
  `ProfiledCursor`) com passos, duracao, `rowcount`, falhas e metricas.
- Mensagens localizadas em pt/en/es/fr/it/de.
- Ferramentas: SQLAlchemy nativo, CLI `query`/`generate` com `--engine native`,
  gerador de catalogo com `load_catalog_fixture(engine="native")`, benchmark
  com `--engine native`, metadata bridge com `render-fixture --engine native`
  e templates do Explorer (tabela, view, indice, trigger, sequence, procedure
  e function) executados no motor nativo; auditoria de catalogo em
  `tools/catalog_audit.py`; inventario de cobertura em
  `tools/function_coverage.py` e `FUNCTION_COVERAGE.md`.
- Testes: 50 casos em `test_engine_native.py`, 71 em `test_engine_fidelity.py`,
  3 em `test_engine_provider_matrix.py`, 24 em `test_engine_parser_features.py`,
  12 em `test_engine_core_features.py`, 8 em `test_engine_transactions_native.py`,
  6 em `test_engine_plans.py`, 10 em `test_engine_ddl_scenarios.py`,
  11 em `test_engine_provider_scenarios.py`, 13 em `test_engine_dml_scenarios.py`,
  13 em `test_engine_integrations.py`, 4 em `test_engine_schema.py`,
  3 em `test_engine_universal_equivalence.py`, 22 nas extensoes e 1 no
  benchmark; 229 casos na suite do motor e 320 em `code/tests`.
- Inventario C#: `tools/test_inventory.py` mapeia 30 projetos e 4521 cenarios
  `[Fact]`/`[Theory]` para os 28 arquivos Python, com relatorio em
  `TEST_INVENTORY.md`. Integracoes .NET sao marcadas como N/A e os equivalentes
  SQLAlchemy/DB-API/CLI ficam nas extensoes.
- Compatibilidade de parser: `TOP` restrito a SQL Server/SQL Azure, `FIRST` a
  Firebird, `LIMIT` aos providers que o suportam, `ON CONFLICT` a
  SQLite/PostgreSQL, `ON DUPLICATE KEY` a MySQL/MariaDB, `RETURNING` a
  SQLite/PostgreSQL/MariaDB/Firebird, CTE `MATERIALIZED` a PostgreSQL e
  `ALTER TABLE ADD ... NOT NULL DEFAULT NULL` rejeitado. `CREATE SEQUENCE
  ... OWNED BY` do PostgreSQL e aceito e registrado. Versoes simuladas aplicam
  `feature_min_versions`: CTE/window no MySQL 8.0, `MATERIALIZED` no PostgreSQL,
  `ON CONFLICT`, `MERGE`, `RETURNING` no MariaDB 10.5, `OFFSET/FETCH` e
  `SEQUENCE` no SQL Server 2012 e `JSON_TABLE` no MariaDB 10.6. Locking
  clauses `FOR UPDATE`/`FOR SHARE`/`NOWAIT`/`SKIP LOCKED`/`LOCK IN SHARE MODE`
  sao aceitas em MySQL/MariaDB/PostgreSQL e rejeitadas nos demais dialetos.
  `SELECT ... INTO` cria a tabela destino em SQL Server/SQL Azure/PostgreSQL e
  e rejeitado nos demais dialetos. Indices funcionais aceitam expressoes
  `((UPPER(col)))`, aplicam unicidade e sao removidos por `DROP INDEX`.
  MySQL aceita charset introducers (`_utf8mb4'...'`, `_cp850"..."`,
  `_binary'...'`) em literais e expressoes de indice. `UPDATE ... FROM ... JOIN`
  e `UPDATE ... JOIN ... SET` atualizam a partir de select derivado agregado,
  incluindo materializacao de `SUM` com escala decimal. `DELETE ... USING`
  aceita select derivado e `DELETE alias FROM ... JOIN` remove as linhas
  correspondentes em SQL Server/SQL Azure/MySQL/MariaDB. `ON CONFLICT` aceita
  `ON CONSTRAINT`, colunas alvo com `WHERE`, `DO UPDATE ... WHERE` e respeita
  `EXCLUDED`. MySQL/MariaDB aceitam `SQL_CALC_FOUND_ROWS`, `FOUND_ROWS()` e
  `ROW_COUNT()`; PostgreSQL, Oracle, SQL Server e SQL Azure aceitam
  `ROW_COUNT()`, SQL Server/SQL Azure tambem aceitam `FOUND_ROWS()` e SQLite
  rejeita os dois helpers. `ON DUPLICATE KEY UPDATE` retorna `rowcount` 1 para
  insert, 2 para update efetivo e 0 quando nao ha alteracao.
  `ALTER TABLE ADD COLUMN` com default preenche linhas existentes e rejeita
  `NOT NULL DEFAULT NULL` e coluna duplicada. `EXECUTE BLOCK` aceita
  parametros declarados com default/`?`, `RETURNS` e soma o `rowcount` das DML
  internas. Procedures Firebird aceitam declaracoes antes do `BEGIN`, `RETURNS`
  e `SELECT ... INTO`/`FOR SELECT ... INTO` no corpo.
- Auditoria: `tools/catalog_audit.py` agora le registros multilinha e atributos
  `[ScalarFunction]`, comparando 692 funcoes C# com 764 nomes nativos, sem nomes
  ausentes. A auditoria revelou 168 nomes que nao estavam no catalogo nativo;
  todos foram implementados ou documentados como stub `NULL` equivalente ao C#.
  Os 99 stubs sao verificados como `NULL` em 150 combinacoes provider/funcao por
  `test_engine_stub_contracts.py`.
- Cobertura: `tools/function_coverage.py --trace` executa as suites normal,
  `mysql -> mariadb` e `sqlserver -> sqlazure`, registrando cada funcao
  realmente avaliada pelo motor nativo. Resultado: 762 de 764 funcoes
  executadas, 99 stubs documentados do C#, 2 construcoes de sintaxe
  (`DEFAULT`, `EXTRACT`) e 0 sem cobertura ou justificativa.
- Matriz por provider sem lacunas nos nomes especificos: MariaDB 140/140,
  SQL Azure 86/86, DB2 84/84 e Firebird 4/4. As 320 funcoes universais
  compartilhadas sao exercitadas pela matriz escalar/agregada comum e pelo
  trace unico, com 319 exercitadas e 1 stub documentado. A equivalencia de
  implementacao e verificada por `test_engine_universal_equivalence.py`:
  os 9 profiles expoem o mesmo conjunto e todas resolvem pelo mesmo handler
  global ou pelo mesmo caminho de agregado.

Calendarios nao-gregorianos padrao do .NET estao cobertos: `ar-SA` (UmAlQura),
`fa-IR` (persa) e `th-TH` (budista). `he-IL` e `ja-JP` usam o calendario
gregoriano como padrao no runtime .NET e foram alinhados a ele, incluindo nomes
de meses, dias e eras.

## Escopo das integracoes .NET

Dapper, EF Core, NHibernate, LinqToDB e extensoes VS/VS Code dependem do runtime
.NET e nao possuem equivalente 1:1 em Python. Eles nao fazem parte do motor SQL
simulado e nao sao migrados. O contrato coberto no lado Python e: DB-API 2.0,
SQLAlchemy, CLI/Explorer/metadata bridge/benchmark, SQLAlchemy como equivalente
de acesso a dados e `Profiler` como equivalente do MiniProfiler. A
compatibilidade avaliada e a do comportamento SQL e da API de acesso a dados.

## Regras de implementacao

- Identificadores sao case-insensitive na resolucao e preservam a grafia original.
- Comparacao textual segue `TextComparison` do dialeto (ordinal ignore case por padrao).
- `NULL` em comparacao produz desconhecido e `WHERE` trata como falso.
- Erros de constraint usam os mesmos codigos do mock C#:
  `1062` duplicidade, `1054` coluna desconhecida, `1048` nulo, `1452`/`1451`
  chave estrangeira, `1406` dado longo, `1265` truncamento.
- Toda alteracao de estado passa por `DatabaseMock.lock`.
- Transacoes usam snapshots completos das tabelas, como no mock C#.
- Nenhum modulo do motor nativo importa `sqlite3` ou `sqlglot`.

## Validacao

- Testes em `src-py/code/tests/engine/`.
- A suite usa `unittest`, no mesmo padrao das demais pastas.
- Cada caso deve ter um equivalente no `src` ou uma nota explicando a diferenca.
