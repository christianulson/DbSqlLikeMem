# DbSqlLikeMem para Python

Banco SQL em memória para testar código Python que usa DB-API. Cada `Database` tem seu próprio estado e pode abrir várias conexões que compartilham os mesmos dados.

## Organização

| Pasta | Área correspondente em C# |
| --- | --- |
| `code/dbsqllikemem/` | Núcleo, integrações, Auto, CSV e geradores |
| `code/dbsqllikemem/providers/` | Um módulo por provedor, com versões e regras de sintaxe próprias |
| `code/dbsqllikemem/interception/` | Interceptação de conexões, comandos e transações |
| `code/dbsqllikemem/scalar_functions/` | Declaração e registro de funções escalares por provedor e versão |
| `code/tests/` | Testes do núcleo, dos provedores e das ferramentas |
| `extensions/` | Explorer, geração de fixtures por objeto, bridge de metadados e testes próprios |
| `benchmark/` | Benchmark e seus testes |

Os componentes compartilham o `pyproject.toml` de `src-py` e são instalados em conjunto.

## Instalação

```powershell
py -m pip install -e .\src-py
```

A biblioteca requer Python 3.11 ou superior. O dialeto de execução é SQLite. As consultas dos demais provedores passam por uma etapa de tradução com SQLGlot.

## Exemplo

```python
from dbsqllikemem import Column, Database

with Database("postgresql", version=17) as db:
    db.add_table("users", Column("id", int), Column("name", str, nullable=False), primary_key=("id",))
    db.seed("users", ("id", "name"), [(1, "Alice")])

    with db.session(plan_history=8) as connection:
        rows = connection.execute(
            "SELECT name FROM users WHERE id = %s",
            (1,),
        ).fetchall()
        assert rows == [("Alice",)]
        print(connection.last_execution_plan)
```

`Database.session()` faz commit ao sair com sucesso e rollback em caso de exceção. `Database.connect()` entrega uma conexão que o chamador fecha. Use `dbsqllikemem.connect()` para uma conexão avulsa.

## Lotes SQL

`execute()` aceita várias instruções separadas por ponto e vírgula no mesmo texto. As instruções do lote compartilham os parâmetros vinculados. Quando os parâmetros são posicionais, a ordem cobre o lote inteiro. Use `connection.execute_batch([BatchCommand(sql, parâmetros), ...])` para fornecer uma coleção diferente a cada comando.

```python
from dbsqllikemem import Database

with Database("sqlite") as db, db.session() as connection:
    with connection.execute("SELECT ? AS first; SELECT ? AS second", (10, 20)) as cursor:
        assert cursor.fetchall() == [(10,)]
        assert cursor.nextset()
        assert cursor.fetchall() == [(20,)]
```

Cada conjunto de resultados fica em memória para leitura por `nextset()`. Os comandos sem colunas ficam fora dessa sequência. `cursor.rowcount` agrega as linhas afetadas pelo lote. No T-SQL, lotes DDL sem contagem retornam `-1` conforme o contrato original. Em SQL Server e SQL Azure, `SELECT @@ROWCOUNT` e `SELECT ROWCOUNT()` consultam a contagem da instrução anterior que a atualizou. A execução do lote segue os comandos de transação informados no SQL.

## Transações

Use `connection.begin_transaction(IsolationLevel.SERIALIZABLE)` para obter um handle com o nível de isolamento solicitado pelo mock. Chame `commit()` para confirmar. Ao fechar o handle, uma transação ainda ativa sofre rollback. O modo de bloqueio efetivo é o do SQLite, configurável por `mode="DEFERRED"`, `"IMMEDIATE"` ou `"EXCLUSIVE"`.

```python
from dbsqllikemem import Database, IsolationLevel

with Database("sqlserver") as db, db.session() as connection:
    connection.execute("CREATE TABLE events (id INTEGER)").close()
    with connection.begin_transaction(IsolationLevel.SERIALIZABLE) as transaction:
        connection.execute("INSERT INTO events VALUES (1)").close()
        connection.execute("SAVE TRANSACTION checkpoint").close()
        connection.execute("INSERT INTO events VALUES (2)").close()
        connection.execute("ROLLBACK TRANSACTION checkpoint").close()
        transaction.commit()
```

As operações de savepoint usam nomes sem distinção de caixa e exigem uma transação ativa. A liberação pela API preserva savepoints posteriores. Em SQL Server e SQL Azure, `RELEASE SAVEPOINT` textual é aceito como operação vazia, e `release()` sinaliza que a operação é indisponível.

## Procedures

Registre uma assinatura com `Database.add_procedure(ProcedureDef(...))` para simular os contratos de entrada, saída e retorno do C#. As procedures registradas com `Database.register_procedure(...)` continuam executando o callback Python.

```python
from dbsqllikemem import Database, ProcedureDef, ProcedureParameter

with Database("sqlserver") as db:
    db.add_procedure(ProcedureDef(
        "sp_status",
        required_in=(ProcedureParameter("tenant_id", int),),
        out_params=(ProcedureParameter("code", int),),
        return_param=ProcedureParameter("status", int),
    ))
    with db.session() as connection, connection.cursor() as cursor:
        values = cursor.callproc("sp_status", {"tenant_id": 9, "code": None, "status": None})
        assert values == (9, 0, 0)
        assert cursor.return_value == 0
```

Com uma assinatura registrada, `callproc` aceita valores posicionais na ordem da assinatura, mapeamentos por nome ou uma sequência de `ProcedureArgument` para explicitar as direções. O SQL textual `CALL sp_status(@tenant_id, @code, @status)` usa os parâmetros fornecidos ao cursor, seguindo o comportamento do mock C#. `cursor.procedure_parameters` expõe os valores após a chamada e `ProcedureError.error_code` fornece o código do mock original.

## Funções escalares

O perfil registra as funções portadas em cada conexão, com os tipos SQL de retorno disponíveis em `database.scalar_functions`. O MariaDB oferece `LENGTHB` e, a partir da versão simulada 10.8, `CRC32C`. O Firebird oferece `HEX`, `UNHEX`, `HEX_ENCODE`, `HEX_DECODE`, `BASE64_ENCODE`, `BASE64_DECODE`, `MD5`, `CRYPT_HASH` e `DATEADD`.

```python
from dbsqllikemem import Database

with Database("mariadb", "10.8") as db, db.session() as connection:
    with connection.execute("SELECT LENGTHB(%s), CRC32C(%s)", ("é", "123456789")) as cursor:
        assert cursor.fetchone() == (2, 3808858755)
```

No Firebird, `CRYPT_HASH(valor USING algoritmo)` aceita MD5, SHA1, SHA256 e SHA512, e devolve bytes. `DATEADD(quantidade unidade TO valor)` aceita datas e timestamps ISO e devolve um timestamp como texto. As expressões `CURRENT DATE`, `CURRENT TIME` e `CURRENT TIMESTAMP` também aceitam a grafia com sublinhado. Literais como `'TODAY'` e `'NOW'` usam o relógio local em consultas. As formas sem aspas de `TODAY`, `TOMORROW`, `YESTERDAY` e `NOW` são resolvidas em consultas escalares sem tabela, inclusive nas consultas simples a `RDB$DATABASE`.

Nos módulos do provedor, `ScalarFunctionRegistry.function()` associa um nome e um tipo SQL a um callback Python. O decorador aceita uma versão mínima e pode ser combinado com outros decoradores para registrar aliases. Para registrar uma função em uma conexão específica, use `SqlFunction(nome, callback).register(connection)`.

### Funções armazenadas

Use `Database.add_function(FunctionDef(...))` para registrar ou substituir uma função escalar SQL nas sessões da fixture. O corpo é uma expressão no dialeto do provedor. A execução resolve os argumentos por nome ou posição e usa a transação da sessão que chamou a função.

```python
from dbsqllikemem import Database, FunctionDef, FunctionParameter

with Database("postgresql") as db, db.session() as connection:
    db.add_function(FunctionDef(
        "public.adjust",
        "amount + adjustment",
        (FunctionParameter("amount", "integer"), FunctionParameter("adjustment", "integer", "2")),
        "integer",
    ))
    with connection.execute("SELECT public.adjust(%s)", (40,)) as cursor:
        assert cursor.fetchone() == (42,)
```

O registro aceita chamadas com argumentos posicionais e valores padrão escalares. `CREATE FUNCTION` e `DROP FUNCTION` seguem a sintaxe dos perfis C#. O Firebird exige a versão 3.0 ou posterior. PostgreSQL, Oracle e Db2 também aceitam `CREATE OR REPLACE FUNCTION`. No perfil SQLite, use `Database.add_function()`.

```sql
CREATE FUNCTION public.adjust(amount INTEGER, adjustment INTEGER DEFAULT 2)
RETURNS INTEGER AS 'SELECT amount + adjustment' LANGUAGE SQL;
SELECT public.adjust(40);
DROP FUNCTION public.adjust(INTEGER, INTEGER);
```

Use `begin_transaction()` para reverter os comandos DDL de funções com rollback ou savepoint. Dentro de lotes, os parâmetros declarados no corpo continuam locais à função. O suporte é escalar e abrange um único `RETURN` ou, no PostgreSQL, um `SELECT` escalar com `LANGUAGE SQL`.

## Interceptação

Passe `interceptors` a `Database.connect()`, `Database.session()`, `dbsqllikemem.connect()` ou `sqlalchemy_engine()`. Os callbacks de início seguem a ordem de registro. Os de conclusão e falha percorrem a ordem inversa.

```python
from dbsqllikemem import Database
from dbsqllikemem.interception import EventKind, RecordingInterceptor

def rewrite(event):
    if event.kind is EventKind.COMMAND_EXECUTING and event.sql == "SELECT ?":
        event.command.parameters = (42,)

history = RecordingInterceptor()
with Database() as db, db.session(interceptors=(rewrite, history)) as connection:
    with connection.execute("SELECT ?", (1,)) as cursor:
        assert cursor.fetchone() == (42,)

executed = next(event for event in history.events if event.kind is EventKind.COMMAND_EXECUTED)
print(executed.sql, executed.elapsed_ms)
```

`event.command` permite alterar o SQL e os parâmetros durante `COMMAND_EXECUTING`. Para `execute_batch()`, os parâmetros são o iterável de objetos `BatchCommand`. A execução e a falha compartilham o identificador do início da operação. Um comando que falha dentro do executor produz um evento de falha. Uma exceção em um callback de início interrompe a operação imediatamente.

`FaultInjectionInterceptor` recebe um predicado para simular falhas, com latência opcional em segundos. `LoggingInterceptor` e `TextWriterInterceptor` geram linhas JSON com o texto SQL, a duração e a contagem quando disponíveis. Esses registros omitem os valores vinculados. Literais escritos no texto SQL aparecem no registro.

## Métricas de execução

Ative `performance_metrics=True` ao abrir uma conexão ou sessão. Cada fase registra o número de tentativas e o tempo acumulado em nanossegundos. A chamada a `capture_performance_snapshot()` devolve uma cópia imutável dos contadores.

```python
from dbsqllikemem import Database
from dbsqllikemem.interception import RecordingInterceptor

history = RecordingInterceptor()
with Database() as db, db.session(performance_metrics=True, interceptors=(history,)) as connection:
    before = connection.capture_performance_snapshot()
    with connection.execute("SELECT ?", (42,)) as cursor:
        assert cursor.fetchone() == (42,)
    print(connection.capture_performance_snapshot().delta(before).as_dict())
```

Os eventos de sucesso e falha do comando incluem `performance_metrics` com o total da conexão e `performance_metrics_delta` com o trabalho do comando. Leituras feitas depois de `execute()` aparecem nos snapshots da conexão. Lotes podem incluir fases internas que se sobrepõem no tempo. Ative também `plan_history` para coletar `EXPLAIN QUERY PLAN` e medir a fase `sql.explain`.

## Ferramentas

| Área em `src` | Implementação disponível em `src-py` |
| --- | --- |
| Núcleo e provedores | `dbsqllikemem.Database`, conexões e cursores DB-API, DDL/DML, parâmetros, transações SQLite com controle SQL por perfil, savepoints, schemas nomeados, procedures registradas em Python, sequências e planos |
| Auto | `dbsqllikemem.auto` identifica marcadores de sintaxe para escolher o perfil de uma conexão |
| CsvReader | `dbsqllikemem.csv_reader.load_csv` carrega registros por cabeçalho em uma transação |
| Geradores de console | `dbsqllikemem generate` exporta arquivos SQLite e catálogos remotos como fixtures Python |
| Integrações ORM e ferramentas de teste | `dbsqllikemem.integrations.sqlalchemy_engine` para SQLAlchemy com perfil SQLite, `dbsqllikemem.test_tools` para fixtures e `dbsqllikemem.fidelity` para comparar resultados de duas conexões DB-API |
| SourceGenerators | `ScalarFunctionRegistry` reúne declarações por provedor e versão. `SqlFunction` registra callbacks em uma sessão |
| MiniProfiler | `performance_metrics` mede fases da execução e registra deltas nos eventos. `plan_history` coleta planos e linhas observadas |
| Explorer | `dbsqllikemem-explorer` planeja e gera arquivos Python por objeto de catálogos locais ou remotos |
| Bridge de metadados | `dbsqllikemem-metadata-bridge` lê objetos e detalhes do catálogo dos nove perfis em JSON |
| Benchmarks | `dbsqllikemem-benchmark` mede consultas parametrizadas e o custo da captura de planos |
| Projetos de teste | As pastas `tests/` de cada área reúnem os cenários portados |

```powershell
dbsqllikemem providers
dbsqllikemem query "SELECT 1" --provider sqlite
dbsqllikemem generate .\database.sqlite --with-rows --output .\fixture.py
dbsqllikemem-explorer plan .\database.sqlite --output .\fixtures --object users
dbsqllikemem-explorer generate .\database.sqlite --output .\fixtures --object users
'Data Source=.\database.sqlite' | dbsqllikemem-metadata-bridge --operation list-objects --database-type sqlite --connection-string-stdin
dbsqllikemem-benchmark --iterations 5000
py -m unittest discover -s .\src-py\code\tests
py -m unittest discover -s .\src-py\extensions\tests
py -m unittest discover -s .\src-py\benchmark\tests
```

Para usar SQLAlchemy, instale com `py -m pip install -e ".\src-py[sqlalchemy]"`.

No SQLite local, o Explorer preserva os índices e gatilhos associados a cada objeto selecionado. Cada arquivo expõe `create(connection)`. Use `--pattern`, `--template` e `--namespace` para personalizar a geração. Os comandos `plan --help` e `generate --help` listam os tokens aceitos.

### Explorer com catálogo remoto

O Explorer gera um arquivo por tabela, view, procedure, função escalar ou sequência selecionada. `plan` informa os caminhos e as notas de conversão, e `generate` grava os arquivos. Use uma conexão de fixture do provedor de origem para chamar `create(connection)`.

```powershell
$env:DB_CONNECTION_STRING | dbsqllikemem-explorer plan --provider postgresql --schema sales --object sales.orders --connection-string-stdin --output .\fixtures
$env:DB_CONNECTION_STRING | dbsqllikemem-explorer generate --provider postgresql --schema sales --object sales.orders --connection-string-stdin --output .\fixtures
```

Assim como no Explorer C#, as views remotas são representadas por tabelas com as colunas do catálogo. As procedures registram a assinatura e os valores de saída do mock. A geração de funções requer acesso à definição de uma assinatura e a um corpo escalar. Os índices recebem nomes por tabela para coexistir no SQLite. Use `{{CreateBody}}` no corpo de `create(connection)` e `{{FixtureNotes}}` em templates remotos. `{Schema}` no nome do arquivo distingue objetos homônimos de schemas diferentes.

## Geração a partir de catálogos remotos

O gerador de console consulta tabelas e sequências e produz um módulo Python com `create_database()`. Ele usa os drivers opcionais da bridge. `--schema` e `--object` podem ser repetidos para selecionar os objetos, e `--version` define a versão simulada da fixture.

```powershell
$env:DB_CONNECTION_STRING | dbsqllikemem generate --provider postgresql --schema public --object users --connection-string-stdin --output .\fixture.py
```

A fixture aplica colunas, defaults e expressões compatíveis com SQLite, chaves primárias e estrangeiras, índices e sequências. A string de conexão é usada apenas durante a leitura do catálogo. O módulo exportado reúne em `FIXTURE_NOTES` as propriedades que o backend não conseguiu representar, como chaves estrangeiras entre schemas. A opção `--with-rows` copia dados de arquivos SQLite locais.

## Bridge de metadados

Os comandos `list-objects` e `test-connection` recebem a string de conexão em `--connection-string-stdin`. O SQLite usa a biblioteca padrão. Instale o extra do provedor para acessar os demais bancos.

| Provedor | Extra | Driver |
| --- | --- | --- |
| MySQL e MariaDB | `metadata-mysql` | PyMySQL |
| PostgreSQL | `metadata-postgresql` | psycopg |
| SQL Server e SQL Azure | `metadata-sqlserver` | pyodbc e Microsoft ODBC Driver |
| Oracle | `metadata-oracle` | python-oracledb |
| Firebird | `metadata-firebird` | firebird-driver e cliente nativo |
| Db2 | `metadata-db2` | ibm_db |

```powershell
py -m pip install -e ".\src-py[metadata-postgresql]"
$env:DB_CONNECTION_STRING | dbsqllikemem-metadata-bridge --operation list-objects --database-type postgresql --connection-string-stdin
```

A bridge aceita as opções comuns de strings ADO.NET, como `Server`, `Database`, `User ID` e `Password`. Para PostgreSQL, ela também aceita uma URI nativa. SQL Server e SQL Azure aceitam strings ODBC com `Driver` ou `DSN`. Oracle usa `Data Source` para o alias TNS ou Easy Connect. A listagem inclui os tipos de objeto disponíveis no catálogo, os campos de coluna e as referências de chave estrangeira. Para rotinas e sequências, ela expõe os campos específicos do protocolo do Explorer.

## Motor nativo (em migração)

`dbsqllikemem.engine` é o porte nativo do parser, do modelo de schema e do executor do projeto `src`. Ele não usa `sqlite3` nem SQLGlot: interpreta o SQL, valida os tipos e aplica as constraints com os mesmos códigos de erro do mock C#.

O subpacote já cobre `SELECT` com joins, filtros, ordenação, limites, agregados e `GROUP BY`; `INSERT`, `UPDATE` e `DELETE`; `CREATE TABLE`, `CREATE SCHEMA` e `DROP TABLE`; chave primária, unicidade, chave estrangeira e `CHECK`; identity; transações por snapshot e savepoints. Os nove provedores e as versões simuladas estão disponíveis no perfil do dialeto.

A API pública `dbsqllikemem.Database` continua executando sobre SQLite por padrão. Para usar o motor nativo, informe `engine="native"` ou importe `dbsqllikemem.native`:

```python
from dbsqllikemem import Database

with Database("sqlserver", 2022, engine="native") as db:
    with db.session() as connection:
        connection.execute(
            "CREATE TABLE users (id INT IDENTITY PRIMARY KEY, name NVARCHAR(100) NOT NULL)"
        )
        connection.execute("INSERT INTO users (name) VALUES (?)", ("Alice",))
        print(connection.execute("SELECT id, name FROM users").fetchall())
```

O motor nativo também expõe `dbsqllikemem.engine.interception` (eventos, recording, fault injection e logging), `engine.integrations.sqlalchemy_engine` para SQLAlchemy, `engine.profiler` (`Profiler`/`ProfiledConnection`) para timing estilo MiniProfiler, o catálogo de funções textuais e temporais por provider em `engine.provider_functions` e a opção `--engine native` nos comandos `query` e `generate` do CLI.

O roteiro e o mapa de módulos estão em [PORTING.md](PORTING.md) e a matriz de paridade em [PARITY.md](PARITY.md).

```powershell
py -m unittest discover -s .\src-py\code\tests -p "test_engine_*.py"
```

## Cobertura atual

Os perfis disponíveis são SQLite, MySQL, MariaDB, PostgreSQL/Npgsql, SQL Server, SQL Azure, Oracle, Firebird e Db2. Cada perfil define as versões aceitas e as regras de sintaxe já portadas. A versão SQLite incluída no Python determina as operações disponíveis em execução.

A cobertura da tradução varia por dialeto e versão. As operações do registro de sequências têm efeito imediato e o contador persiste após rollback. O `rowcount` segue as regras do SQLite. Firebird e Db2 têm um subconjunto de sintaxe próprio. A implementação está sujeita às regras de tipos, locking e collation do SQLite. A paridade completa com os projetos de `src` ainda exige portar mais funções, regras de versão, cenários de fidelidade, geradores e integrações. Os geradores de console e Explorer leem catálogos remotos. O Explorer gera funções com uma única expressão escalar e uma assinatura disponível no catálogo. A disponibilidade dos metadados de cada provedor depende do catálogo e das permissões da conexão. As extensões nativas de Visual Studio e VS Code ainda dependem de seus hosts e do código em `src/extensions`.
