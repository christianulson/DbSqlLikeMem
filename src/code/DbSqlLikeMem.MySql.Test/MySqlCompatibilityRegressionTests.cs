namespace DbSqlLikeMem.MySql.Test;

/// <summary>
/// EN: Regression tests for MySQL compatibility issues reported against version 1.19.3.
/// PT-br: Testes de regressao para problemas de compatibilidade do MySQL reportados na versao 1.19.3.
/// </summary>
public sealed class MySqlCompatibilityRegressionTests(
    ITestOutputHelper helper
    ) : XUnitTestBase(helper)
{
    /// <summary>
    /// EN: Verifies that a parenthesized OR group in a simple WHERE predicate is evaluated as a group
    ///     instead of being treated as a column named "(state".
    /// PT-br: Verifica se um grupo OR entre parenteses em um predicado WHERE simples e avaliado como grupo,
    ///        em vez de ser tratado como uma coluna chamada "(state".
    /// </summary>
    [Fact]
    [Trait("Category", "MySqlCompatibility")]
    public void Update_WithParenthesizedOrPredicate_ShouldMatchRows()
    {
        var db = new MySqlDbMock();
        var table = db.AddTable("jobs");
        table.AddColumn("id", DbType.Int32, false);
        table.AddColumn("state", DbType.String, false);
        table.AddColumn("processed", DbType.Boolean, false, defaultValue: false);
        table.AddPrimaryKeyIndexes("id");
        table.Add(new Dictionary<int, object?> { [0] = 1, [1] = "A", [2] = false });
        table.Add(new Dictionary<int, object?> { [0] = 2, [1] = "B", [2] = false });
        table.Add(new Dictionary<int, object?> { [0] = 3, [1] = "C", [2] = false });

        using var connection = OpenConnection(db);
        using var command = new MySqlCommandMock(connection)
        {
            CommandText = "UPDATE jobs SET processed = 1 WHERE id = @Id AND (state = @A OR state = @B)"
        };
        command.Parameters.Add(new MySqlParameter("@Id", 1));
        command.Parameters.Add(new MySqlParameter("@A", "A"));
        command.Parameters.Add(new MySqlParameter("@B", "B"));

        var affected = command.ExecuteNonQuery();

        affected.Should().Be(1);
        table[0][2].Should().Be(true);
        table[1][2].Should().Be(false);
        table[2][2].Should().Be(false);
    }

    /// <summary>
    /// EN: Verifies that a MySQL functional index expression with a charset introducer and escaped
    ///     string delimiters is parsed and evaluated through AddFunctionalIndexColumn.
    /// PT-br: Verifica se uma expressao de indice funcional MySQL com charset introducer e delimitadores
    ///        de string escapados e parseada e avaliada atraves de AddFunctionalIndexColumn.
    /// </summary>
    [Fact]
    [Trait("Category", "MySqlCompatibility")]
    public void FunctionalIndex_WithEscapedCharsetIntroducer_ShouldEvaluate()
    {
        var db = new MySqlDbMock();
        var table = db.AddTable("episodic_memories");
        table.AddColumn("id", DbType.Int32, false);
        table.AddColumn("entities", DbType.String, false);

        var functionalColumn = table.AddFunctionalIndexColumn(
            "__func_idx_0__",
            @"cast(json_extract(`entities`,_cp850\'$[*].name\') as char(255) array)",
            db);

        var index = table.CreateIndex("ix_entities_name", [functionalColumn.Name]);
        table.Add(new Dictionary<int, object?>
        {
            [0] = 1,
            [1] = """{"name":"Alice"}"""
        });

        var lookup = table.Lookup(index, new IndexKey("\"Alice\""));

        lookup.Should().NotBeNull();
        lookup.Should().ContainKey(0);
    }

    /// <summary>
    /// EN: Verifies that a DateTimeOffset parameter can be inserted into a DbType.DateTime column,
    ///     matching the conversion accepted by the real MySQL provider.
    /// PT-br: Verifica se um parametro DateTimeOffset pode ser inserido em uma coluna DbType.DateTime,
    ///        seguindo a conversao aceita pelo provedor MySQL real.
    /// </summary>
    [Fact]
    [Trait("Category", "MySqlCompatibility")]
    public void Insert_DateTimeOffsetParameter_IntoDateTimeColumn_ShouldConvert()
    {
        var db = new MySqlDbMock();
        var table = db.AddTable("telemetry");
        table.AddColumn("id", DbType.Int32, false);
        table.AddColumn("created_at", DbType.DateTime, false);
        var createdAt = new DateTimeOffset(2026, 3, 5, 10, 30, 0, TimeSpan.FromHours(-3));

        using var connection = OpenConnection(db);
        using var command = new MySqlCommandMock(connection)
        {
            CommandText = "INSERT INTO telemetry (id, created_at) VALUES (@Id, @CreatedAt)"
        };
        command.Parameters.Add(new MySqlParameter("@Id", 1));
        command.Parameters.Add(new MySqlParameter("@CreatedAt", createdAt));

        var affected = command.ExecuteNonQuery();

        affected.Should().Be(1);
        table[0][1].Should().BeOfType<DateTime>();
        ((DateTime)table[0][1]!).Should().Be(createdAt.DateTime);
    }

    /// <summary>
    /// EN: Verifies that a multi-column arithmetic UPDATE marks a Byte soft-delete flag and that the
    ///     subsequent filtered SELECT no longer returns the updated row.
    /// PT-br: Verifica se um UPDATE aritmetico de multiplas colunas marca uma flag de soft-delete Byte
    ///        e se o SELECT filtrado seguinte deixa de retornar a linha atualizada.
    /// </summary>
    [Fact]
    [Trait("Category", "MySqlCompatibility")]
    public void Update_SoftDeleteByteFlag_ShouldHideRowFromFilteredSelect()
    {
        var db = new MySqlDbMock();
        var table = db.AddTable("episodic_memory_store_v2");
        table.AddColumn("memory_id", DbType.Int32, false);
        table.AddColumn("episode_json", DbType.String, false);
        table.AddColumn("is_deleted", DbType.Byte, false, defaultValue: (byte)0);
        table.AddColumn("version", DbType.Int32, false, defaultValue: 1);
        table.AddPrimaryKeyIndexes("memory_id");
        table.Add(new Dictionary<int, object?>
        {
            [0] = 1,
            [1] = """{"episode":"first"}""",
            [2] = (byte)0,
            [3] = 1
        });

        using var connection = OpenConnection(db);

        using (var selectBefore = new MySqlCommandMock(connection)
        {
            CommandText =
                "SELECT episode_json FROM episodic_memory_store_v2 " +
                "WHERE memory_id = @Id AND is_deleted = 0"
        })
        {
            selectBefore.Parameters.Add(new MySqlParameter("@Id", 1));
            selectBefore.ExecuteScalar().Should().Be("""{"episode":"first"}""");
        }

        using (var update = new MySqlCommandMock(connection)
        {
            CommandText =
                "UPDATE episodic_memory_store_v2 " +
                "SET is_deleted = 1, version = version + 1 " +
                "WHERE memory_id = @Id"
        })
        {
            update.Parameters.Add(new MySqlParameter("@Id", 1));
            update.ExecuteNonQuery().Should().Be(1);
        }

        table[0][2].Should().Be((byte)1);
        table[0][3].Should().Be(2);

        using var selectAfter = new MySqlCommandMock(connection)
        {
            CommandText =
                "SELECT episode_json FROM episodic_memory_store_v2 " +
                "WHERE memory_id = @Id AND is_deleted = 0"
        };
        selectAfter.Parameters.Add(new MySqlParameter("@Id", 1));

        selectAfter.ExecuteScalar().Should().Be(DBNull.Value);
    }

    private static MySqlConnectionMock OpenConnection(MySqlDbMock db)
    {
        var connection = new MySqlConnectionMock(db);
        connection.Open();
        return connection;
    }
}
