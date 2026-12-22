using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using OutboxKit.EntityFrameworkCore;

namespace OutboxKit.Tests.Stores;

// a table made by an EF Core migration has to end up with the same indexes as one made by the script
public sealed class ModelSchemaTests(PostgreSqlServer postgreSql, SqlServer sqlServer)
    : IClassFixture<PostgreSqlServer>, IClassFixture<SqlServer>
{
    private const string PostgreSqlIndexes = """
        SELECT replace(indexdef, tablename, 'outbox') FROM pg_indexes
        WHERE tablename = '{0}' AND indexname LIKE '{0}\_%' AND indexdef LIKE 'CREATE INDEX%' ORDER BY 1
        """;

    private const string SqlServerIndexes = """
        SELECT concat(replace(i.name, '{0}', 'outbox'), ' (',
            string_agg(concat(c.name, iif(ic.is_included_column = 1, ' included', '')), ', ')
                WITHIN GROUP (ORDER BY ic.is_included_column, ic.key_ordinal, c.name), ') ', i.filter_definition)
        FROM sys.indexes i
        JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
        JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
        WHERE i.object_id = object_id('{0}') AND i.is_primary_key = 0
        GROUP BY i.name, i.filter_definition ORDER BY i.name
        """;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public Task The_model_creates_the_script_indexes_on_postgresql() => AssertSameIndexes(
        postgreSql.DataSource, options => options.UseNpgsql(postgreSql.DataSource), SchemaScript.PostgreSql, PostgreSqlIndexes);

    [Fact]
    public Task The_model_creates_the_script_indexes_on_sql_server() => AssertSameIndexes(
        sqlServer.DataSource, options => options.UseSqlServer(), SchemaScript.SqlServer, SqlServerIndexes);

    private static async Task AssertSameIndexes(
        DbDataSource dataSource,
        Action<DbContextOptionsBuilder> provider,
        Func<string, string, string> script,
        string indexes)
    {
        var fromScript = new OutboxTable($"outbox_{Guid.NewGuid():N}");
        var fromModel = new OutboxTable($"outbox_{Guid.NewGuid():N}");
        await Execute(dataSource, script(OutboxTable.DefaultName, fromScript.Name));

        var options = new DbContextOptionsBuilder<ModelContext>();
        provider(options);
        await using var context = new ModelContext(options.Options, fromModel);
        // GO separates batches for the command line tools, the server doesn't know it
        await Execute(dataSource, context.Database.GenerateCreateScript().Replace("GO", "", StringComparison.Ordinal));

        var expected = await Read(dataSource, indexes, fromScript);
        Assert.Equal(3, expected.Count);
        Assert.Equal(expected, await Read(dataSource, indexes, fromModel));
    }

    private static async Task Execute(DbDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(Token);
    }

    private static async Task<List<string>> Read(DbDataSource dataSource, string sql, OutboxTable table)
    {
        await using var command = dataSource.CreateCommand(sql.Replace("{0}", table.Name, StringComparison.Ordinal));
        await using var reader = await command.ExecuteReaderAsync(Token);
        var rows = new List<string>();
        while (await reader.ReadAsync(Token))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    private sealed class ModelContext(DbContextOptions<ModelContext> options, OutboxTable table) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.AddOutboxMessages(table);
    }
}
