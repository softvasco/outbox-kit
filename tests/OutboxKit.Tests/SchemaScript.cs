namespace OutboxKit.Tests;

// tests and benchmarks run on the scripts that ship, so a missing column or index shows up here first
internal static class SchemaScript
{
    public static string PostgreSql(string defaultName, string table) => Read("postgresql.sql", defaultName, table);

    public static string SqlServer(string defaultName, string table) => Read("sqlserver.sql", defaultName, table);

    // every statement is a block of its own, so one table's statements are the blocks that name it
    private static string Read(string file, string defaultName, string table)
    {
        var script = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "schema", file)).ReplaceLineEndings("\n");
        var blocks = script.Split("\n\n").Where(block => block.Contains(defaultName, StringComparison.Ordinal));
        return string.Join("\n\n", blocks).Replace(defaultName, table, StringComparison.Ordinal);
    }
}
