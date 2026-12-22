using Microsoft.EntityFrameworkCore;

namespace OutboxKit.EntityFrameworkCore;

public static class OutboxModelBuilderExtensions
{
    private const string Pending = "dispatched_at IS NULL AND dead_lettered_at IS NULL";

    private static readonly string[] PendingColumns = ["DispatchedAt", "DeadLetteredAt"];

    // what IncludeProperties sets; spelled out so PostgreSQL users don't get the SQL Server provider
    private const string SqlServerInclude = "SqlServer:Include";

    /// <summary>Maps <see cref="OutboxMessage"/> to the outbox table, so rows are saved by the same SaveChanges as your entities.</summary>
    public static ModelBuilder AddOutboxMessages(this ModelBuilder modelBuilder, OutboxTable? table = null)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        var (schema, name) = Split((table ?? new OutboxTable()).Name);

        // same table and columns as AdoNetOutbox, so a service can write through either one
        modelBuilder.Entity<OutboxMessage>(message =>
        {
            message.ToTable(name, schema);
            message.HasKey(m => m.Id);
            message.Property(m => m.Id).HasColumnName("id").ValueGeneratedNever();
            message.Property(m => m.Type).HasColumnName("type").HasMaxLength(OutboxMessage.MaxTypeLength).IsRequired();
            message.Property(m => m.Payload).HasColumnName("payload").IsRequired();
            message.Property(m => m.CreatedAt).HasColumnName("created_at");
            message.Property(m => m.OrderingKey).HasColumnName("ordering_key").HasMaxLength(OutboxMessage.MaxOrderingKeyLength);
            message.Property(m => m.Attempts).HasColumnName("attempts").HasDefaultValue(0);
            message.Property(m => m.TraceParent).HasColumnName("trace_parent").HasMaxLength(OutboxMessage.MaxTraceParentLength);

            // only the stores read these, but a migration from this model has to create them
            message.Property<DateTimeOffset?>("ClaimedUntil").HasColumnName("claimed_until");
            message.Property<DateTimeOffset?>("DispatchedAt").HasColumnName("dispatched_at");
            message.Property<DateTimeOffset?>("DeadLetteredAt").HasColumnName("dead_lettered_at");
            message.Property<string?>("LastError").HasColumnName("last_error");

            // the same indexes as the scripts in schema/, which say what each one is for
            message.HasIndex(m => new { m.CreatedAt, m.Id }).HasDatabaseName($"{name}_pending").HasFilter(Pending);
            message.HasIndex(m => new { m.OrderingKey, m.CreatedAt, m.Id })
                .HasDatabaseName($"{name}_pending_key")
                .HasFilter(Pending)
                .HasAnnotation(SqlServerInclude, PendingColumns);
            message.HasIndex("DispatchedAt").HasDatabaseName($"{name}_dispatched").HasFilter("dispatched_at IS NOT NULL");
        });

        return modelBuilder;
    }

    private static (string? Schema, string Name) Split(string qualifiedName)
    {
        var dot = qualifiedName.IndexOf('.', StringComparison.Ordinal);
        return dot < 0 ? (null, qualifiedName) : (qualifiedName[..dot], qualifiedName[(dot + 1)..]);
    }
}
