using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// One PostgreSQL for the whole run. Each test has its own channel prefix, so they don't hear each other.
public sealed class PostgresFixture : IAsyncLifetime
{
    // No standby has this name: a transaction that asks for synchronous_commit=on stops in its commit, holding the
    // lock that every NOTIFY needs. Everyone else commits locally.
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:" + (Environment.GetEnvironmentVariable("POSTGRES_VERSION") ?? "19.0"))
        .WithPassword(Guid.NewGuid().ToString("N"))
        .WithCommand("-c", "synchronous_standby_names=missing", "-c", "synchronous_commit=local")
        .Build();

    public NpgsqlDataSource Admin { get; private set; } = null!;

    public string ConnectionString => _container.GetConnectionString();

    public async Task InitializeAsync()
    {
        await _container.StartAsync();
        Admin = NpgsqlDataSource.Create(ConnectionString);
    }

    public async Task DisposeAsync()
    {
        await Admin.DisposeAsync();
        await _container.DisposeAsync();
    }

    public async Task ExecuteAsync(string sql, params object[] values)
    {
        await using var command = Admin.CreateCommand(sql);
        foreach (var value in values)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync();
    }

    public Task TerminateAsync(int processId) => ExecuteAsync("SELECT pg_terminate_backend($1, 10000)", processId);
}

[CollectionDefinition(Name)]
public sealed class PostgresCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "PostgreSQL";
}
