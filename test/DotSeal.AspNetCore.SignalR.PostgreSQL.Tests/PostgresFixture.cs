using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// One PostgreSQL for each collection. Each test has its own channel prefix, so they don't hear each other.
public sealed class PostgresFixture : IAsyncLifetime
{
    public static readonly string Image = "postgres:" + (Environment.GetEnvironmentVariable("POSTGRES_VERSION") ?? "19.0");

    // No standby has this name: a transaction that asks for synchronous_commit=on stops in its commit, holding the
    // lock that every NOTIFY needs. Everyone else commits locally.
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder(Image)
        .WithPassword(Guid.NewGuid().ToString("N"))
        .WithCommand("-c", "synchronous_standby_names=missing", "-c", "synchronous_commit=local")
        .Build();

    public NpgsqlDataSource Admin { get; private set; } = null!;

    // For another container: the published port is only for the host.
    public string InternalAddress => _container.IpAddress;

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

    // Repeats the question until PostgreSQL answers yes.
    public async Task WaitForAsync(string condition)
    {
        using var limit = new CancellationTokenSource(TestBus.Limit);
        await using var command = Admin.CreateCommand(condition);
        while (!(bool)(await command.ExecuteScalarAsync(limit.Token))!)
        {
            await Task.Delay(20, limit.Token);
        }
    }

    internal TcpProxy CreateProxy() => new(_container.Hostname, _container.GetMappedPublicPort(5432));

    // The connection string of the proxy, with the same credentials.
    internal string Through(TcpProxy proxy, string settings = "")
        => new NpgsqlConnectionStringBuilder(ConnectionString) { Host = "127.0.0.1", Port = proxy.Port }.ConnectionString + ";" + settings;

    public Task TerminateAsync(int processId) => ExecuteAsync("SELECT pg_terminate_backend($1, 10000)", processId);
}

[CollectionDefinition(Name)]
public sealed class PostgresCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "PostgreSQL";
}

// Apart from the others only to run at the same time as them.
[CollectionDefinition(Name)]
public sealed class FailureCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "Failures";
}

[CollectionDefinition(Name)]
public sealed class TopologyCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "Poolers and standbys";
}

// The specification waits for the real deadline of a receipt three times in each mode.
[CollectionDefinition(Name)]
public sealed class DedicatedSpecificationCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "Specification, Dedicated";
}

[CollectionDefinition(Name)]
public sealed class SharedSpecificationCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "Specification, Shared";
}

[CollectionDefinition(Name)]
public sealed class ClientResultCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "Client results and stopping";
}
