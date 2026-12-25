using DotNet.Testcontainers.Builders;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(TopologyCollection.Name)]
public sealed class PoolerTests(PostgresFixture postgres)
{
    private const string Image = "edoburu/pgbouncer:v1.26.2-p0@sha256:001ba8507c02529935f25116d7ca678b95a1112c7b1d8b682f6d986b8c76f28c";
    private static readonly TimeSpan CheckTimeout = TimeSpan.FromSeconds(30);

    // LISTEN succeeds in every mode. Only in session mode does the connection stay with the session that listens.
    [Theory]
    [InlineData("session", ChannelMode.Dedicated, true)]
    [InlineData("session", ChannelMode.Shared, true)]
    [InlineData("transaction", ChannelMode.Dedicated, false)]
    [InlineData("transaction", ChannelMode.Shared, false)]
    [InlineData("statement", ChannelMode.Dedicated, false)]
    public async Task PoolerThatDoesntDeliverIsAnError(string poolMode, ChannelMode mode, bool delivers)
    {
        var settings = new NpgsqlConnectionStringBuilder(postgres.ConnectionString);
        await using var pooler = new ContainerBuilder(Image)
            .WithEnvironment("DB_HOST", postgres.InternalAddress)
            .WithEnvironment("DB_USER", settings.Username)
            .WithEnvironment("DB_PASSWORD", settings.Password)
            .WithEnvironment("AUTH_TYPE", "scram-sha-256")
            .WithEnvironment("POOL_MODE", poolMode)
            .WithPortBinding(5432, assignRandomHostPort: true)
            // Docker accepts on the published port before PgBouncer listens, so the wait is for its own message.
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("process up"))
            .Build();
        await pooler.StartAsync();
        settings.Host = pooler.Hostname;
        settings.Port = pooler.GetMappedPublicPort(5432);
        settings.NoResetOnClose = true;
        await using var bus = new TestBus(postgres, Guid.NewGuid().ToString("N"), mode, manualTime: true, connectionString: settings.ConnectionString);

        await bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit);
        if (delivers)
        {
            await bus.Logger.WaitForAsync(20);
            Assert.DoesNotContain(bus.Logger.Entries, entry => entry.Id == 19);
        }
        else
        {
            await bus.Time.FireUntilAsync(CheckTimeout, () => bus.Logger.Entries.Any(entry => entry.Id == 19));
            Assert.DoesNotContain(bus.Logger.Entries, entry => entry.Id == 20);
        }
    }
}
