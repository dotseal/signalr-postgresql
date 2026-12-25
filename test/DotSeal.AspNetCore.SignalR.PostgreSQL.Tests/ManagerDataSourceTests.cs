using System.Diagnostics.Metrics;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public class ManagerDataSourceTests(PostgresFixture postgres)
{
    [Theory]
    [InlineData(null, "DotSeal.SignalR")]
    [InlineData("my-app", "my-app")]
    public async Task ConnectionStringHasItsOwnPoolWhichTheManagerCloses(string? applicationName, string expected)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { ApplicationName = applicationName }.ConnectionString;
        using (var manager = Create(new PostgresOptions { ConnectionString = connectionString }))
        {
            await manager.SendAllAsync("Hello", []).WaitAsync(TestBus.Limit);
            await manager.Bus.ConnectAsync().WaitAsync(TestBus.Limit);
            Assert.Equal(2, await CountSessionsAsync(expected));
            Assert.Contains($"DotSeal.SignalR:{typeof(Hub)}", PoolNames());
        }

        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (await CountSessionsAsync(expected) > 0)
        {
            await Task.Delay(10, limit.Token);
        }
    }

    [Fact]
    public async Task DataSourceOfTheApplicationIsLeftAsItIs()
    {
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { ApplicationName = "shared-app" });
        using (var manager = Create(new PostgresOptions { DataSource = dataSource, ConnectionString = "Host=ignored" }))
        {
            await manager.SendAllAsync("Hello", []).WaitAsync(TestBus.Limit);
            Assert.InRange(await CountSessionsAsync("shared-app"), 1, 2);
        }

        await using var connection = await dataSource.OpenConnectionAsync();
        Assert.Equal(System.Data.ConnectionState.Open, connection.State);
    }

    // The exception goes to the log with the event, and the logger writes all of it.
    [Fact]
    public async Task ConnectionErrorsInTheLogDontHaveThePassword()
    {
        var logger = new RecordingLogger();
        var secret = Guid.NewGuid().ToString("N");

        // With PersistSecurityInfo, the data source gives the password back in its connection string.
        await using var dataSource = NpgsqlDataSource.Create($"{postgres.ConnectionString};Password={secret};Persist Security Info=true");
        Assert.Contains(secret, dataSource.ConnectionString);
        using var manager = new PostgresHubLifetimeManager<Hub>(logger, Options.Create(new PostgresOptions { DataSource = dataSource }),
            new TestHubProtocolResolver([]), Options.Create(new HubOptions { SupportedProtocols = [] }), Options.Create(new HubOptions<Hub>()), TimeProvider.System);

        // The first failure and the ones after it are different events.
        await logger.WaitForAsync(14);
        await logger.WaitForAsync(23);
        Assert.All(logger.Entries, entry => Assert.DoesNotContain(secret, entry.Message + entry.Exception));
        Assert.IsType<PostgresException>(logger.Entries.First(entry => entry.Id == 14).Exception);
    }

    // The same for a connection that worked: losing it is another event, and so is failing to publish.
    [Fact]
    public async Task ErrorsOfLostConnectionsInTheLogDontHaveThePassword()
    {
        await using var proxy = postgres.CreateProxy();
        var logger = new RecordingLogger();
        var secret = new NpgsqlConnectionStringBuilder(postgres.ConnectionString).Password!;
        await using var dataSource = NpgsqlDataSource.Create(postgres.Through(proxy, "Persist Security Info=true"));
        Assert.Contains(secret, dataSource.ConnectionString);
        using var manager = new PostgresHubLifetimeManager<Hub>(logger, Options.Create(new PostgresOptions { DataSource = dataSource }),
            new TestHubProtocolResolver([]), Options.Create(new HubOptions { SupportedProtocols = [] }), Options.Create(new HubOptions<Hub>()), TimeProvider.System);
        await logger.WaitForAsync(20);

        proxy.Cut();
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => manager.SendAllAsync("Hello", []).WaitAsync(TestBus.Limit));

        foreach (var id in (int[])[9, 23, 24, 26])
        {
            await logger.WaitForAsync(id);
            Assert.NotNull(logger.Entries.First(entry => entry.Id == id).Exception);
        }

        Assert.All(logger.Entries, entry => Assert.DoesNotContain(secret, entry.Message + entry.Exception));
    }

    private static PostgresHubLifetimeManager<Hub> Create(PostgresOptions options)
        => new(NullLogger<PostgresHubLifetimeManager<Hub>>.Instance, Options.Create(options), new TestHubProtocolResolver([]),
            Options.Create(new HubOptions { SupportedProtocols = [] }), Options.Create(new HubOptions<Hub>()));

    private async Task<long> CountSessionsAsync(string applicationName)
    {
        await using var command = postgres.Admin.CreateCommand("SELECT count(*) FROM pg_stat_activity WHERE application_name = $1");
        command.Parameters.Add(new NpgsqlParameter { Value = applicationName });
        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static HashSet<string> PoolNames()
    {
        var names = new HashSet<string>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == "Npgsql")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<int>((_, _, tags, _) =>
        {
            foreach (var tag in tags)
            {
                if (tag is { Key: "db.client.connection.pool.name", Value: string name })
                {
                    names.Add(name);
                }
            }
        });
        listener.Start();
        listener.RecordObservableInstruments();
        return names;
    }
}
