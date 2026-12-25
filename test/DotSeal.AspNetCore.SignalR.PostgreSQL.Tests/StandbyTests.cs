using System.Text;
using DotNet.Testcontainers.Builders;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(TopologyCollection.Name)]
public sealed class DedicatedStandbyTests(PostgresFixture postgres) : StandbyTests(postgres, ChannelMode.Dedicated);

[Collection(TopologyCollection.Name)]
public sealed class SharedStandbyTests(PostgresFixture postgres) : StandbyTests(postgres, ChannelMode.Shared);

// A server in recovery accepts connections and refuses LISTEN and NOTIFY, like a primary that lost its place.
public abstract class StandbyTests(PostgresFixture postgres, ChannelMode mode) : IAsyncLifetime
{
    private const string ReadOnlyTransaction = "25006";

    private readonly string _prefix = Guid.NewGuid().ToString("N");
    private readonly PostgreSqlContainer _standby = new PostgreSqlBuilder(PostgresFixture.Image)
        .WithPassword(new NpgsqlConnectionStringBuilder(postgres.ConnectionString).Password!)
        .WithResourceMapping(Encoding.UTF8.GetBytes("touch \"$PGDATA/standby.signal\"\n"), FilePath.Of("/docker-entrypoint-initdb.d/standby.sh"))
        .Build();

    public Task InitializeAsync() => _standby.StartAsync();

    public Task DisposeAsync() => _standby.DisposeAsync().AsTask();

    // One host name that points to another server, as in managed services. The pool can't keep the session of the old one.
    [Fact]
    public async Task ServerThatBecameAStandbyIsLeft()
    {
        await using var proxy = postgres.CreateProxy();
        await using var bus = new TestBus(postgres, _prefix, mode, manualTime: true, connectionString: postgres.Through(proxy));
        var received = bus.Subscribe("all");
        await bus.ConnectAsync();

        proxy.PointTo(_standby.Hostname, _standby.GetMappedPublicPort(5432));
        proxy.Cut();
        proxy.Restore();
        await bus.Logger.WaitForAsync(9);
        await WaitForAsync(() => SqlStates(bus, 23).Contains(ReadOnlyTransaction));
        await WaitForAsync(() => SqlStates(bus, 26).Contains(ReadOnlyTransaction),
            () => bus.Bus.PublishAsync(["all"], new byte[] { 1 }));

        proxy.PointTo(new NpgsqlConnectionStringBuilder(postgres.ConnectionString).Host!, new NpgsqlConnectionStringBuilder(postgres.ConnectionString).Port);
        await bus.Logger.WaitForAsync(8);
        await WaitForAsync(() => bus.Logger.Entries.Any(entry => entry.Id == 25),
            () => bus.Bus.PublishAsync(["all"], new byte[] { 2 }));

        // The check alone can restore the publisher, so one more message is sent for the listener to receive.
        await bus.Bus.PublishAsync(["all"], new byte[] { 2 }).WaitAsync(TestBus.Limit);
        await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit);
    }

    // Two hosts: the queue waits for the one that takes the place of the primary.
    [Fact]
    public async Task QueueGoesToTheNewPrimary()
    {
        await using var first = postgres.CreateProxy();
        await using var second = new TcpProxy(_standby.Hostname, _standby.GetMappedPublicPort(5432));
        var settings = new NpgsqlConnectionStringBuilder(postgres.ConnectionString)
        {
            Host = $"127.0.0.1:{first.Port},127.0.0.1:{second.Port}",
            Timeout = 2,
            HostRecheckSeconds = 1,
        };
        await using var bus = new TestBus(postgres, _prefix, mode, manualTime: true, connectionString: settings.ConnectionString);
        var received = bus.Subscribe("all");
        await bus.ConnectAsync();
        using var hold = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        bus.Executing = command =>
        {
            if (command.IsBatch && !reached.IsSet)
            {
                reached.Set();
                hold.Wait(TestBus.Limit);
            }
        };

        var inFlight = bus.Bus.PublishAsync(["all"], new byte[] { 0 });
        Assert.True(reached.Wait(TestBus.Limit));
        var queued = Enumerable.Range(1, 50).Select(i => bus.Bus.PublishAsync(["all"], new[] { (byte)i })).ToArray();
        first.Cut();
        hold.Set();
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => inFlight.WaitAsync(TestBus.Limit));
        await bus.Logger.WaitForAsync(26);
        Assert.DoesNotContain(queued, task => task.IsCompleted);

        await using (var admin = NpgsqlDataSource.Create(_standby.GetConnectionString()))
        await using (var promote = admin.CreateCommand("SELECT pg_promote()"))
        {
            Assert.True((bool)(await promote.ExecuteScalarAsync())!);
        }

        await Task.WhenAll(queued).WaitAsync(TestBus.Limit);
        await bus.Logger.WaitForAsync(8);
        await bus.Bus.PublishAsync(["all"], new byte[] { 100 }).WaitAsync(TestBus.Limit);
        while ((await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit))[0] != 100)
        {
        }
    }

    private static IEnumerable<string?> SqlStates(TestBus bus, int id)
        => bus.Logger.Entries.Where(entry => entry.Id == id).Select(entry => (entry.Exception as PostgresException)?.SqlState);

    private static async Task WaitForAsync(Func<bool> condition, Func<Task>? retry = null)
    {
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (!condition())
        {
            if (retry is not null)
            {
                await retry().WaitAsync(limit.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }

            await Task.Delay(20, limit.Token);
        }
    }
}
