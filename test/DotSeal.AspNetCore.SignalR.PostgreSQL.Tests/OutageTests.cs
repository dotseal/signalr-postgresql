using System.Diagnostics;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// A PostgreSQL that these tests pause and restart. Behind a proxy, because a container that restarts changes its port.
public sealed class OutageFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder(PostgresFixture.Image).WithPassword(Guid.NewGuid().ToString("N")).Build();
    private TcpProxy _proxy = null!;

    // Also while the container is stopped.
    public string ConnectionString { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await _container.StartAsync();
        _proxy = new TcpProxy(_container.Hostname, _container.GetMappedPublicPort(5432));
        ConnectionString = new NpgsqlConnectionStringBuilder(_container.GetConnectionString()) { Host = "127.0.0.1", Port = _proxy.Port }.ConnectionString;
    }

    public async Task DisposeAsync()
    {
        await _proxy.DisposeAsync();
        await _container.DisposeAsync();
    }

    public Task PauseAsync() => _container.PauseAsync();

    public Task UnpauseAsync() => _container.UnpauseAsync();

    public Task StopAsync() => _container.StopAsync();

    public async Task StartAsync()
    {
        await _container.StartAsync();
        _proxy.PointTo(_container.Hostname, _container.GetMappedPublicPort(5432));
    }
}

// Runs alone: these tests measure real time, and other tests hold threads of the pool that a deadline needs to go on.
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class OutageCollection : ICollectionFixture<OutageFixture>
{
    public const string Name = "Outage";
}

[Collection(OutageCollection.Name)]
public sealed class DedicatedOutageTests(OutageFixture postgres) : OutageTests(postgres, ChannelMode.Dedicated);

[Collection(OutageCollection.Name)]
public sealed class SharedOutageTests(OutageFixture postgres) : OutageTests(postgres, ChannelMode.Shared);

// The only tests with the real clock and a database that really stops.
public abstract class OutageTests(OutageFixture postgres, ChannelMode mode)
{
    // What a busy machine can add to a deadline.
    private static readonly TimeSpan Slack = TimeSpan.FromSeconds(3);

    [Fact]
    public async Task PausedDatabaseIsNoticedWithinTheDeadlines()
    {
        const int Idle = 2, Probe = 5, CommandTimeout = 2, OpenTimeout = 1;
        var channels = "outage_" + Guid.NewGuid().ToString("N");
        var logger = new RecordingLogger();
        await using var dataSource = NpgsqlDataSource.Create($"{postgres.ConnectionString};Command Timeout={CommandTimeout};Timeout={OpenTimeout}");
        await using var bus = new PostgresBus(dataSource, channels, "TestHub", Guid.NewGuid().ToString("N"), mode, logger, idleTimeout: TimeSpan.FromSeconds(Idle));
        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bus.Subscribe("group:a", message =>
        {
            received.TrySetResult();
            return Task.CompletedTask;
        });
        await bus.ConnectAsync().WaitAsync(TestBus.Limit);
        await logger.WaitForAsync(20);

        await postgres.PauseAsync();
        try
        {
            var clock = Stopwatch.StartNew();
            var sent = Enumerable.Range(0, 5).Select(_ => bus.PublishAsync(["group:a"], new byte[1_000_000])).ToArray();
            var failed = Task.WhenAll(sent.Select(async task =>
            {
                await Assert.ThrowsAnyAsync<NpgsqlException>(() => task);
                return clock.Elapsed;
            }));
            var noticed = Task.Run(async () =>
            {
                await logger.WaitForAsync(9);
                return clock.Elapsed;
            });

            // The batch in flight, and the queue with it: one command timeout, and two openings to cancel the command.
            Assert.All(await failed.WaitAsync(TestBus.Limit), elapsed => Assert.InRange(elapsed, TimeSpan.FromSeconds(CommandTimeout), TimeSpan.FromSeconds(CommandTimeout + (2 * OpenTimeout)) + Slack));
            Assert.InRange(await noticed.WaitAsync(TestBus.Limit), TimeSpan.FromSeconds(Probe), TimeSpan.FromSeconds(Idle + Probe) + Slack);
        }
        finally
        {
            await postgres.UnpauseAsync();
        }

        await logger.WaitForAsync(8);
        await bus.PublishAsync(["group:a"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        await received.Task.WaitAsync(TestBus.Limit);
    }

    // Waiting, in the middle of a probe and reconnecting: the three stop with the database paused, and none waits for it.
    [Fact]
    public async Task StoppingWithoutADatabaseTakesFiveSeconds()
    {
        var connectionString = postgres.ConnectionString + ";Timeout=5";
        await using var waiting = new TestBus(null, Guid.NewGuid().ToString("N"), mode, connectionString: connectionString);
        await using var probing = new TestBus(null, Guid.NewGuid().ToString("N"), mode, TimeSpan.FromSeconds(4), connectionString: connectionString);
        await using var reconnecting = new TestBus(null, Guid.NewGuid().ToString("N"), mode, TimeSpan.FromMilliseconds(500), connectionString: connectionString);
        TestBus[] buses = [waiting, probing, reconnecting];
        foreach (var bus in buses)
        {
            await bus.ConnectAsync();
        }

        var listeners = string.Join(", ", buses.Select(bus => bus.ListenerProcessId));
        var probes = probing.Commands.Count(command => command.Text == "SELECT 1");
        await postgres.PauseAsync();
        try
        {
            await reconnecting.Logger.WaitForAsync(9);
            Assert.True(SpinWait.SpinUntil(() => probing.Commands.Count(command => command.Text == "SELECT 1") > probes, TestBus.Limit));
            var sent = buses.Select(bus => bus.Bus.PublishAsync(["all"], new byte[] { 1 })).ToArray();
            var elapsed = await Task.WhenAll(buses.Select(async bus =>
            {
                var clock = Stopwatch.StartNew();
                await Task.Run(() => bus.Bus.DisposeAsync().AsTask()).WaitAsync(TestBus.Limit);
                return clock.Elapsed;
            }));

            Assert.All(elapsed, time => Assert.InRange(time, TimeSpan.FromSeconds(4.9), TimeSpan.FromSeconds(5) + Slack));
        }
        finally
        {
            await postgres.UnpauseAsync();
        }

        // Nobody reads these sessions anymore, so one that still listened would hold the notification queue.
        await using var admin = NpgsqlDataSource.Create(postgres.ConnectionString);
        await using var command = admin.CreateCommand($"SELECT count(*) FROM pg_stat_activity WHERE pid IN ({listeners}) AND query <> 'UNLISTEN *'");
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while ((long)(await command.ExecuteScalarAsync(limit.Token))! > 0)
        {
            await Task.Delay(20, limit.Token);
        }
    }

    // The scenarios of PostgreSignalR with hubs and clients (see THIRD-PARTY-NOTICES.txt).
    [Fact]
    public async Task HubsRecoverAfterPostgresRestarts()
    {
        var servers = new HubServerPair(postgres.ConnectionString, mode);
        await servers.InitializeAsync();
        try
        {
            await using var sender = await ScenarioClient.StartAsync(servers.FirstUrl + "/scenario");
            await using var member = await ScenarioClient.StartAsync(servers.SecondUrl + "/scenario");
            await member.CallAsync("Join", member.Id, "group");

            await postgres.StopAsync();
            await using var duringTheOutage = await ScenarioClient.StartAsync(servers.SecondUrl + "/scenario");
            await postgres.StartAsync();

            await AssertReceivesAsync(sender, member, "SendToGroup", "group");
            await AssertReceivesAsync(sender, duringTheOutage, "SendToAll");
        }
        finally
        {
            await servers.DisposeAsync();
        }
    }

    [Fact]
    public async Task ServerThatStartsWithoutPostgresWorksWhenItArrives()
    {
        await postgres.StopAsync();
        var servers = new HubServerPair(postgres.ConnectionString, mode);
        try
        {
            await servers.InitializeAsync();

            // Like with Redis, the server can't take a client before its first connection.
            await Assert.ThrowsAnyAsync<Exception>(() => ScenarioClient.StartAsync(servers.FirstUrl + "/scenario"));
            await postgres.StartAsync();

            await using var sender = await StartEventuallyAsync(servers.FirstUrl + "/scenario");
            await using var receiver = await StartEventuallyAsync(servers.SecondUrl + "/scenario");
            await AssertReceivesAsync(sender, receiver, "SendToAll");
        }
        finally
        {
            await postgres.StartAsync();
            await servers.DisposeAsync();
        }
    }

    [Fact]
    public async Task RestartedServerSendsAndReceives()
    {
        var servers = new HubServerPair(postgres.ConnectionString, mode);
        await servers.InitializeAsync();
        try
        {
            await using var other = await ScenarioClient.StartAsync(servers.SecondUrl + "/scenario");
            await servers.RestartFirstAsync();
            await using var restarted = await ScenarioClient.StartAsync(servers.FirstUrl + "/scenario");
            await restarted.CallAsync("Join", restarted.Id, "group");

            await restarted.CallAsync("SendToAll", "from the restarted server");
            Assert.Equal("from the restarted server", await other.ReadAsync());
            Assert.Equal("from the restarted server", await restarted.ReadAsync());
            await other.CallAsync("SendToGroup", "group", "to the restarted server");
            Assert.Equal("to the restarted server", await restarted.ReadAsync());
        }
        finally
        {
            await servers.DisposeAsync();
        }
    }

    private static async Task<ScenarioClient> StartEventuallyAsync(string url)
    {
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (true)
        {
            try
            {
                return await ScenarioClient.StartAsync(url);
            }
            catch (Exception) when (!limit.IsCancellationRequested)
            {
                await Task.Delay(100, limit.Token);
            }
        }
    }

    // What is sent while a server reconnects is lost, so it is sent again until it arrives.
    private static async Task AssertReceivesAsync(ScenarioClient sender, ScenarioClient receiver, string method, params object?[] destination)
    {
        using var limit = new CancellationTokenSource(TestBus.Limit);
        var message = Guid.NewGuid().ToString();
        var received = receiver.ReadUntilAsync(message);
        while (!received.IsCompleted)
        {
            try
            {
                await sender.CallAsync(method, [.. destination, message]);
            }
            catch (Microsoft.AspNetCore.SignalR.HubException)
            {
                // The database isn't back yet.
            }

            await Task.WhenAny(received, Task.Delay(100, limit.Token));
            limit.Token.ThrowIfCancellationRequested();
        }

        await received;
    }
}
