using System.Data;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(FailureCollection.Name)]
public sealed class DedicatedFailureTests(PostgresFixture postgres) : FailureTests(postgres, ChannelMode.Dedicated)
{
    // LISTEN has a longer deadline, so on a dead connection it can't be the first to go.
    [Fact]
    public async Task ProbeGoesBeforeThePassOfWhoeverIsEntering()
    {
        await using var proxy = Postgres.CreateProxy();
        await using var bus = CreateBus(proxy, idleTimeout: TimeSpan.FromSeconds(1));
        await bus.ConnectAsync();
        var before = bus.Commands.Count;

        proxy.SilenceOpen();
        var received = bus.Subscribe("group:a");
        var entry = bus.Bus.WhenListeningAsync("group:a");
        await bus.Time.WaitForPendingAsync(ProbeTimeout);

        Assert.False(entry.IsCompleted);
        Assert.Equal("SELECT 1", bus.Commands.Skip(before).First(command => command.ProcessId == bus.ListenerProcessId).Text);
        bus.Time.FirePending(ProbeTimeout);
        await entry.WaitAsync(TestBus.Limit);
        await bus.Logger.WaitForAsync(8);
    }
}

[Collection(FailureCollection.Name)]
public sealed class SharedFailureTests(PostgresFixture postgres) : FailureTests(postgres, ChannelMode.Shared);

// Each test provokes its failure and holds the clock, so no deadline is waited for.
public abstract class FailureTests(PostgresFixture postgres, ChannelMode mode)
{
    protected static readonly TimeSpan ProbeTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan ListenTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan MaxQueueTime = TimeSpan.FromSeconds(5);

    private readonly string _prefix = Guid.NewGuid().ToString("N");

    protected PostgresFixture Postgres => postgres;

    private protected TestBus CreateBus(TcpProxy? proxy = null, string settings = "", TimeSpan? idleTimeout = null)
        => new(postgres, _prefix, mode, idleTimeout, manualTime: true, proxy is null ? null : postgres.Through(proxy, settings));

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task SilentConnectionsAreAbandonedAndNothingArrivesTwice(bool toServer, bool toClient)
    {
        await using var proxy = postgres.CreateProxy();
        await using var bus = CreateBus(proxy, idleTimeout: TimeSpan.FromSeconds(1));
        var received = bus.Subscribe("all");
        await bus.ConnectAsync();
        var abandoned = bus.ListenerProcessId;
        var unlistened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bus.Executed = command =>
        {
            if (command.Text == "UNLISTEN *" && command.ProcessId == abandoned)
            {
                unlistened.TrySetResult();
            }
        };

        // The check can arrive before the publisher reads the reply of its batch, and a publisher silenced there is in a
        // batch, not in a probe. Once this one commits, it has nothing left to read.
        await bus.Bus.PublishAsync(["none"], new byte[] { 0 }).WaitAsync(TestBus.Limit);

        // The listener and the publisher, each with its probe.
        proxy.SilenceOpen(toServer, toClient);
        await bus.Time.WaitForPendingAsync(ProbeTimeout, count: 2);
        bus.Time.FirePending(ProbeTimeout);
        await bus.Logger.WaitForAsync(8);
        await bus.Logger.WaitForAsync(26);
        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        Assert.Equal([1], await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
        Assert.IsType<TimeoutException>(bus.Logger.Entries.Single(entry => entry.Id == 9).Exception);

        // The old connection still listened when that was sent. It gets it now, and stops listening before the pool has it.
        proxy.Restore();
        await unlistened.Task.WaitAsync(TestBus.Limit);
        await bus.Bus.PublishAsync(["all"], new byte[] { 2 }).WaitAsync(TestBus.Limit);
        Assert.Equal([2], await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
        Assert.DoesNotContain(bus.Logger.Entries, entry => entry.Id == 24);
    }

    [Fact]
    public async Task ListenHasItsOwnDeadline()
    {
        await using var proxy = postgres.CreateProxy();
        await using var bus = CreateBus(proxy, "Command Timeout=0");
        var silenced = false;
        bus.Executing = command =>
        {
            if (command.IsListen && !silenced)
            {
                silenced = true;
                proxy.SilenceOpen();
            }
        };

        var connecting = bus.Bus.ConnectAsync();
        await bus.Time.WaitForPendingAsync(ListenTimeout);
        bus.Time.FirePending(ListenTimeout);

        await Assert.ThrowsAsync<TimeoutException>(() => connecting.WaitAsync(TestBus.Limit));
        await bus.Logger.WaitForAsync(2);
    }

    // UNLISTEN fails in an aborted transaction, and the connection stays open.
    [Fact]
    public async Task ConnectionThatCantStopListeningIsClosed()
    {
        await using var proxy = postgres.CreateProxy();
        await using var bus = CreateBus(proxy, idleTimeout: TimeSpan.FromSeconds(1));
        await bus.ConnectAsync();
        var committed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bus.Bus.Listener.BeforeWait = async connection =>
        {
            bus.Bus.Listener.BeforeWait = null;
            await using var command = new NpgsqlCommand("BEGIN; SELECT 1 / 0", connection);
            await Assert.ThrowsAsync<PostgresException>(() => command.ExecuteNonQueryAsync());

            // The message can arrive before the publisher reads the reply of its batch.
            await committed.Task.WaitAsync(TestBus.Limit);
            proxy.SilenceOpen();
        };
        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        committed.SetResult();
        var abandoned = bus.ListenerProcessId;

        await bus.Time.WaitForPendingAsync(ProbeTimeout, count: 2);
        bus.Time.FirePending(ProbeTimeout);
        await bus.Logger.WaitForAsync(8);
        proxy.Restore();

        await postgres.WaitForAsync($"SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = {abandoned}");
        Assert.Contains(bus.Commands, command => command.Text == "UNLISTEN *" && command.ProcessId == abandoned);
    }

    // The error lasts with the database up: the connection opens, and every batch fails.
    [Fact]
    public async Task DeniedPublishingIsLoggedOnceAndHoldsNothingForLong()
    {
        var name = "denied_" + _prefix;
        await postgres.ExecuteAsync($"CREATE DATABASE {name}");
        await using var admin = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { Database = name }.ConnectionString);
        var secret = Guid.NewGuid().ToString("N");
        await ExecuteAsync(admin, $"CREATE ROLE {name} LOGIN PASSWORD '{secret}'; REVOKE EXECUTE ON FUNCTION pg_notify(text, text) FROM PUBLIC");
        var settings = new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { Database = name, Username = name, ["Password"] = secret };
        await using var bus = new TestBus(postgres, _prefix, mode, manualTime: true, connectionString: settings.ConnectionString);
        bus.Time.HoldDelays = true;

        // Nobody sent anything: only the check fails.
        await bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit);
        await bus.Logger.WaitForAsync(24);
        var error = Assert.Single(bus.Logger.Entries, entry => entry.Id == 24);
        Assert.Equal(LogLevel.Error, error.Level);
        Assert.Contains("42501", error.Message);

        // One more second for each attempt, and more messages than a batch takes. Whoever has waited for 5 seconds leaves
        // the queue with the error, so it stops growing.
        var sent = new List<Task>();
        for (var i = 1; i <= 12; i++)
        {
            await WaitForDelayAsync(bus);
            sent.AddRange(Enumerable.Range(0, 100).Select(_ => bus.Bus.PublishAsync(["all"], new byte[30_000])));
            Assert.InRange(sent.Count(task => !task.IsCompleted), 1, 600);
            bus.Time.Advance(TimeSpan.FromSeconds(1));
            bus.Time.FireDelays();
            await bus.Logger.WaitForAsync(26, i);
        }

        await WaitForDelayAsync(bus);
        await ExecuteAsync(admin, "GRANT EXECUTE ON FUNCTION pg_notify(text, text) TO PUBLIC");
        bus.Time.FireDelays();
        await bus.Logger.WaitForAsync(25);
        await bus.Logger.WaitForAsync(20);
        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        await postgres.TerminateAsync(bus.PublisherProcessId);
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit));
        await WaitForDelayAsync(bus);

        Assert.Equal(2, bus.Logger.Entries.Count(entry => entry.Id == 24));
        Assert.Single(bus.Logger.Entries, entry => entry.Id == 25);
        AssertDelays([250, 500, .. Enumerable.Repeat(1000, 11), 250], bus.Time.Delays);
    }

    [Fact]
    public async Task QueueWaitsForTheNextConnectionInOrder()
    {
        await using var bus = CreateBus();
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
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        var inFlight = bus.Bus.PublishAsync(["all"], BitConverter.GetBytes(-1));
        Assert.True(reached.Wait(TestBus.Limit));
        var queued = Enumerable.Range(0, 100).Select(i => bus.Bus.PublishAsync(["all"], BitConverter.GetBytes(i))).ToArray();
        bus.Time.Advance(MaxQueueTime * 2);
        hold.Set();

        // This connection had worked, so even whoever waited for too long stays.
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => inFlight.WaitAsync(TestBus.Limit));
        await Task.WhenAll(queued).WaitAsync(TestBus.Limit);
        for (var i = 0; i < 100; i++)
        {
            Assert.Equal(i, BitConverter.ToInt32(await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit)));
        }

        await bus.Logger.WaitForAsync(25);
        Assert.Single(bus.Logger.Entries, entry => entry.Id == 24);
    }

    [Fact]
    public async Task QueueFailsAfterFiveSecondsWithoutADatabase()
    {
        await using var proxy = postgres.CreateProxy();
        await using var bus = CreateBus(proxy);
        await bus.ConnectAsync();

        // Cut while the publisher still reads the reply of the check, the queue would follow the rules of a batch that failed.
        await bus.Bus.PublishAsync(["none"], new byte[] { 0 }).WaitAsync(TestBus.Limit);
        bus.Time.HoldDelays = true;
        proxy.Cut();
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => bus.Bus.PublishAsync(["all"], new byte[] { 0 }).WaitAsync(TestBus.Limit));

        var early = bus.Bus.PublishAsync(["all"], new byte[] { 1 });
        bus.Time.Advance(TimeSpan.FromSeconds(4));
        var late = bus.Bus.PublishAsync(["all"], new byte[] { 2 });
        await RetryAsync();
        Assert.False(early.IsCompleted);
        bus.Time.Advance(TimeSpan.FromSeconds(1));
        await RetryAsync();
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => early.WaitAsync(TestBus.Limit));
        Assert.False(late.IsCompleted);

        // The listener waits between connections too, so the delay that is held can be its own and not the publisher's.
        proxy.Restore();
        bus.Time.HoldDelays = false;
        await TestBus.WaitUntilAsync(() =>
        {
            bus.Time.FireDelays();
            return late.IsCompleted;
        });
        await late;

        async Task RetryAsync()
        {
            var failures = Failures();
            await WaitForDelayAsync(bus);
            while (Failures() == failures)
            {
                bus.Time.FireDelays();
                await Task.Delay(5);
            }
        }

        int Failures() => bus.Logger.Entries.Count(entry => entry.Id == 26);
    }

    // Each batch would spend the whole timeout again. On a silent network the connection breaks. Behind the lock that every
    // NOTIFY needs, Npgsql cancels the batch and the connection stays open.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task QueueFailsWithTheBatchThatTimesOut(bool staysOpen)
    {
        await using var proxy = postgres.CreateProxy();
        await using var bus = CreateBus(proxy, "Command Timeout=1;Timeout=1");
        await bus.ConnectAsync();
        await using var blocker = staysOpen ? await NotifyLock.TakeAsync(postgres, "queue_" + _prefix) : null;
        using var hold = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        bus.Executing = command =>
        {
            if (command.IsBatch && !reached.IsSet)
            {
                reached.Set();
                hold.Wait(TestBus.Limit);
                if (!staysOpen)
                {
                    proxy.Silence();
                }
            }
        };

        var sent = new List<Task> { bus.Bus.PublishAsync(["all"], new byte[] { 1 }) };
        Assert.True(reached.Wait(TestBus.Limit));
        sent.AddRange(Enumerable.Range(0, 3).Select(_ => bus.Bus.PublishAsync(["all"], new byte[1_000_000])));
        var batches = bus.Commands.Count(command => command.IsBatch);
        hold.Set();

        foreach (var task in sent)
        {
            var error = await Assert.ThrowsAnyAsync<NpgsqlException>(() => task.WaitAsync(TestBus.Limit));
            Assert.IsType<TimeoutException>(error.InnerException);
        }

        Assert.Equal(batches, bus.Commands.Count(command => command.IsBatch));
        proxy.Restore();
        if (blocker is not null)
        {
            await blocker.ReleaseAsync();
        }

        await bus.Bus.PublishAsync(["all"], new byte[] { 2 }).WaitAsync(TestBus.Limit);
    }

    [Theory]
    [InlineData(0, 30)]
    [InlineData(7, 7)]
    public async Task BatchAlwaysHasATimeout(int configured, int expected)
    {
        await using var bus = new TestBus(postgres, _prefix, mode, connectionString: $"{postgres.ConnectionString};Command Timeout={configured}");

        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);

        Assert.Equal(expected, Assert.Single(bus.Commands).Timeout);
    }

    // Another transaction holds the lock that every NOTIFY needs, so the check doesn't commit and its deadline doesn't start.
    [Fact]
    public async Task CheckThatCantLeaveIsAFailureOfThePublisher()
    {
        await using var blocker = await NotifyLock.TakeAsync(postgres, "lock_" + _prefix);
        await using (var bus = new TestBus(postgres, _prefix, mode, manualTime: true, connectionString: $"{postgres.ConnectionString};Command Timeout=1"))
        {
            await bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit);
            await bus.Logger.WaitForAsync(24);
            await bus.Logger.WaitForAsync(26);
            bus.Time.FirePending(TimeSpan.FromSeconds(30));
            Assert.DoesNotContain(bus.Logger.Entries, entry => entry.Id == 19);

            await blocker.ReleaseAsync();
            await bus.Logger.WaitForAsync(20);
            await bus.Logger.WaitForAsync(25);
        }
    }

    [Fact]
    public async Task OnlyTheFirstOpeningPaysForAHostThatDoesntAnswer()
    {
        await using var stopped = postgres.CreateProxy();
        await using var running = postgres.CreateProxy();
        stopped.Silence();
        var settings = new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { Host = $"127.0.0.1:{stopped.Port},127.0.0.1:{running.Port}", Timeout = 2 };
        await using var bus = new TestBus(postgres, _prefix, mode, connectionString: settings.ConnectionString);
        await bus.ConnectAsync();

        var clock = System.Diagnostics.Stopwatch.StartNew();
        for (var i = 0; i < 20; i++)
        {
            await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        }

        Assert.InRange(clock.Elapsed, TimeSpan.Zero, TimeSpan.FromSeconds(2));
        Assert.Single(bus.Commands.Where(command => command.IsBatch).Select(command => command.ProcessId).Distinct());
    }

    // A thousand sends in a few batches don't make the loop run a thousand times.
    [Fact]
    public async Task ManySendsWakeThePublisherOnce()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        using var hold = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        bus.Executing = _ =>
        {
            reached.Set();
            hold.Wait(TestBus.Limit);
        };
        var sent = new List<Task> { bus.Bus.PublishAsync(["all"], new byte[] { 1 }) };
        Assert.True(reached.Wait(TestBus.Limit));
        var waits = 0;
        bus.Bus.Publisher.BeforeWait = () => Interlocked.Increment(ref waits);
        sent.AddRange(Enumerable.Range(0, 1000).Select(_ => bus.Bus.PublishAsync(["all"], new byte[] { 1 })));
        hold.Set();
        await Task.WhenAll(sent).WaitAsync(TestBus.Limit);
        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);

        Assert.InRange(Volatile.Read(ref waits), 1, 5);
    }

    private static async Task ExecuteAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }

    // The timer of the delay is created after the failure is logged.
    private static async Task WaitForDelayAsync(TestBus bus)
    {
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (bus.Time.HeldDelays == 0)
        {
            await Task.Delay(5, limit.Token);
        }
    }

    private static void AssertDelays(double[] expected, IReadOnlyList<TimeSpan> delays)
    {
        Assert.Equal(expected.Length, delays.Count);
        Assert.All(delays.Zip(expected), pair => Assert.InRange(pair.First.TotalMilliseconds, pair.Second / 2, pair.Second));
    }
}
