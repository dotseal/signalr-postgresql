using System.Transactions;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public sealed class DedicatedPostgresBusTests(PostgresFixture postgres) : PostgresBusTests(postgres, ChannelMode.Dedicated);

[Collection(PostgresCollection.Name)]
public sealed class SharedPostgresBusTests(PostgresFixture postgres) : PostgresBusTests(postgres, ChannelMode.Shared);

// What must hold in both modes.
public abstract class PostgresBusTests(PostgresFixture postgres, ChannelMode mode)
{
    private readonly string _prefix = Guid.NewGuid().ToString("N");

    private TestBus CreateBus(bool manualTime = false) => new(postgres, _prefix, mode, manualTime: manualTime);

    [Theory]
    [InlineData("all")]
    [InlineData("connection:a")]
    [InlineData("user:a")]
    [InlineData("group:a")]
    public async Task MessageReachesBothServers(string channel)
    {
        await using var first = CreateBus();
        await using var second = CreateBus();
        var here = first.Subscribe(channel);
        var there = second.Subscribe(channel);
        await first.ConnectAsync();
        await second.ConnectAsync();

        await first.Bus.PublishAsync([channel], new byte[] { 1, 2 }).WaitAsync(TestBus.Limit);

        Assert.Equal([1, 2], await here.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
        Assert.Equal([1, 2], await there.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
    }

    // A send to an empty list of users or connections has nothing to carry, and its task still has to complete.
    [Fact]
    public async Task MessageWithoutDestinationsCompletes()
    {
        await using var bus = CreateBus();

        await bus.Bus.PublishAsync([], new byte[] { 1 }).WaitAsync(TestBus.Limit);
    }

    [Fact]
    public async Task LargeMessageArrivesWhole()
    {
        await using var first = CreateBus();
        await using var second = CreateBus();
        var received = second.Subscribe("group:a");
        await second.ConnectAsync();
        var content = new byte[3 * 1024 * 1024];
        new Random(1).NextBytes(content);

        await first.Bus.PublishAsync(["group:a"], content).WaitAsync(TestBus.Limit);

        Assert.Equal(content, await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
    }

    [Fact]
    public async Task MessagesPublishedWithoutWaitingArriveInOrder()
    {
        await using var first = CreateBus();
        await using var second = CreateBus();
        var received = second.Subscribe("group:a");
        await second.ConnectAsync();

        var sent = Enumerable.Range(0, 1000).Select(i => first.Bus.PublishAsync(["group:a"], BitConverter.GetBytes(i))).ToArray();
        await Task.WhenAll(sent).WaitAsync(TestBus.Limit);

        for (var i = 0; i < 1000; i++)
        {
            Assert.Equal(i, BitConverter.ToInt32(await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit)));
        }

        Assert.True(first.Commands.Count(command => command.IsBatch) < 1000);
    }

    // What waits behind a batch in flight goes in batches of up to 1 MB of text, and a message above that goes alone.
    [Fact]
    public async Task BatchesStayUnderTheSizeLimit()
    {
        await using var bus = CreateBus();
        using var hold = new ManualResetEventSlim();
        bus.Executing = _ => hold.Wait(TestBus.Limit);

        int[] sizes = [1, .. Enumerable.Repeat(100_000, 10), 1_500_000, 100_000, 100_000];
        var first = bus.Bus.PublishAsync(["all"], new byte[sizes[0]]);
        Assert.True(SpinWait.SpinUntil(() => !bus.Commands.IsEmpty, TestBus.Limit));
        var sent = sizes.Skip(1).Select(size => bus.Bus.PublishAsync(["all"], new byte[size])).ToArray();
        hold.Set();
        await Task.WhenAll([first, .. sent]).WaitAsync(TestBus.Limit);

        // The id of the message comes after the version, in every part.
        var messages = bus.Commands.Select(command => command.Payloads.Select(payload => payload.Substring(1, NotificationFormat.IdLength)).Distinct().Count());
        Assert.Equal([1, 7, 3, 1, 2], messages);
    }

    [Fact]
    public async Task MessageStillInTheQueueAtTheDeadlineFails()
    {
        await using var bus = CreateBus();
        using var hold = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        bus.Executed = _ =>
        {
            reached.Set();
            hold.Wait(TestBus.Limit);
        };

        // The first batch committed, but the publisher only sees it after it was told to stop.
        var inFlight = bus.Bus.PublishAsync(["all"], new byte[] { 1 });
        Assert.True(reached.Wait(TestBus.Limit));
        var queued = bus.Bus.PublishAsync(["all"], new byte[] { 2 });
        var disposed = bus.Bus.Publisher.StopAsync(deadline: Task.CompletedTask);
        hold.Set();

        await disposed.WaitAsync(TestBus.Limit);
        await inFlight.WaitAsync(TestBus.Limit);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => queued.WaitAsync(TestBus.Limit));
        Assert.Single(bus.Commands);
    }

    [Fact]
    public async Task ListenerReconnectsByItself()
    {
        await using var first = CreateBus();
        await using var second = CreateBus();
        var received = second.Subscribe("group:a");
        await first.ConnectAsync();
        await second.ConnectAsync();

        await postgres.TerminateAsync(second.ListenerProcessId);
        await second.Logger.WaitForAsync(8);
        await first.Bus.PublishAsync(["group:a"], new byte[] { 1 }).WaitAsync(TestBus.Limit);

        Assert.Equal([1], await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
        Assert.Single(second.Logger.Entries, entry => entry.Id == 9);
    }

    [Fact]
    public async Task FirstConnectionThatFailsReachesTheCallerAndIsTriedAgain()
    {
        await using var bus = CreateBus(manualTime: true);
        var fail = true;
        bus.Executing = command =>
        {
            if (command.IsListen && fail)
            {
                fail = false;
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit));
        await bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit);

        Assert.Single(bus.Logger.Entries, entry => entry.Id == 14);
    }

    // Otherwise the caller can go on, and look at the log, before the failure is in it.
    [Fact]
    public async Task FirstConnectionThatFailsIsLoggedBeforeTheCallerHearsOfIt()
    {
        await using var bus = CreateBus(manualTime: true);
        var fail = true;
        bus.Executing = command =>
        {
            if (command.IsListen && fail)
            {
                fail = false;
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };
        using var hold = new Hold();
        bus.Logger.Logging = id => hold.WaitIf(id == 14);

        var connected = bus.Bus.ConnectAsync();
        hold.WaitUntilReached();
        Assert.False(connected.IsCompleted);
        hold.Release();

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => connected.WaitAsync(TestBus.Limit));
    }

    // An alert on these events would fire at every attempt otherwise.
    [Fact]
    public async Task FailureIsLoggedAsAnErrorOnceUntilConnecting()
    {
        await using var bus = CreateBus(manualTime: true);
        var failures = 3;
        bus.Executing = command =>
        {
            if (command.IsListen && failures > 0)
            {
                failures--;
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit));
        await bus.Logger.WaitForAsync(2);
        failures = 2;
        await postgres.TerminateAsync(bus.ListenerProcessId);
        await bus.Logger.WaitForAsync(8);

        int[] connection = [2, 8, 9, 14, 23];
        Assert.Equal([14, 23, 23, 2, 9, 23, 23, 8], bus.Logger.Entries.Select(entry => entry.Id).Where(id => connection.Contains(id)));
    }

    [Fact]
    public async Task InvalidMessagesInABatchDontHideTheirNeighbors()
    {
        await using var bus = CreateBus();
        var received = bus.Subscribe("all");
        await bus.ConnectAsync();
        var badCheck = PostgresEnvelope.WriteCheck(new string('Z', 32), mode);

        await SendRawAsync(bus,
            new PostgresEnvelope(["all"], new byte[] { 1 }).Write(),
            new PostgresEnvelope(["check"], badCheck).Write(),
            new byte[] { 0xC1 },
            new PostgresEnvelope(["wake"], new byte[] { 9 }).Write(),
            new PostgresEnvelope(["all"], new byte[] { 2 }).Write());

        Assert.Equal([1], await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
        Assert.Equal([2], await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));

        // The neighbors can arrive before a listener that gave up has stopped; what is sent afterwards can't.
        await bus.Bus.PublishAsync(["all"], new byte[] { 3 }).WaitAsync(TestBus.Limit);
        Assert.Equal([3], await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
        Assert.Equal(2, bus.Logger.Entries.Count(entry => entry.Id == 16));
        Assert.DoesNotContain(bus.Logger.Entries, entry => entry.Id == 9);
    }

    [Fact]
    public async Task HandlerThatThrowsDoesntStopItsChannel()
    {
        await using var bus = CreateBus();
        var received = new TaskCompletionSource();
        bus.Bus.Subscribe("all", message => message.Content.Span[0] == 1 ? throw new InvalidOperationException() : Task.Run(received.SetResult));
        await bus.ConnectAsync();

        await bus.Bus.PublishAsync(["all"], new byte[] { 1 });
        await bus.Bus.PublishAsync(["all"], new byte[] { 2 });

        await received.Task.WaitAsync(TestBus.Limit);
        Assert.Single(bus.Logger.Entries, entry => entry.Id == 18);
    }

    [Fact]
    public async Task CheckIsOnlySentAfterListening()
    {
        await using var bus = CreateBus(manualTime: true);
        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        var early = true;
        bus.Executing = command =>
        {
            if (command.IsListen)
            {
                // The publisher is ready, and this batch would carry a check requested too soon.
                bus.Bus.PublishAsync(["all"], new byte[] { 2 }).WaitAsync(TestBus.Limit).GetAwaiter().GetResult();
                early = bus.Commands.Any(sent => sent.Carries("check"));
            }
        };

        await bus.ConnectAsync();

        Assert.False(early);
        bus.Time.FirePending();
        Assert.DoesNotContain(bus.Logger.Entries, entry => entry.Level == LogLevel.Error);
    }

    [Fact]
    public async Task CheckOfALostConnectionIsNotAnError()
    {
        await using var bus = CreateBus(manualTime: true);
        using var held = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        var first = true;
        bus.Executing = command =>
        {
            if (command.IsBatch && first)
            {
                first = false;
                reached.Set();
                held.Wait(TestBus.Limit);
            }
        };

        await bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit);
        Assert.True(reached.Wait(TestBus.Limit));
        await postgres.TerminateAsync(bus.ListenerProcessId);
        await bus.Logger.WaitForAsync(8);
        held.Set();

        await bus.Logger.WaitForAsync(20);
        bus.Time.FirePending();
        Assert.DoesNotContain(bus.Logger.Entries, entry => entry.Id == 19);
    }

    [Fact]
    public async Task ListenerThatDoesntHearLogsAnError()
    {
        // Notifications don't cross databases: the check commits and never arrives, like behind a pooler.
        var database = "other_" + _prefix;
        await postgres.ExecuteAsync($"CREATE DATABASE {database}");
        using var tap = new CommandTap();
        await using var here = tap.CreateDataSource(postgres.ConnectionString);
        await using var there = tap.CreateDataSource(new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { Database = database }.ConnectionString);
        var time = new ManualTimeProvider();
        var logger = new RecordingLogger();
        var server = Guid.NewGuid().ToString("N");
        var channels = new PostgresChannels(_prefix, "TestHub", server, mode);
        using var telemetry = new PostgresTelemetry(PostgresMetrics.Shared, "TestHub", logger);
        var publisher = new PostgresPublisher(there, channels, server, mode, telemetry, logger, time);
        var listener = new PostgresListener(here, publisher, channels, server, mode, (_, _, _) => { }, telemetry, logger, time);
        try
        {
            await listener.ConnectAsync().WaitAsync(TestBus.Limit);
            publisher.Start();

            await time.FireUntilAsync(TimeSpan.FromSeconds(30), () => logger.Entries.Any(entry => entry.Id == 19));
        }
        finally
        {
            var deadline = Task.Delay(TestBus.Limit);
            await listener.StopAsync(deadline);
            await publisher.StopAsync(deadline);
        }
    }

    [Fact]
    public async Task DoesntJoinTheTransactionOfTheCaller()
    {
        await using var first = CreateBus();
        await using var second = CreateBus();
        var received = second.Subscribe("all");
        await second.ConnectAsync();
        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await first.Bus.ConnectAsync().WaitAsync(TestBus.Limit);
            await first.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        }

        Assert.Equal([1], await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
        await first.Logger.WaitForAsync(20);
    }

    [Fact]
    public async Task ServerInAnotherModeIsLoggedOnce()
    {
        var otherMode = mode == ChannelMode.Dedicated ? ChannelMode.Shared : ChannelMode.Dedicated;
        await using var first = CreateBus();
        await first.ConnectAsync();
        await using var other = new TestBus(postgres, _prefix, otherMode);
        await other.ConnectAsync();
        await first.Logger.WaitForAsync(21);

        await postgres.TerminateAsync(other.ListenerProcessId);
        await other.Logger.WaitForAsync(20, count: 2);
        await first.Bus.PublishAsync(["all"], new byte[] { 1 });

        var entry = Assert.Single(first.Logger.Entries, entry => entry.Id == 21);
        Assert.Equal($"Server {other.ServerName} uses ChannelMode {otherMode}, but this server uses {mode}. Messages sent to connections, users, or groups will be lost until all servers use the same mode.", entry.Message);
    }

    private Task SendRawAsync(TestBus bus, params byte[][] envelopes)
        => postgres.ExecuteAsync("SELECT count(pg_notify($1, p)) FROM unnest($2) AS t(p)", bus.Channels.GetChannel("all"),
            envelopes.Select((envelope, i) => NotificationFormat.Split(envelope, (ulong)i + 1)[0]).ToArray());
}
