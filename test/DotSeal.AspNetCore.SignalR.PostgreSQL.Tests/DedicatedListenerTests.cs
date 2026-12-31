using System.Collections.Concurrent;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// What exists only in ChannelMode.Dedicated: listening changes while clients come and go.
[Collection(PostgresCollection.Name)]
public sealed class DedicatedListenerTests(PostgresFixture postgres)
{
    private readonly string _prefix = Guid.NewGuid().ToString("N");

    private TestBus CreateBus(TimeSpan? idleTimeout = null, bool manualTime = false)
        => new(postgres, _prefix, ChannelMode.Dedicated, idleTimeout, manualTime);

    [Fact]
    public async Task ConfirmedEntryReceives()
    {
        await using var members = CreateBus();
        await using var sender = CreateBus();
        await members.ConnectAsync();
        await sender.ConnectAsync();
        var groups = new Groups(members.Bus);

        var received = 0;
        await Task.WhenAll(Enumerable.Range(0, 32).Select(worker => Task.Run(async () =>
        {
            var random = new Random(worker);
            for (var i = 0; i < 60; i++)
            {
                var group = "group:" + random.Next(24);
                groups.Enter(group);
                await members.Bus.WhenListeningAsync(group).WaitAsync(TestBus.Limit);
                var id = Guid.NewGuid();
                var arrival = groups.Expect(id);
                await sender.Bus.PublishAsync([group], id.ToByteArray()).WaitAsync(TestBus.Limit);
                await arrival.WaitAsync(TimeSpan.FromSeconds(5));
                Interlocked.Increment(ref received);
                groups.Leave(group);
            }
        })));

        Assert.Equal(32 * 60, received);
        groups.Enter("group:last");
        await members.Bus.WhenListeningAsync("group:last").WaitAsync(TestBus.Limit);
        Assert.Equal(
            new[] { "all", "wake", "group:last" }.Select(channel => members.Channels.GetChannel(channel)).Order(StringComparer.Ordinal),
            await ReadListeningChannelsAsync(members));
    }

    [Fact]
    public async Task ConnectionLostDuringAnEntryDoesntFailIt()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        var channel = bus.Channels.GetChannel("group:a");
        var killed = false;
        bus.Executing = command =>
        {
            if (!killed && command.IsListen && command.Text.Contains(channel, StringComparison.Ordinal))
            {
                killed = true;
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        var received = bus.Subscribe("group:a");
        await bus.Bus.WhenListeningAsync("group:a").WaitAsync(TestBus.Limit);
        await bus.Logger.WaitForAsync(8);

        Assert.True(killed);
        await bus.Bus.PublishAsync(["group:a"], new byte[] { 1 });
        Assert.Equal([1], await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
    }

    [Fact]
    public async Task EntriesShareTheListenCommands()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        var before = bus.Commands.Count(command => command.IsListen);
        using var hold = new ManualResetEventSlim();
        bus.Executing = command =>
        {
            if (command.IsListen)
            {
                hold.Wait(TestBus.Limit);
            }
        };

        var entries = Enumerable.Range(0, 2000).Select(i =>
        {
            bus.Subscribe("group:" + i);
            return bus.Bus.WhenListeningAsync("group:" + i);
        }).ToArray();
        hold.Set();
        await Task.WhenAll(entries).WaitAsync(TestBus.Limit);

        // The first pass takes what it finds; the second, the rest, in up to two commands.
        Assert.InRange(bus.Commands.Count(command => command.IsListen) - before, 2, 4);
    }

    // The receiver takes copies with the same identifier as one message. The next message has another.
    [Theory]
    [InlineData(100)]
    [InlineData(12_000)]
    public async Task EveryCopyOfAMessageHasTheSameIdentifier(int length)
    {
        await using var bus = new TestBus(postgres, _prefix, ChannelMode.Dedicated);

        await bus.Bus.PublishAsync(["group:a", "group:b", "group:c"], new byte[length]).WaitAsync(TestBus.Limit);
        await bus.Bus.PublishAsync(["group:a"], new byte[length]).WaitAsync(TestBus.Limit);

        string[] channels = ["group:a", "group:b", "group:c"];
        var sent = bus.Commands.SelectMany(command => command.Channels.Zip(command.Payloads))
            .Where(notification => channels.Select(channel => bus.Channels.GetChannel(channel)).Contains(notification.First))
            .Select(notification => notification.Second.Substring(1, NotificationFormat.IdLength))
            .ToArray();
        var parts = sent.Length / 4;
        Assert.Single(sent[..(3 * parts)].Distinct());
        Assert.NotEqual(sent[0], sent[^1]);
    }

    [Fact]
    public async Task ReconnectsInChunks()
    {
        await using var bus = CreateBus();
        for (var i = 0; i < 2498; i++)
        {
            bus.Subscribe("group:" + i);
        }

        await bus.ConnectAsync();
        var before = bus.Commands.Count(command => command.IsListen);
        await postgres.TerminateAsync(bus.ListenerProcessId);
        await bus.Logger.WaitForAsync(8);

        Assert.Equal([1000, 1000, 500], bus.Commands.Where(command => command.IsListen).Skip(before).Select(command => command.Count));
        Assert.Equal(2500, (await ReadListeningChannelsAsync(bus)).Count);
    }

    // Under load, clients keep entering while the listener reconnects. It is connected once it listens to what was wanted
    // then; what arrives meanwhile goes in the passes that follow.
    [Fact]
    public async Task ReconnectsWhileClientsKeepEntering()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        var listens = 0;
        var restoredAtSecondPass = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        bus.Executing = command =>
        {
            if (!command.IsListen)
            {
                return;
            }

            if (++listens == 2)
            {
                restoredAtSecondPass.TrySetResult(bus.Logger.Entries.Any(entry => entry.Id == 8));
            }

            if (listens < 3)
            {
                bus.Subscribe("group:" + listens);
            }
        };

        await postgres.TerminateAsync(bus.ListenerProcessId);

        Assert.True(await restoredAtSecondPass.Task.WaitAsync(TestBus.Limit));
    }

    [Fact]
    public async Task DelayGrowsWhileASecondChunkFailsAndRestartsAfterConnecting()
    {
        await using var bus = CreateBus(manualTime: true);
        for (var i = 0; i < 1500; i++)
        {
            bus.Subscribe("group:" + i);
        }

        var failures = 0;
        bus.Executing = command =>
        {
            if (command.IsListen && command.Count < 1000 && failures < 8)
            {
                failures++;
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit));
        await bus.Logger.WaitForAsync(2);
        await postgres.TerminateAsync(bus.ListenerProcessId);
        await bus.Logger.WaitForAsync(8);

        double[] expected = [250, 500, 1000, 2000, 4000, 5000, 5000, 5000, 250];
        Assert.Equal(expected.Length, bus.Time.Delays.Count);
        Assert.All(bus.Time.Delays.Zip(expected), pair => Assert.InRange(pair.First.TotalMilliseconds, pair.Second / 2, pair.Second));
    }

    [Fact]
    public async Task WakeLostWithThePublisherGoesAgain()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        var killed = false;
        bus.Executing = command =>
        {
            if (!killed && command.Carries("wake"))
            {
                killed = true;
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        bus.Subscribe("group:a");
        await bus.Bus.WhenListeningAsync("group:a").WaitAsync(TestBus.Limit);
        Assert.True(killed);
    }

    [Fact]
    public async Task WakeRequestedWhileThePreviousOneIsInFlightGoesNext()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        using var hold = new ManualResetEventSlim();
        var held = 0;
        bus.Executed = command =>
        {
            if (command.Carries("wake") && Interlocked.Exchange(ref held, 1) == 0)
            {
                hold.Wait(TestBus.Limit);
            }
        };

        var idle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bus.Bus.Listener.BeforeWait = _ =>
        {
            idle.TrySetResult();
            return Task.CompletedTask;
        };

        // The listener gets the first wake and goes back to waiting while the publisher still doesn't know it committed.
        bus.Subscribe("group:a");
        await bus.Bus.WhenListeningAsync("group:a").WaitAsync(TestBus.Limit);
        await idle.Task.WaitAsync(TestBus.Limit);
        bus.Subscribe("group:b");
        var second = bus.Bus.WhenListeningAsync("group:b");
        hold.Set();

        await second.WaitAsync(TestBus.Limit);
        Assert.Equal(1, held);
    }

    [Fact]
    public async Task EntryDoesntDependOnAWakeThatCantLeave()
    {
        await using var bus = CreateBus(idleTimeout: TimeSpan.FromSeconds(2));
        await bus.ConnectAsync();
        await postgres.ExecuteAsync($"CREATE TABLE t{_prefix} (id int)");
        await using var blocker = await postgres.Admin.OpenConnectionAsync();
        await using var command = new NpgsqlCommand($"SET synchronous_commit = on; BEGIN; INSERT INTO t{_prefix} VALUES (1); NOTIFY blocker; COMMIT", blocker);
        var commit = command.ExecuteNonQueryAsync();
        try
        {
            await postgres.WaitForAsync($"SELECT count(*) = 1 FROM pg_stat_activity WHERE pid = {blocker.ProcessID} AND wait_event = 'SyncRep'");

            bus.Subscribe("group:a");
            await bus.Bus.WhenListeningAsync("group:a").WaitAsync(TestBus.Limit);

            await postgres.WaitForAsync($"SELECT count(*) = 1 FROM pg_stat_activity WHERE pid = {bus.PublisherProcessId} AND wait_event_type = 'Lock'");
            Assert.False(commit.IsCompleted);
        }
        finally
        {
            // Also when an assertion fails: closing a connection with a command running would hide it.
            await postgres.TerminateAsync(blocker.ProcessID);
        }

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => commit);
        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
    }

    [Fact]
    public async Task OlderVersionIsLoggedOnce()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        await postgres.TerminateAsync(bus.ListenerProcessId);
        await bus.Logger.WaitForAsync(8);
        await using var connection = await postgres.Admin.OpenConnectionAsync();

        Assert.Equal(connection.PostgreSqlVersion.Major < 19 ? 1 : 0, bus.Logger.Entries.Count(entry => entry.Id == 22));
    }

    // PostgreSQL only answers this for the session that asks, so it runs on the listening connection.
    private static async Task<List<string>> ReadListeningChannelsAsync(TestBus bus)
    {
        var result = new TaskCompletionSource<List<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        bus.Bus.Listener.BeforeWait = async connection =>
        {
            bus.Bus.Listener.BeforeWait = null;
            var channels = new List<string>();
            await using var command = new NpgsqlCommand("SELECT pg_listening_channels()", connection);
            await using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                channels.Add(reader.GetString(0));
            }

            channels.Sort(StringComparer.Ordinal);
            result.TrySetResult(channels);
        };
        await bus.Bus.PublishAsync(["all"], new byte[] { 0 });
        return await result.Task.WaitAsync(TestBus.Limit);
    }

    // Counts the members of each group, as the subscription manager does.
    private sealed class Groups(PostgresBus bus)
    {
        private readonly Lock _lock = new();
        private readonly Dictionary<string, int> _members = [];
        private readonly ConcurrentDictionary<Guid, TaskCompletionSource> _expected = new();

        public void Enter(string group)
        {
            lock (_lock)
            {
                _members[group] = _members.GetValueOrDefault(group) + 1;
                if (_members[group] == 1)
                {
                    bus.Subscribe(group, message =>
                    {
                        if (_expected.TryRemove(new Guid(message.Content.Span), out var arrival))
                        {
                            arrival.TrySetResult();
                        }

                        return Task.CompletedTask;
                    });
                }
            }
        }

        public void Leave(string group)
        {
            lock (_lock)
            {
                if (--_members[group] == 0)
                {
                    bus.Unsubscribe(group);
                }
            }
        }

        public Task Expect(Guid id)
        {
            var arrival = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _expected[id] = arrival;
            return arrival.Task;
        }
    }
}
