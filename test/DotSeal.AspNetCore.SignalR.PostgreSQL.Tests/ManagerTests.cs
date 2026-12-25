using System.Transactions;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal.MsgPack;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public class DedicatedManagerTests(PostgresFixture postgres) : ManagerTests(postgres, ChannelMode.Dedicated)
{
    // One LISTEN for each entry, one after the other, would take the last acks past their 30 seconds.
    [Fact]
    public async Task RemoteEntriesShareTheListenCommandsAndDontHoldTheNextCommand()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);

        // All in one transaction, so that the other server has read every command by the end of its first LISTEN.
        using var queued = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        server1.Executing = _ =>
        {
            reached.Set();
            queued.Wait(TestBus.Limit);
        };
        var blocker = server1.Manager.SendAllAsync("Hello", ["first"]);
        Assert.True(reached.Wait(TestBus.Limit));
        using var hold = new ManualResetEventSlim();
        server2.Executed = command =>
        {
            if (command.IsListen)
            {
                hold.Wait(TestBus.Limit);
            }
        };
        var before = server2.ListenCommands;
        var entries = Enumerable.Range(0, 500).Select(i => server1.Manager.AddToGroupAsync(client.Id, "g" + i)).ToArray();
        var last = server1.Manager.RemoveFromGroupAsync(client.Id, "none");
        queued.Set();
        await blocker.WaitAsync(TestBus.Limit);

        await last.WaitAsync(TestBus.Limit);
        Assert.DoesNotContain(entries, entry => entry.IsCompleted);

        hold.Set();
        await Task.WhenAll(entries).WaitAsync(TestBus.Limit);
        Assert.InRange(server2.ListenCommands - before, 1, 3);
    }

    [Fact]
    public async Task EnteringWaitsForItsListen()
    {
        using var server = CreateServer();
        using var client = new TestClient();
        await server.ConnectAsync();
        await AssertWaitsAsync(() => server.Manager.OnConnectedAsync(client.HubConnection));
        await AssertWaitsAsync(() => server.Manager.AddToGroupAsync(client.Id, "a"));

        // Its connection's channel is already listened to, so only the user's is left to wait for.
        using var withUser = new TestClient("user");
        var connectionChannel = PostgresChannels.Connection(withUser.Id);
        server.Executing = null;
        server.Manager.Bus.Listener.Add(connectionChannel);
        await server.Manager.Bus.WhenListeningAsync(connectionChannel).WaitAsync(TestBus.Limit);
        await AssertWaitsAsync(() => server.Manager.OnConnectedAsync(withUser.HubConnection));

        async Task AssertWaitsAsync(Func<Task> enter)
        {
            using var reached = new ManualResetEventSlim();
            using var hold = new ManualResetEventSlim();
            server.Executing = command =>
            {
                if (command.IsListen)
                {
                    reached.Set();
                    hold.Wait(TestBus.Limit);
                }
            };
            var entered = enter();
            Assert.True(reached.Wait(TestBus.Limit));
            Assert.False(entered.IsCompleted);
            hold.Set();
            await entered.WaitAsync(TestBus.Limit);
        }
    }

    [Fact]
    public async Task AckIsSentWhenTheOtherListenerIsLost()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        var channel = Channel("group:a");
        var killed = 0;
        server2.Executing = command =>
        {
            if (command.Text.Contains(channel) && Interlocked.Exchange(ref killed, 1) == 0)
            {
                Postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        await server1.Manager.AddToGroupAsync(client.Id, "a").WaitAsync(TestBus.Limit);
        Assert.Equal(1, killed);

        await server2.Logger.WaitForAsync(8);
        await server1.Manager.SendGroupAsync("a", "Hello", ["back"]);
        Assert.Equal("back", await client.ReadTextAsync());
    }
}

[Collection(PostgresCollection.Name)]
public class SharedManagerTests(PostgresFixture postgres) : ManagerTests(postgres, ChannelMode.Shared)
{
    [Fact]
    public async Task EnteringAndLeavingDontListen()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        await server1.ConnectAsync();
        await server2.ConnectAsync();
        var before = server1.ListenCommands;
        using var client = new TestClient("user");

        await server1.EnterAsync(client);
        await server1.Manager.AddToGroupAsync(client.Id, "a").WaitAsync(TestBus.Limit);
        await server2.Manager.AddToGroupAsync(client.Id, "b").WaitAsync(TestBus.Limit);
        await server1.Manager.RemoveFromGroupAsync(client.Id, "a").WaitAsync(TestBus.Limit);
        await server1.Manager.OnDisconnectedAsync(client.HubConnection).WaitAsync(TestBus.Limit);

        // A new pass would run before the next message is delivered.
        using var other = new TestClient();
        await server1.EnterAsync(other);
        await server2.Manager.SendAllAsync("Hello", ["after"]);
        Assert.Equal("after", await other.ReadTextAsync());
        Assert.Equal(before, server1.ListenCommands);
    }
}

public abstract class ManagerTests(PostgresFixture postgres, ChannelMode mode)
{
    private readonly string _prefix = Guid.NewGuid().ToString("N");

    protected PostgresFixture Postgres => postgres;

    private protected TestManager CreateServer(bool manualTime = false, Action<CommandTap.Command>? executing = null, ChannelMode? otherMode = null)
        => new(postgres, _prefix, otherMode ?? mode, manualTime, executing: executing);

    protected string Channel(string logicalChannel)
        => new PostgresChannels(_prefix, typeof(Hub).ToString(), new string('0', 32), mode).GetChannel(logicalChannel);

    // dotnet/aspnetcore#71012: in the Redis backplane, whoever arrives here gets a NullReferenceException.
    [Fact]
    public async Task ClientThatArrivesBeforeListenWaitsForIt()
    {
        using var hold = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        using var server1 = CreateServer(executing: command =>
        {
            if (command.IsListen && !hold.IsSet)
            {
                reached.Set();
                hold.Wait(TestBus.Limit);
            }
        });
        using var server2 = CreateServer();
        using var client = new TestClient("user");
        Assert.True(reached.Wait(TestBus.Limit));

        var connected = server1.Manager.OnConnectedAsync(client.HubConnection);
        Assert.False(connected.IsCompleted);
        hold.Set();

        await connected.WaitAsync(TestBus.Limit);
        await server2.Manager.SendUserAsync("user", "Hello", ["first"]);
        Assert.Equal("first", await client.ReadTextAsync());
    }

    [Fact]
    public async Task FirstUseInsideATransactionDoesntJoinIt()
    {
        using var client = new TestClient();
        TestManager server1;
        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            server1 = CreateServer();
            await server1.EnterAsync(client);
            await server1.Manager.AddToGroupAsync(client.Id, "a").WaitAsync(TestBus.Limit);
            await server1.Manager.SendAllAsync("Hello", ["inside"]).WaitAsync(TestBus.Limit);
            Assert.Equal("inside", await client.ReadTextAsync());
        }

        using (server1)
        {
            using var server2 = CreateServer();
            await server2.Manager.SendGroupAsync("a", "Hello", ["after"]);
            Assert.Equal("after", await client.ReadTextAsync());
        }
    }

    [Fact]
    public async Task SendingDoesntWaitForTheListener()
    {
        using var hold = new ManualResetEventSlim();
        using var server1 = CreateServer(executing: command =>
        {
            if (command.IsListen)
            {
                hold.Wait(TestBus.Limit);
            }
        });
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server2.EnterAsync(client);

        await server1.Manager.SendAllAsync("Hello", ["early"]).WaitAsync(TestBus.Limit);
        Assert.Equal("early", await client.ReadTextAsync());
        hold.Set();
    }

    [Fact]
    public async Task GroupRequestWaitsForTheAttemptThatIsRunning()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        using var hold = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        server1.Executing = command =>
        {
            if (command.IsListen)
            {
                reached.Set();
                hold.Wait(TestBus.Limit);
            }
        };
        await postgres.TerminateAsync(server1.ListenerProcessId);
        Assert.True(reached.Wait(TestBus.Limit));

        var add = server1.Manager.AddToGroupAsync(client.Id, "a");

        // Sent after it, and already committed.
        await server1.Manager.SendAllAsync("Hello", ["no answer"]).WaitAsync(TestBus.Limit);
        Assert.False(add.IsCompleted);
        Assert.Equal(0, server1.Published("groups"));

        hold.Set();
        await add.WaitAsync(TestBus.Limit);
        Assert.Equal(1, server1.Published("groups"));
    }

    [Fact]
    public async Task GroupRequestBetweenAttemptsWaitsForTheNextOne()
    {
        using var server1 = CreateServer(manualTime: true);
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        server1.Time.HoldDelays = true;
        await postgres.TerminateAsync(server1.ListenerProcessId);
        await server1.Logger.WaitForAsync(9);

        // The attempt that takes this request fails, and the request fails with it, without asking for anything.
        var killed = 0;
        server1.Executing = command =>
        {
            if (command.IsListen && Interlocked.Exchange(ref killed, 1) == 0)
            {
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };
        var failed = server1.Manager.AddToGroupAsync(client.Id, "a");
        Assert.False(failed.IsCompleted);
        await FireDelayAsync(server1);
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => failed.WaitAsync(TestBus.Limit));
        Assert.Equal(0, server1.Published("groups"));

        var add = server1.Manager.AddToGroupAsync(client.Id, "a");
        await FireDelayAsync(server1);
        await add.WaitAsync(TestBus.Limit);
        Assert.Contains("group:a", server2.Manager.Bus.Subscriptions);
    }

    [Fact]
    public async Task GroupTimeoutCountsFromTheCommit()
    {
        using var server = CreateServer(manualTime: true);
        await server.ConnectAsync();
        using var hold = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        server.Executing = command =>
        {
            if (command.Carries("groups"))
            {
                reached.Set();
                hold.Wait(TestBus.Limit);
            }
        };

        var add = server.Manager.AddToGroupAsync("nobody", "a");
        Assert.True(reached.Wait(TestBus.Limit));
        server.Time.Advance(TimeSpan.FromMinutes(1));
        Assert.False(add.IsCompleted);

        hold.Set();
        var elapsed = TimeSpan.Zero;
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (!add.IsCompleted)
        {
            await Task.Delay(1, limit.Token);
            server.Time.Advance(TimeSpan.FromSeconds(5));
            elapsed += TimeSpan.FromSeconds(5);
        }

        Assert.True(elapsed > TimeSpan.FromSeconds(30));
        await Assert.ThrowsAsync<TaskCanceledException>(() => add.WaitAsync(TestBus.Limit));
    }

    [Fact]
    public async Task DisposingCancelsTheGroupRequestThatWaitsForItsAck()
    {
        using var server = CreateServer();
        await server.ConnectAsync();
        var add = server.Manager.AddToGroupAsync("nobody", "a");

        // Sent after the request, so the request has already committed.
        await server.Manager.SendAllAsync("Hello", ["after"]).WaitAsync(TestBus.Limit);
        Assert.False(add.IsCompleted);

        server.Manager.Dispose();
        await Assert.ThrowsAsync<TaskCanceledException>(() => add.WaitAsync(TestBus.Limit));
    }

    [Fact]
    public async Task GroupRequestThatIsntPublishedFailsWithItsError()
    {
        using var server = CreateServer();
        await server.ConnectAsync();
        server.Executing = command =>
        {
            if (command.Carries("groups"))
            {
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => server.Manager.AddToGroupAsync("nobody", "a").WaitAsync(TestBus.Limit));
    }

    [Fact]
    public async Task AckCompletesTheRequestBeforeItsCommitIsSeen()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        using var hold = new ManualResetEventSlim();
        server1.Executed = command =>
        {
            if (command.Carries("groups"))
            {
                hold.Wait(2 * TestBus.Limit);
            }
        };

        await server1.Manager.AddToGroupAsync(client.Id, "a").WaitAsync(TestBus.Limit);
        Assert.False(hold.IsSet);
        hold.Set();
    }

    [Fact]
    public async Task InvalidGroupCommandsAreDiscardedWithoutAnAnswer()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        var valid = new string('a', 32);

        await PublishAsync(writer => Write(ref writer, valid.ToUpperInvariant(), 1, "bad", client.Id));
        await PublishAsync(writer => Write(ref writer, null, 1, "bad", client.Id));
        await PublishAsync(writer => Write(ref writer, valid, 3, "bad", client.Id));
        await PublishAsync(writer => Write(ref writer, valid, 1, null, client.Id));
        await PublishAsync(writer => Write(ref writer, valid, 1, "bad", null));

        // The command after them works.
        await server1.Manager.AddToGroupAsync(client.Id, "good").WaitAsync(TestBus.Limit);
        Assert.Contains("group:good", server2.Manager.Bus.Subscriptions);
        Assert.DoesNotContain("group:bad", server2.Manager.Bus.Subscriptions);
        Assert.Equal(1, server2.Published("ack"));
        Assert.Equal(
            [
                "Discarded an invalid message: Invalid server name.",
                "Discarded an invalid message: The server name is nil.",
                "Discarded an invalid message: Unsupported group action '3'.",
                "Discarded an invalid message: The group name is nil.",
                "Discarded an invalid message: The connection ID is nil.",
            ],
            server2.Logger.Entries.Where(entry => entry.Id == 16).Select(entry => entry.Message));

        Task PublishAsync(WriteCommand write)
        {
            var output = new System.Buffers.ArrayBufferWriter<byte>();
            write(new MsgPackWriter(output));
            return server1.Manager.Bus.PublishAsync([PostgresChannels.Groups], output.WrittenMemory);
        }

        static void Write(ref MsgPackWriter writer, string? serverName, byte action, string? group, string? connectionId)
        {
            writer.WriteArrayHeader(5);
            writer.Write(1);
            writer.Write(serverName);
            writer.Write(action);
            writer.Write(group);
            writer.Write(connectionId);
        }
    }

    private delegate void WriteCommand(MsgPackWriter writer);

    [Fact]
    public async Task SlowClientDelaysOnlyItsOwnChannels()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var slow = new TestClient("slow", pauseWriterThreshold: 1);
        using var fast = new TestClient("fast");
        await server1.EnterAsync(slow);
        await server1.EnterAsync(fast);
        await server1.Manager.AddToGroupAsync(slow.Id, "both").WaitAsync(TestBus.Limit);
        await server1.Manager.AddToGroupAsync(fast.Id, "both").WaitAsync(TestBus.Limit);

        // Nobody reads the slow client, so its first write never ends, and the group's queue stays behind it.
        await server2.Manager.SendGroupAsync("both", "Hello", ["group 1"]);
        await server2.Manager.SendGroupAsync("both", "Hello", ["group 2"]);
        Assert.Equal("group 1", await fast.ReadTextAsync());

        await server2.Manager.SendUserAsync("fast", "Hello", ["user"]);
        Assert.Equal("user", await fast.ReadTextAsync());
        await server2.Manager.SendConnectionAsync(fast.Id, "Hello", ["connection"]);
        Assert.Equal("connection", await fast.ReadTextAsync());
        await server2.Manager.AddToGroupAsync(fast.Id, "other").WaitAsync(TestBus.Limit);
        await server2.Manager.SendGroupAsync("other", "Hello", ["other group"]);
        Assert.Equal("other group", await fast.ReadTextAsync());

        Assert.Equal("group 1", await slow.ReadTextAsync());
        Assert.Equal("group 2", await slow.ReadTextAsync());
        Assert.Equal("group 2", await fast.ReadTextAsync());
    }

    // What each server sends to the other when their modes differ.
    [Fact]
    public async Task ServersInDifferentModesUnderstandEachOtherInPart()
    {
        using var dedicated = CreateServer(otherMode: ChannelMode.Dedicated);
        using var shared = CreateServer(otherMode: ChannelMode.Shared);
        using var onDedicated = new TestClient("user1");
        using var onShared = new TestClient("user2");
        await dedicated.EnterAsync(onDedicated);
        await shared.EnterAsync(onShared);
        await shared.Manager.AddToGroupAsync(onDedicated.Id, "group1").WaitAsync(TestBus.Limit);
        await dedicated.Manager.AddToGroupAsync(onShared.Id, "group2").WaitAsync(TestBus.Limit);

        await shared.Manager.SendConnectionAsync(onDedicated.Id, "Hello", ["connection"]);
        Assert.Equal("connection", await onDedicated.ReadTextAsync());
        await shared.Manager.SendUserAsync("user1", "Hello", ["user"]);
        Assert.Equal("user", await onDedicated.ReadTextAsync());
        await shared.Manager.SendGroupAsync("group1", "Hello", ["group"]);
        Assert.Equal("group", await onDedicated.ReadTextAsync());

        await dedicated.Manager.SendConnectionAsync(onShared.Id, "Hello", ["lost"]);
        await dedicated.Manager.SendUserAsync("user2", "Hello", ["lost"]);
        await dedicated.Manager.SendGroupAsync("group2", "Hello", ["lost"]);
        await dedicated.Manager.SendAllAsync("Hello", ["all"]);
        Assert.Equal("all", await onShared.ReadTextAsync());

        // The queues of two channels have no order between them. A second one makes it unlikely that anything else came.
        await dedicated.Manager.SendAllAsync("Hello", ["nothing before"]);
        Assert.Equal("nothing before", await onShared.ReadTextAsync());

        await dedicated.Manager.RemoveFromGroupAsync(onShared.Id, "group2").WaitAsync(TestBus.Limit);
        Assert.DoesNotContain("group:group2", shared.Manager.Bus.Subscriptions);
    }

    [Fact]
    public async Task EachDestinationIsDeliveredOnce()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var member = new TestClient("user1");
        using var other = new TestClient("user2");
        await server2.EnterAsync(member);
        await server2.EnterAsync(other);
        foreach (var group in (string[])["a", "b"])
        {
            await server2.Manager.AddToGroupAsync(member.Id, group).WaitAsync(TestBus.Limit);
        }

        await server1.Manager.SendGroupsAsync(["a", "b", "", "c"], "Hello", ["groups"]);
        await server1.Manager.SendUsersAsync(["user1", "user2", ""], "Hello", ["users"]);
        await server1.Manager.SendConnectionsAsync([member.Id, other.Id, "nobody"], "Hello", ["connections"]);
        await server1.Manager.SendAllAsync("Hello", ["end"]);

        // Twice for the two groups, and not four times. The queues of two channels have no order between them.
        Assert.Equal(["connections", "end", "groups", "groups", "users"], await ReadAsync(member, 5));
        Assert.Equal(["connections", "end", "users"], await ReadAsync(other, 3));
        await server1.Manager.SendAllAsync("Hello", ["nothing before"]);
        Assert.Equal("nothing before", await member.ReadTextAsync());
        Assert.Equal("nothing before", await other.ReadTextAsync());

        static async Task<string[]> ReadAsync(TestClient client, int count)
        {
            var messages = new string[count];
            for (var i = 0; i < count; i++)
            {
                messages[i] = await client.ReadTextAsync();
            }

            Array.Sort(messages, StringComparer.Ordinal);
            return messages;
        }
    }

    // Names of users and groups can be personal data, and the connection string has the password.
    [Fact]
    public async Task LogHasNoNamesNorCredentials()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient("ana@example.com");
        await server2.EnterAsync(client);
        await server1.ConnectAsync();
        await server1.Manager.AddToGroupAsync(client.Id, "secret-group").WaitAsync(TestBus.Limit);
        await server1.Manager.SendGroupAsync("secret-group", "Hello", ["secret-content"]);
        Assert.Equal("secret-content", await client.ReadTextAsync());
        await server2.Manager.OnDisconnectedAsync(client.HubConnection);

        var entries = server1.Logger.Entries.Concat(server2.Logger.Entries).ToArray();
        foreach (var id in (int[])[3, 4, 5, 6])
        {
            Assert.Contains(entries, entry => entry.Id == id && entry.Level == LogLevel.Trace);
        }

        var secret = new NpgsqlConnectionStringBuilder(postgres.ConnectionString).Password!;
        Assert.DoesNotContain(entries, entry => entry.Message.Contains(secret) || entry.Message.Contains("ana@example.com") || entry.Message.Contains("secret-"));
        var settings = new NpgsqlConnectionStringBuilder(postgres.ConnectionString);
        Assert.Contains(entries, entry => entry.Id == 1 && entry.Message.StartsWith($"Connecting to PostgreSQL endpoints: {settings.Host}:{settings.Port}. Using Server Name: "));
    }

    // The timer of the delay is created after the failure is logged.
    private static async Task FireDelayAsync(TestManager server)
    {
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (server.Time.Pending == 0)
        {
            await Task.Delay(5, limit.Token);
        }

        server.Time.FirePending();
    }
}
