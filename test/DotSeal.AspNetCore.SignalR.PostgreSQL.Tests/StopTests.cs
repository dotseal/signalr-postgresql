using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;
using static DotSeal.AspNetCore.SignalR.PostgreSQL.Tests.ClientResultTests;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(ClientResultCollection.Name)]
public sealed class DedicatedStopTests(PostgresFixture postgres) : StopTests(postgres, ChannelMode.Dedicated)
{
    [Fact]
    public async Task WhoeverIsEnteringEntersAtOnce()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer(manualTime: true);
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        using var hold = new Hold();
        server2.Executing = command => hold.WaitIf(command.IsListen);

        // The remote one takes the pass that is running, and the local one waits for the next.
        var remote = server1.Manager.AddToGroupAsync(client.Id, "remote");
        hold.WaitUntilReached();
        var local = server2.Manager.AddToGroupAsync(client.Id, "local");
        Assert.False(local.IsCompleted);

        var stop = server2.StopAsync();
        await local.WaitAsync(TestBus.Limit);
        await remote.WaitAsync(TestBus.Limit);
        Assert.False(stop.IsCompleted);

        hold.Release();
        await stop.WaitAsync(TestBus.Limit);
        Assert.DoesNotContain(server2.Logger.Entries, entry => entry.Id == 11);
    }
}

[Collection(ClientResultCollection.Name)]
public sealed class SharedStopTests(PostgresFixture postgres) : StopTests(postgres, ChannelMode.Shared);

public abstract class StopTests(PostgresFixture postgres, ChannelMode mode)
{
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(5);
    private readonly string _prefix = Guid.NewGuid().ToString("N");

    protected PostgresFixture Postgres => postgres;

    private protected TestManager CreateServer(bool manualTime = false, string? connectionString = null)
        => new(postgres, _prefix, mode, manualTime, connectionString: connectionString);

    // One request that the client has and didn't answer, and others that wait behind a client that doesn't read.
    [Fact]
    public async Task EveryRequestIsAnsweredAndNothingElseReachesTheClient()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer(manualTime: true);
        using var client = new TestClient();
        using var slow = new TestClient(pauseWriterThreshold: 1);
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        await server2.EnterAsync(slow);
        var results = new List<Task<int>> { InvokeAsync(server1, client.Id) };
        var delivered = Assert.IsType<InvocationMessage>(await client.ReadAsync().WaitAsync(TestBus.Limit));
        await server1.Manager.SendConnectionAsync(slow.Id, "Hello", ["first"]);
        results.AddRange(Enumerable.Range(0, 20).Select(_ => InvokeAsync(server1, slow.Id)));
        await AfterTheAnswersAsync(server1, server2, slow);

        // With the clock stopped, a stop that waited for a client, or for the traffic to end, would never end.
        using var stopped = new CancellationTokenSource();
        var traffic = Task.Run(async () =>
        {
            while (!stopped.IsCancellationRequested)
            {
                await server1.Manager.SendConnectionAsync(client.Id, "Hello", ["traffic"]);
            }
        });
        await server2.StopAsync().WaitAsync(TestBus.Limit);
        await stopped.CancelAsync();
        await traffic.WaitAsync(TestBus.Limit);

        foreach (var result in results)
        {
            var error = await Assert.ThrowsAsync<HubException>(() => result.WaitAsync(TestBus.Limit));
            Assert.Equal("Invocation canceled by the server.", error.Message);
        }

        Assert.Equal("first", await slow.ReadTextAsync());
        await Task.Delay(50);
        Assert.Null(slow.TryRead());
        await server2.Manager.SetConnectionResultAsync(client.Id, CompletionMessage.WithResult(delivered.InvocationId!, 7));
        Assert.DoesNotContain(server2.Logger.Entries, entry => entry.Id is 11 or 13 or 18);
    }

    [Fact]
    public async Task WhatArrivesDuringTheStopHasNoAnswer()
    {
        using var server1 = CreateServer(manualTime: true);
        using var server2 = CreateServer(manualTime: true);
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        using var hold = new Hold();
        server2.Executing = command => hold.WaitIf(command.IsBatch);
        var last = server2.Manager.SendAllAsync("Hello", ["last"]);
        hold.WaitUntilReached();
        var stop = server2.StopAsync();
        await WaitUntilStoppingAsync(server2);

        var result = InvokeAsync(server1, client.Id);
        var add = server1.Manager.AddToGroupAsync(client.Id, "late");
        await server1.Manager.SendConnectionAsync(client.Id, "Hello", ["late"]);
        await server1.Manager.Bus.AnswerAsync(PostgresChannels.Ack, PostgresProtocol.WriteAck(-1), server2.ServerName);
        await server2.WaitForAnswersAsync(1);

        await Assert.ThrowsAsync<ObjectDisposedException>(() => server2.Manager.SendAllAsync("Hello", ["new"]));
        hold.Release();
        await last.WaitAsync(TestBus.Limit);
        await stop.WaitAsync(TestBus.Limit);
        Assert.Equal(0, server2.Published(PostgresChannels.Ack));
        Assert.Equal(0, server2.Published(PostgresChannels.Return));
        Assert.Null(client.TryRead());
        Assert.False(result.IsCompleted);
        Assert.False(add.IsCompleted);
    }

    [Fact]
    public async Task QueueLeavesInOrderBeforeTheEnd()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer(manualTime: true);
        using var client = new TestClient();
        await server1.EnterAsync(client);
        await server2.ConnectAsync();
        using var hold = new Hold();
        server2.Executing = command => hold.WaitIf(command.IsBatch);
        var sent = new List<Task> { server2.Manager.SendAllAsync("Hello", ["0"]) };
        hold.WaitUntilReached();
        sent.AddRange(Enumerable.Range(1, 100).Select(i => server2.Manager.SendAllAsync("Hello", [i.ToString()])));

        var stop = server2.StopAsync();
        await WaitUntilStoppingAsync(server2);
        await Task.Delay(100);
        Assert.DoesNotContain(sent, task => task.IsCompleted);
        hold.Release();
        await stop.WaitAsync(TestBus.Limit);

        await Task.WhenAll(sent).WaitAsync(TestBus.Limit);
        for (var i = 0; i <= 100; i++)
        {
            Assert.Equal(i.ToString(), await client.ReadTextAsync());
        }
    }

    [Fact]
    public async Task QueueWaitsForTheConnectionWithinTheStop()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer(manualTime: true);
        using var client = new TestClient();
        await server1.EnterAsync(client);
        await server2.ConnectAsync();
        server2.Time.HoldDelays = true;
        server2.Executing = command =>
        {
            if (command.IsBatch)
            {
                server2.Executing = null;
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => server2.Manager.SendAllAsync("Hello", ["lost"]).WaitAsync(TestBus.Limit));
        var queued = server2.Manager.SendAllAsync("Hello", ["queued"]);

        var stop = server2.StopAsync();
        await WaitUntilStoppingAsync(server2);
        Assert.False(queued.IsCompleted);
        server2.Time.HoldDelays = false;
        while (!stop.IsCompleted)
        {
            server2.Time.FireDelays();
            await Task.WhenAny(stop, Task.Delay(5));
        }

        await queued.WaitAsync(TestBus.Limit);
        Assert.Equal("queued", await client.ReadTextAsync());
    }

    // The client already answered, and its answer isn't in the publisher's queue yet.
    [Fact]
    public async Task ResultThatIsStillBeingWrittenLeaves()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer(manualTime: true);
        using var client = new TestClient();
        using var hold = new Hold();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        client.HubConnection.Protocol = new SlowProtocol(hold);
        var result = InvokeAsync(server1, client.Id);
        var answer = Task.Run(() => AnswerAsync(server2, client, 7));
        hold.WaitUntilReached();

        var stop = server2.StopAsync();
        await WaitUntilStoppingAsync(server2);
        await Task.Delay(50);
        Assert.False(stop.IsCompleted);
        hold.Release();

        await stop.WaitAsync(TestBus.Limit);
        await answer.WaitAsync(TestBus.Limit);
        Assert.Equal(7, await result.WaitAsync(TestBus.Limit));
    }

    // A change of group that is still in the queue of the commands when the server stops.
    [Fact]
    public async Task GroupCommandThatWasAlreadyHereIsAcknowledged()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer(manualTime: true);
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        using var hold = new Hold();

        // Holds the first command in the middle, where it subscribes to the group.
        server2.Logger.Logging = id => hold.WaitIf(id == 3);
        var adds = Enumerable.Range(0, 50).Select(i => server1.Manager.AddToGroupAsync(client.Id, "g" + i)).ToArray();
        hold.WaitUntilReached();
        await server1.Manager.SendAllAsync("Hello", ["after"]).WaitAsync(TestBus.Limit);
        Assert.Equal("after", await client.ReadTextAsync());

        var stop = server2.StopAsync();
        await WaitUntilStoppingAsync(server2);
        await Task.Delay(50);
        Assert.False(stop.IsCompleted);
        hold.Release();
        await stop.WaitAsync(TestBus.Limit);
        await Task.WhenAll(adds).WaitAsync(TestBus.Limit);
        Assert.DoesNotContain(server2.Logger.Entries, entry => entry.Id == 11);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WhoeverWaitsForTheListenerFailsWithoutHavingAsked(bool duringAnAttempt)
    {
        using var server = CreateServer(manualTime: true);
        await server.ConnectAsync();
        using var hold = new Hold();
        server.Time.HoldDelays = !duringAnAttempt;
        server.Executing = command => hold.WaitIf(command.IsListen);
        await postgres.TerminateAsync(server.ListenerProcessId);
        await server.Logger.WaitForAsync(9);
        if (duringAnAttempt)
        {
            hold.WaitUntilReached();
        }

        var result = InvokeAsync(server, "nobody");
        var add = server.Manager.AddToGroupAsync("nobody", "a");
        var stop = server.StopAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => result.WaitAsync(TestBus.Limit));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => add.WaitAsync(TestBus.Limit));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => InvokeAsync(server, "nobody").WaitAsync(TestBus.Limit));

        hold.Release();
        await stop.WaitAsync(TestBus.Limit);
        Assert.Equal(0, server.Published(PostgresChannels.Connection("nobody")));
        Assert.Equal(0, server.Published(PostgresChannels.Groups));
    }

    [Theory]
    [InlineData("receipt")]
    [InlineData("result")]
    [InlineData("local")]
    public async Task WhoeverAskedFailsWhenTheServerEnds(string waitingFor)
    {
        using var server1 = CreateServer(manualTime: true);
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await (waitingFor == "local" ? server1 : server2).EnterAsync(client);
        var result = InvokeAsync(server1, waitingFor == "receipt" ? "nobody" : client.Id);
        if (waitingFor == "receipt")
        {
            await server1.Manager.SendAllAsync("Hello", ["after"]).WaitAsync(TestBus.Limit);
        }
        else
        {
            Assert.IsType<InvocationMessage>(await client.ReadAsync().WaitAsync(TestBus.Limit));
            await (waitingFor == "local" ? Task.CompletedTask : AfterTheAnswersAsync(server1, server2, client));
        }

        Assert.False(result.IsCompleted);
        await server1.StopAsync().WaitAsync(TestBus.Limit);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => result.WaitAsync(TestBus.Limit));
    }

    // The answer is on its way when the server starts to stop, and this server only stops listening at the end.
    [Fact]
    public async Task AnswerThatArrivesDuringTheStopIsTaken()
    {
        using var server1 = CreateServer(manualTime: true);
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        var result = InvokeAsync(server1, client.Id);
        await AfterTheAnswersAsync(server1, server2, client);
        using var hold = new Hold();
        server1.Executing = command => hold.WaitIf(command.IsBatch);
        _ = server1.Manager.SendGroupAsync("none", "Hello", ["last"]);
        hold.WaitUntilReached();
        var stop = server1.StopAsync();
        await WaitUntilStoppingAsync(server1);

        await AnswerAsync(server2, client, 7);
        Assert.Equal(7, await result.WaitAsync(TestBus.Limit));
        Assert.False(stop.IsCompleted);
        hold.Release();
        await stop.WaitAsync(TestBus.Limit);
    }

    // Another transaction holds the lock that every NOTIFY needs, so nothing leaves before the deadline.
    [Fact]
    public async Task BatchInFlightHasItsOwnResultAndTheRestFailsAtTheDeadline()
    {
        using var server = CreateServer(manualTime: true);
        await server.ConnectAsync();
        await using var blocker = await NotifyLock.TakeAsync(postgres, "stop_" + _prefix);
        var inFlight = server.Manager.SendAllAsync("Hello", ["1"]);
        await TestBus.WaitUntilAsync(() => server.Published(PostgresChannels.All) == 1);
        var queued = server.Manager.SendAllAsync("Hello", ["2"]);
        var group = server.Manager.AddToGroupAsync("nobody", "a");
        var result = InvokeAsync(server, "nobody");

        var stop = server.StopAsync();
        await server.Time.WaitForPendingAsync(StopTimeout);
        await Task.Delay(50);
        Assert.False(stop.IsCompleted);
        server.Time.FirePending(StopTimeout);
        await stop.WaitAsync(TestBus.Limit);

        await Assert.ThrowsAsync<ObjectDisposedException>(() => queued.WaitAsync(TestBus.Limit));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => group.WaitAsync(TestBus.Limit));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => result.WaitAsync(TestBus.Limit));
        await Task.Delay(200);
        Assert.False(inFlight.IsCompleted);
        await blocker.ReleaseAsync();
        await inFlight.WaitAsync(TestBus.Limit);
    }

    // The publisher fails its queue and then the acks are canceled, and a waiter can see the two in either order.
    [Fact]
    public async Task GroupRequestsThatNeverLeftFailWithTheErrorOfThePublisher()
    {
        using var server = CreateServer(manualTime: true);
        await server.ConnectAsync();
        await using var blocker = await NotifyLock.TakeAsync(postgres, "groups_" + _prefix);
        var inFlight = server.Manager.SendAllAsync("Hello", ["1"]);
        await TestBus.WaitUntilAsync(() => server.Published(PostgresChannels.All) == 1);
        var groups = Enumerable.Range(0, 500).Select(i => server.Manager.AddToGroupAsync("nobody", "g" + i)).ToArray();

        // The first ones to see the error keep their threads for a while, so the others find both already there.
        using var ended = new ManualResetEventSlim();
        var held = groups.Select(group => group.ContinueWith(_ => ended.Wait(TimeSpan.FromSeconds(1)),
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default)).ToArray();
        var stop = server.StopAsync();
        var released = stop.ContinueWith(_ => ended.Set(), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        await server.Time.WaitForPendingAsync(StopTimeout);
        server.Time.FirePending(StopTimeout);
        await stop.WaitAsync(TestBus.Limit);
        await released;
        await Task.WhenAll(held).WaitAsync(TestBus.Limit);

        Assert.Equal(0, groups.Count(group => group.IsCanceled));
        Assert.All(groups, group => Assert.IsType<ObjectDisposedException>(group.Exception?.InnerException));
        await blocker.ReleaseAsync();
        await inFlight.WaitAsync(TestBus.Limit);
    }

    // Anyone connected to the database can send it. With the clock stopped, a stop that still owed its answer would never end.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UnreadableRequestOwesNothing(bool stillInTheQueue)
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer(manualTime: true);
        using var client = new TestClient(pauseWriterThreshold: stillInTheQueue ? 1 : 32768);
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        if (stillInTheQueue)
        {
            // Nobody reads the client, so its first write never ends and the request stays behind it.
            await server1.Manager.SendConnectionAsync(client.Id, "Hello", ["first"]);
        }

        await server1.Manager.Bus.PublishAsync([PostgresChannels.Connection(client.Id)], new byte[] { 0x01 }, new PostgresReceiptRequest(server1.ServerName, 1001));
        await AfterTheAnswersAsync(server1, server2, client);
        if (!stillInTheQueue)
        {
            await server2.Logger.WaitForAsync(16);
        }

        Assert.Equal(stillInTheQueue ? 0 : 1, server2.Logger.Entries.Count(entry => entry.Id == 16));
        await server2.StopAsync().WaitAsync(TestBus.Limit);
        Assert.Single(server2.Logger.Entries, entry => entry.Id == 16);
        Assert.Equal(0, server2.Published(PostgresChannels.Return));
    }

    // A session in the pool of the application that still listened would hold the notification queue of the instance.
    [Fact]
    public async Task SessionGoesBackToThePoolWithoutListening()
    {
        using var server = CreateServer(manualTime: true);
        using var client = new TestClient();
        await server.EnterAsync(client);
        await server.Logger.WaitForAsync(20);
        var listener = server.ListenerProcessId;

        await server.StopAsync().WaitAsync(TestBus.Limit);

        // Canceling the wait can also close the session.
        await postgres.WaitForAsync($"SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = {listener} AND query <> 'UNLISTEN *'");
        await using var connection = await server.DataSource.OpenConnectionAsync();
        Assert.Equal(System.Data.ConnectionState.Open, connection.State);
    }

    [Fact]
    public async Task DataSourceOfTheContainerIsOpenUntilTheEnd()
    {
        using var tap = new CommandTap();
        using var hold = new Hold();
        tap.Executing = command => hold.WaitIf(command.IsBatch && command.Carries(PostgresChannels.All));
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(_ => tap.CreateDataSource(postgres.ConnectionString));
        services.AddSignalR().AddPostgres(options =>
        {
            options.ChannelMode = mode;
            options.ChannelPrefix = _prefix;
        });
        var provider = services.BuildServiceProvider();
        var manager = provider.GetRequiredService<HubLifetimeManager<Hub>>();
        var first = manager.SendAllAsync("Hello", ["1"]);
        hold.WaitUntilReached();
        var queued = manager.SendAllAsync("Hello", ["2"]);

        var disposed = Task.Factory.StartNew(provider.Dispose, TaskCreationOptions.LongRunning);
        hold.Release();
        await disposed.WaitAsync(TestBus.Limit);
        await first.WaitAsync(TestBus.Limit);
        await queued.WaitAsync(TestBus.Limit);
    }

    // Opening pays for the first host, and neither a receipt nor the stop pays again.
    [Fact]
    public async Task ReceiptAndStopDontWaitForAHostThatDoesntAnswer()
    {
        await using var stopped = postgres.CreateProxy();
        await using var running = postgres.CreateProxy();
        stopped.Silence();
        var settings = new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { Host = $"127.0.0.1:{stopped.Port},127.0.0.1:{running.Port}", Timeout = 4 };
        using var server1 = CreateServer();
        using var server2 = CreateServer(connectionString: settings.ConnectionString);
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        await server2.Logger.WaitForAsync(20);

        var clock = System.Diagnostics.Stopwatch.StartNew();
        var result = InvokeAsync(server1, client.Id);
        await AfterTheAnswersAsync(server1, server2, client);
        var queued = Enumerable.Range(0, 100).Select(_ => server2.Manager.SendAllAsync("Hello", ["queued"])).ToArray();
        await server2.StopAsync().WaitAsync(TestBus.Limit);
        Assert.InRange(clock.Elapsed, TimeSpan.Zero, TimeSpan.FromSeconds(3));
        await Task.WhenAll(queued).WaitAsync(TestBus.Limit);
        await Assert.ThrowsAsync<HubException>(() => result.WaitAsync(TestBus.Limit));
    }

    // From the start of the stop, also while the answers are still being written.
    private static async Task WaitUntilStoppingAsync(TestManager server)
    {
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (true)
        {
            try
            {
                await server.Manager.SendUsersAsync(["", ""], "Hello", []);
            }
            catch (ObjectDisposedException)
            {
                return;
            }

            await Task.Delay(5, limit.Token);
        }
    }

    // Stops while it writes a result.
    private sealed class SlowProtocol(Hold hold) : IHubProtocol
    {
        private readonly JsonHubProtocol _json = new();

        public string Name => _json.Name;

        public int Version => _json.Version;

        public TransferFormat TransferFormat => _json.TransferFormat;

        public bool TryParseMessage(ref ReadOnlySequence<byte> input, IInvocationBinder binder, [NotNullWhen(true)] out HubMessage? message)
            => _json.TryParseMessage(ref input, binder, out message);

        public void WriteMessage(HubMessage message, IBufferWriter<byte> output)
        {
            hold.WaitIf(message is CompletionMessage);
            _json.WriteMessage(message, output);
        }

        public ReadOnlyMemory<byte> GetMessageBytes(HubMessage message) => _json.GetMessageBytes(message);

        public bool IsVersionSupported(int version) => _json.IsVersionSupported(version);
    }
}
