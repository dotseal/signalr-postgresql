using System.Buffers;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal.MsgPack;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Protocol;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(ClientResultCollection.Name)]
public sealed class DedicatedClientResultTests(PostgresFixture postgres) : ClientResultTests(postgres, ChannelMode.Dedicated);

[Collection(ClientResultCollection.Name)]
public sealed class SharedClientResultTests(PostgresFixture postgres) : ClientResultTests(postgres, ChannelMode.Shared);

// What the specification doesn't cover: the receipt, its deadline and what can fail in between.
public abstract class ClientResultTests(PostgresFixture postgres, ChannelMode mode)
{
    private const string Canceled = "Invocation canceled by the server.";
    private readonly string _prefix = Guid.NewGuid().ToString("N");

    private TestManager CreateServer(bool manualTime = false, ChannelMode? otherMode = null)
        => new(postgres, _prefix, otherMode ?? mode, manualTime);

    [Fact]
    public async Task ReceiptDoesntWaitForTheTurnOfTheMessage()
    {
        using var server1 = CreateServer(manualTime: true);
        using var server2 = CreateServer();
        using var slow = new TestClient(pauseWriterThreshold: 1);
        await server1.ConnectAsync();
        await server2.EnterAsync(slow);

        // Nobody reads the client, so its first write never ends and the request stays behind it.
        await server1.Manager.SendConnectionAsync(slow.Id, "Hello", ["first"]);
        var result = InvokeAsync(server1, slow.Id);
        await AfterTheAnswersAsync(server1, server2, slow);
        server1.Time.Advance(TimeSpan.FromMinutes(1));
        server1.Time.Advance(TimeSpan.FromMinutes(1));
        await AfterTheAnswersAsync(server1, server2, slow);
        Assert.False(result.IsCompleted);

        Assert.Equal("first", await slow.ReadTextAsync());
        await AnswerAsync(server2, slow, 7);
        Assert.Equal(7, await result.WaitAsync(TestBus.Limit));
    }

    [Fact]
    public async Task RequestsInTheQueueOfAClientThatLeftAreAnswered()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var slow = new TestClient(pauseWriterThreshold: 1);
        await server1.ConnectAsync();
        await server2.EnterAsync(slow);
        await server1.Manager.SendConnectionAsync(slow.Id, "Hello", ["first"]);
        var results = Enumerable.Range(0, 20).Select(_ => InvokeAsync(server1, slow.Id)).ToArray();
        await AfterTheAnswersAsync(server1, server2, slow);

        // The first write only ends with the abort, so the queue still has them all when the connection leaves.
        await server2.Manager.OnDisconnectedAsync(slow.HubConnection).WaitAsync(TestBus.Limit);
        slow.HubConnection.Abort();

        foreach (var result in results)
        {
            var error = await Assert.ThrowsAsync<HubException>(() => result.WaitAsync(TestBus.Limit));
            Assert.Equal("Connection disconnected.", error.Message);
        }
    }

    [Fact]
    public async Task ReceiptTimeoutCountsFromTheCommit()
    {
        using var server = CreateServer(manualTime: true);
        await server.ConnectAsync();
        using var hold = new Hold();
        server.Executing = command => hold.WaitIf(command.IsBatch);

        var result = InvokeAsync(server, "nobody");
        hold.WaitUntilReached();
        server.Time.Advance(TimeSpan.FromMinutes(1));
        await Task.Delay(50);
        Assert.False(result.IsCompleted);

        // The clock of the test runs much faster than the database, so it only moves after the commit.
        hold.Release();
        await TestBus.WaitUntilAsync(() => server.Metrics.Observe("queued_sends") == 0);
        var elapsed = await AdvanceUntilAsync(server, result);
        Assert.InRange(elapsed, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(60));
        var error = await Assert.ThrowsAsync<IOException>(() => result);
        Assert.Equal("Connection 'nobody' does not exist.", error.Message);
    }

    [Fact]
    public async Task SlowCommitDoesntLoseAConnectionThatExists()
    {
        using var server1 = CreateServer(manualTime: true);
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        using var hold = new Hold();
        server1.Executing = command => hold.WaitIf(command.IsBatch);

        var result = InvokeAsync(server1, client.Id);
        hold.WaitUntilReached();
        server1.Time.Advance(TimeSpan.FromMinutes(1));
        hold.Release();

        await AnswerAsync(server2, client, 7);
        Assert.Equal(7, await result.WaitAsync(TestBus.Limit));
    }

    // The result comes with neither the receipt nor the commit seen here.
    [Fact]
    public async Task ResultIsWorthAReceipt()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        await server1.ConnectAsync();
        using var hold = new Hold();
        // Only the request: the callback of an earlier batch, like the check's, can still be about to run.
        server1.Executed = command => hold.WaitIf(command.Carries(PostgresChannels.Connection("nobody")));

        var result = InvokeAsync(server1, "nobody");
        hold.WaitUntilReached();
        await ReturnAsync(server2, server1, CompletionMessage.WithResult(InvocationIdOf(server1), 7));

        Assert.Equal(7, await result.WaitAsync(TestBus.Limit));
        Assert.False(hold.IsReleased);
    }

    [Fact]
    public async Task RequestThatIsntPublishedFailsWithItsError()
    {
        using var server = CreateServer();
        await server.ConnectAsync();
        server.Executing = command =>
        {
            if (command.IsBatch)
            {
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => InvokeAsync(server, "nobody").WaitAsync(TestBus.Limit));
        Assert.False(server.Manager.TryGetReturnType(InvocationIdOf(server), out _));
    }

    // The commit happened, the receipt came, and only then the sender sees an error.
    [Fact]
    public async Task ReceiptIsWorthMoreThanTheErrorOfThePublisher()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        using var hold = new Hold();
        server1.Executed = command =>
        {
            if (command.Carries(PostgresChannels.Connection(client.Id)) && !hold.IsReleased)
            {
                hold.WaitIf(true);
                throw new NpgsqlException("The connection was lost after the commit.");
            }
        };

        var result = InvokeAsync(server1, client.Id);
        hold.WaitUntilReached();
        await server1.WaitForAnswersAsync(1);

        // The log comes before the receipt is handled.
        await server1.Manager.Bus.DrainAsync(PostgresChannels.Ack).WaitAsync(TestBus.Limit);
        hold.Release();
        await server1.Logger.WaitForAsync(24);
        await Task.Delay(50);
        Assert.False(result.IsCompleted);

        await AnswerAsync(server2, client, 7);
        Assert.Equal(7, await result.WaitAsync(TestBus.Limit));
    }

    [Theory]
    [InlineData("listener")]
    [InlineData("commit")]
    [InlineData("receipt")]
    [InlineData("result")]
    public async Task TokenOfTheCallerEndsTheWait(string waitingFor)
    {
        using var server1 = CreateServer(manualTime: true);
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        using var hold = new Hold();
        if (waitingFor == "listener")
        {
            server1.Time.HoldDelays = true;
            await postgres.TerminateAsync(server1.ListenerProcessId);
            await server1.Logger.WaitForAsync(9);
        }
        else if (waitingFor == "commit")
        {
            server1.Executing = command => hold.WaitIf(command.IsBatch);
        }

        using var token = new CancellationTokenSource();
        var before = server1.Commands.Count(command => command.IsBatch);
        var result = InvokeAsync(server1, waitingFor == "receipt" ? "nobody" : client.Id, token.Token);
        switch (waitingFor)
        {
            case "commit":
                hold.WaitUntilReached();
                break;
            case "receipt":
                await server1.Manager.SendAllAsync("Hello", ["after"]).WaitAsync(TestBus.Limit);
                break;
            case "result":
                Assert.IsType<InvocationMessage>(await client.ReadAsync().WaitAsync(TestBus.Limit));
                await AfterTheAnswersAsync(server1, server2, client);
                break;
        }

        Assert.False(result.IsCompleted);
        await token.CancelAsync();
        var error = await Assert.ThrowsAsync<HubException>(() => result.WaitAsync(TestBus.Limit));
        Assert.Equal(Canceled, error.Message);

        if (waitingFor == "listener")
        {
            // Nothing was asked, and nothing is asked later.
            server1.Time.HoldDelays = false;
            server1.Time.FireDelays();
            await server1.Logger.WaitForAsync(8);
            await server1.Manager.SendAllAsync("Hello", ["after"]).WaitAsync(TestBus.Limit);
            Assert.Equal(0, server1.Published(PostgresChannels.Connection(client.Id)));
            return;
        }

        Assert.True(server1.Commands.Count(command => command.IsBatch) > before);
        hold.Release();
        Assert.False(server1.Manager.TryGetReturnType(InvocationIdOf(server1), out _));
        if (waitingFor == "commit")
        {
            // It still leaves, and its answer is ignored.
            await AnswerAsync(server2, client, 7);
            await AfterTheAnswersAsync(server1, server2, client);
        }

        Assert.DoesNotContain(server1.Logger.Entries, entry => entry.Id is 12 or 15 or 18);
    }

    [Fact]
    public async Task RequestWaitsForTheAttemptThatIsRunning()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        using var hold = new Hold();
        server1.Executing = command => hold.WaitIf(command.IsListen);
        await postgres.TerminateAsync(server1.ListenerProcessId);
        hold.WaitUntilReached();

        var result = InvokeAsync(server1, client.Id);
        await server1.Manager.SendAllAsync("Hello", ["no answer"]).WaitAsync(TestBus.Limit);
        Assert.False(result.IsCompleted);
        Assert.Equal(0, server1.Published(PostgresChannels.Connection(client.Id)));

        // Read before the request leaves: each channel is delivered on its own, so the request could overtake it.
        Assert.Equal("no answer", await client.ReadTextAsync());
        hold.Release();
        await AnswerAsync(server2, client, 7);
        Assert.Equal(7, await result.WaitAsync(TestBus.Limit));
    }

    [Fact]
    public async Task RequestBetweenAttemptsTakesTheResultOfTheNextOne()
    {
        using var server = CreateServer(manualTime: true);
        await server.ConnectAsync();
        server.Time.HoldDelays = true;
        await postgres.TerminateAsync(server.ListenerProcessId);
        await server.Logger.WaitForAsync(9);
        server.Executing = command =>
        {
            if (command.IsListen)
            {
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        var result = InvokeAsync(server, "nobody");
        Assert.False(result.IsCompleted);
        await TestBus.WaitUntilAsync(() => server.Time.HeldDelays > 0);

        server.Time.FireDelays();
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => result.WaitAsync(TestBus.Limit));
        Assert.Equal(0, server.Published(PostgresChannels.Connection("nobody")));
    }

    [Fact]
    public async Task ServersInDifferentModesAskInOneDirection()
    {
        using var dedicated = CreateServer(manualTime: true, otherMode: ChannelMode.Dedicated);
        using var shared = CreateServer(otherMode: ChannelMode.Shared);
        using var onDedicated = new TestClient();
        using var onShared = new TestClient();
        await dedicated.ConnectAsync();
        await dedicated.EnterAsync(onDedicated);
        await shared.EnterAsync(onShared);

        var works = InvokeAsync(shared, onDedicated.Id);
        await AnswerAsync(dedicated, onDedicated, 7);
        Assert.Equal(7, await works.WaitAsync(TestBus.Limit));

        var lost = InvokeAsync(dedicated, onShared.Id);
        await AdvanceUntilAsync(dedicated, lost);
        await Assert.ThrowsAsync<IOException>(() => lost);
    }

    // Anyone connected to the database can send these.
    [Fact]
    public async Task InvalidRequestsAreDiscarded()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        var channel = PostgresChannels.Connection(client.Id);
        var protocol = new PostgresProtocol(new DefaultHubMessageSerializer(new TestHubProtocolResolver([new JsonHubProtocol()]), ["json"], null));
        var request = protocol.WriteInvocation("Result", ["question"], "id", returnChannel: server1.ServerName);

        await server1.Manager.Bus.PublishAsync([channel], request, new PostgresReceiptRequest("other:t:channel", 1));
        await server1.Manager.Bus.PublishAsync([channel], protocol.WriteInvocation("Result", ["question"]), new PostgresReceiptRequest(server1.ServerName, 1001));
        await server1.Manager.Bus.PublishAsync([channel], new byte[] { 0x01 }, new PostgresReceiptRequest(server1.ServerName, 1002));
        await server1.Manager.Bus.PublishAsync([channel], request, new PostgresReceiptRequest(server1.ServerName, 1003));
        await server1.Manager.Bus.PublishAsync([channel], request, new PostgresReceiptRequest(server1.ServerName, 1003));

        Assert.Equal("id", Assert.IsType<InvocationMessage>(await client.ReadAsync().WaitAsync(TestBus.Limit)).InvocationId);
        var result = InvokeAsync(server1, client.Id);
        await AnswerAsync(server2, client, 7);
        Assert.Equal(7, await result.WaitAsync(TestBus.Limit));

        // The listener and the client's queue discard in no order between them.
        var discarded = server2.Logger.Entries.Where(entry => entry.Id == 16).Select(entry => entry.Message).ToArray();
        Assert.Equal(4, discarded.Length);
        Assert.Contains("Discarded an invalid message: Invalid server name.", discarded);
        Assert.Contains("Discarded an invalid message: The invocation ID is missing.", discarded);
        Assert.Contains("Discarded an invalid message: Repeated receipt request.", discarded);
    }

    [Fact]
    public async Task InvalidResultsAreLoggedAndTheNextOneWorks()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);

        await ReturnAsync(server2, server1, CompletionMessage.WithResult("late", 1));
        await ReturnAsync(server2, server1, PingMessage.Instance);
        await ReturnAsync(server2, server1, PingMessage.Instance, protocolName: "other");
        await server2.Manager.Bus.AnswerAsync(PostgresChannels.Return, WriteReturn("json", "{"u8.ToArray()), server1.ServerName);

        var result = InvokeAsync(server1, client.Id);
        await AnswerAsync(server2, client, 7);
        Assert.Equal(7, await result.WaitAsync(TestBus.Limit));
        Assert.Contains("protocol other", Assert.Single(server1.Logger.Entries, entry => entry.Id == 12).Message);
        Assert.Equal(2, server1.Logger.Entries.Count(entry => entry.Id == 15));
        Assert.DoesNotContain(server1.Logger.Entries, entry => entry.Id == 18);
    }

    [Fact]
    public async Task ResultThatIsntPublishedIsLogged()
    {
        using var server1 = CreateServer();
        using var server2 = CreateServer();
        using var client = new TestClient();
        await server1.ConnectAsync();
        await server2.EnterAsync(client);
        var result = InvokeAsync(server1, client.Id);
        var invocation = Assert.IsType<InvocationMessage>(await client.ReadAsync().WaitAsync(TestBus.Limit));
        server2.Executing = command =>
        {
            if (command.Carries(PostgresChannels.Return))
            {
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        };

        await server2.Manager.SetConnectionResultAsync(client.Id, CompletionMessage.WithResult(invocation.InvocationId!, "secret-result"));
        await server2.Logger.WaitForAsync(13);
        var entry = Assert.Single(server2.Logger.Entries, entry => entry.Id == 13);
        Assert.Contains(invocation.InvocationId!, entry.Message);
        Assert.DoesNotContain("secret-result", entry.Message + entry.Exception);
        Assert.False(result.IsCompleted);
    }

    internal static Task<int> InvokeAsync(TestManager server, string connectionId, CancellationToken cancellationToken = default)
        => server.Manager.InvokeConnectionAsync<int>(connectionId, "Result", ["question"], cancellationToken);

    // What the hub does when the client answers.
    internal static async Task AnswerAsync(TestManager server, TestClient client, int result)
    {
        var invocation = Assert.IsType<InvocationMessage>(await client.ReadAsync().WaitAsync(TestBus.Limit));
        Assert.True(server.Manager.TryGetReturnType(invocation.InvocationId!, out _));
        await server.Manager.SetConnectionResultAsync(client.Id, CompletionMessage.WithResult(invocation.InvocationId!, result));
    }

    // The ack of a group comes behind every receipt that the other server already gave.
    internal static Task AfterTheAnswersAsync(TestManager server1, TestManager server2, TestClient client)
    {
        Assert.NotSame(server1, server2);
        return server1.Manager.RemoveFromGroupAsync(client.Id, "none").WaitAsync(TestBus.Limit);
    }

    private static async Task<TimeSpan> AdvanceUntilAsync(TestManager server, Task task)
    {
        var elapsed = TimeSpan.Zero;
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (!task.IsCompleted)
        {
            await Task.Delay(5, limit.Token);
            server.Time.Advance(TimeSpan.FromSeconds(5));
            elapsed += TimeSpan.FromSeconds(5);
        }

        return elapsed;
    }

    private static string InvocationIdOf(TestManager server)
    {
        var payload = server.Commands.Last(command => command.Carries(PostgresChannels.Connection("nobody")) || command.Payloads.Any(IsRequest)).Payloads.Last(IsRequest);
        return PostgresProtocol.ReadInvocation(Read(payload).Content).InvocationId!;
    }

    private static bool IsRequest(string payload) => Read(payload).Receipt is not null;

    private static PostgresEnvelope Read(string payload)
        => PostgresEnvelope.Read(new NotificationReassembler(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance).Add(payload)!);

    private static Task ReturnAsync(TestManager from, TestManager to, HubMessage message, string protocolName = "json")
        => from.Manager.Bus.AnswerAsync(PostgresChannels.Return, WriteReturn(protocolName, new JsonHubProtocol().GetMessageBytes(message)), to.ServerName);

    private static byte[] WriteReturn(string protocolName, ReadOnlyMemory<byte> message)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new MsgPackWriter(output);
        writer.WriteArrayHeader(2);
        writer.Write(protocolName);
        writer.Write(message.Span);
        return output.WrittenSpan.ToArray();
    }
}

// Stops one server at a command until the test lets it go.
internal sealed class Hold : IDisposable
{
    private readonly ManualResetEventSlim _reached = new();
    private readonly ManualResetEventSlim _released = new();

    public bool IsReleased => _released.IsSet;

    public void WaitIf(bool condition)
    {
        if (condition)
        {
            _reached.Set();
            _released.Wait(2 * TestBus.Limit);
        }
    }

    public void WaitUntilReached() => Assert.True(_reached.Wait(TestBus.Limit));

    public void Release() => _released.Set();

    public void Dispose() => Release();
}
