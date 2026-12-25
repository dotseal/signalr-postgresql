using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public class DedicatedScenarioTests(DedicatedHubServers servers) : ScenarioTests(servers), IClassFixture<DedicatedHubServers>;

[Collection(PostgresCollection.Name)]
public class SharedScenarioTests(SharedHubServers servers) : ScenarioTests(servers), IClassFixture<SharedHubServers>;

// Hubs and clients over two servers. The scenarios come from the tests of PostgreSignalR (see THIRD-PARTY-NOTICES.txt).
public abstract class ScenarioTests(HubServers servers) : IAsyncLifetime
{
    private readonly List<ScenarioClient> _clients = [];
    private readonly string _name = Guid.NewGuid().ToString("N");

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        foreach (var client in _clients)
        {
            await client.DisposeAsync();
        }
    }

    [Fact]
    public async Task CallerOnlyDoesntReachOthers()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var other = await StartAsync(servers.SecondUrl);
        await caller.CallAsync("SendToCaller", "hello");
        await AssertReceivedAsync((caller, 1), (other, 0));
    }

    [Fact]
    public async Task OthersReachesEveryoneButTheCaller()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var other1 = await StartAsync(servers.FirstUrl);
        var other2 = await StartAsync(servers.SecondUrl);
        await caller.CallAsync("SendToOthers", "hello");
        await AssertReceivedAsync((caller, 0), (other1, 1), (other2, 1));
    }

    [Fact]
    public async Task AllExceptDoesntReachTheExcluded()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var other = await StartAsync(servers.SecondUrl);
        var excluded = await StartAsync(servers.SecondUrl);
        await caller.CallAsync("SendToAllExcept", "hello", excluded.Id);
        await AssertReceivedAsync((caller, 1), (other, 1), (excluded, 0));
    }

    [Fact]
    public async Task ConnectionsReachesOnlyThem()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var local = await StartAsync(servers.FirstUrl);
        var remote = await StartAsync(servers.SecondUrl);
        await caller.CallAsync("SendToConnection", local.Id, "hello");
        await caller.CallAsync("SendToConnection", remote.Id, "hello");
        await caller.CallAsync("SendToConnections", new[] { local.Id, remote.Id }, "hello");
        await AssertReceivedAsync((caller, 0), (local, 2), (remote, 2));
    }

    [Fact]
    public async Task UserReachesAllItsConnections()
    {
        var user1 = await StartAsync(servers.FirstUrl, _name);
        var user2 = await StartAsync(servers.SecondUrl, _name);
        var other = await StartAsync(servers.SecondUrl, "other" + _name);
        await other.CallAsync("SendToUser", _name, "hello");
        await other.CallAsync("SendToUsers", new[] { _name }, "hello");
        await AssertReceivedAsync((user1, 2), (user2, 2), (other, 0));
    }

    [Fact]
    public async Task GroupReachesItsMembersUntilTheyLeave()
    {
        var member1 = await StartAsync(servers.FirstUrl);
        var member2 = await StartAsync(servers.SecondUrl);
        for (var i = 0; i < 5; i++)
        {
            await member2.CallAsync("Join", member2.Id, _name);
            await member2.CallAsync("Leave", member2.Id, _name);
        }

        await member1.CallAsync("Join", member1.Id, _name);
        await member2.CallAsync("Join", member2.Id, _name);
        await member1.CallAsync("SendToGroup", _name, "hello");
        await AssertReceivedAsync((member1, 1), (member2, 1));

        await member2.CallAsync("Leave", member2.Id, _name);
        await member1.CallAsync("SendToGroup", _name, "hello");
        await AssertReceivedAsync((member1, 1), (member2, 0));
    }

    [Fact]
    public async Task ConnectionInTwoOfTheGroupsReceivesOneCopyForEach()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var both = await StartAsync(servers.SecondUrl);
        var one = await StartAsync(servers.SecondUrl);
        await both.CallAsync("Join", both.Id, _name + "1");
        await both.CallAsync("Join", both.Id, _name + "2");
        await one.CallAsync("Join", one.Id, _name + "2");
        await caller.CallAsync("SendToGroups", new[] { _name + "1", _name + "2" }, "hello");
        await AssertReceivedAsync((caller, 0), (both, 2), (one, 1));
    }

    [Fact]
    public async Task GroupNamesAreCaseSensitive()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var member = await StartAsync(servers.SecondUrl);
        await member.CallAsync("Join", member.Id, "Group" + _name);
        await caller.CallAsync("SendToGroup", "group" + _name, "hello");
        await AssertReceivedAsync((member, 0));
    }

    [Fact]
    public async Task GroupLeavesOutTheCallerOrTheExcluded()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var member = await StartAsync(servers.SecondUrl);
        var excluded = await StartAsync(servers.SecondUrl);
        foreach (var client in (ScenarioClient[])[caller, member, excluded])
        {
            await client.CallAsync("Join", client.Id, _name);
        }

        await caller.CallAsync("SendToOthersInGroup", _name, "hello");
        await AssertReceivedAsync((caller, 0), (member, 1), (excluded, 1));
        await caller.CallAsync("SendToGroupExcept", _name, excluded.Id, "hello");
        await AssertReceivedAsync((caller, 1), (member, 1), (excluded, 0));
    }

    [Fact]
    public async Task ConnectionJoinsAndLeavesFromAnotherServer()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var member = await StartAsync(servers.SecondUrl);
        var other = await StartAsync(servers.SecondUrl);
        await caller.CallAsync("Join", member.Id, _name);
        await caller.CallAsync("SendToGroup", _name, "hello");
        await AssertReceivedAsync((member, 1), (other, 0));

        await caller.CallAsync("Leave", member.Id, _name);
        await caller.CallAsync("SendToGroup", _name, "hello");
        await AssertReceivedAsync((member, 0), (other, 0));
    }

    [Fact]
    public async Task HubsDontReceiveEachOthersMessages()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var receiver = await StartAsync(servers.SecondUrl, _name);
        var otherLocal = await StartAsync(servers.FirstUrl, _name, path: "/other");
        var otherRemote = await StartAsync(servers.SecondUrl, _name, path: "/other");
        foreach (var client in (ScenarioClient[])[receiver, otherLocal, otherRemote])
        {
            await client.CallAsync("Join", client.Id, _name);
        }

        await caller.CallAsync("SendToAll", "hello");
        await caller.CallAsync("SendToUser", _name, "hello");
        await caller.CallAsync("SendToGroup", _name, "hello");
        await caller.CallAsync("SendToConnection", otherLocal.Id, "hello");
        await caller.CallAsync("SendToConnection", otherRemote.Id, "hello");
        await AssertReceivedAsync((caller, 1), (receiver, 3));

        await otherLocal.CallAsync("SendToAll", "end");
        Assert.Empty(await otherLocal.ReadUntilAsync("end"));
        Assert.Empty(await otherRemote.ReadUntilAsync("end"));
    }

    // Without the wait for LISTEN, the message would be sent before the server hears the channel.
    [Fact]
    public async Task MessageSentRightAfterEnteringArrives()
    {
        var sender = await StartAsync(servers.SecondUrl);
        var member = await StartAsync(servers.FirstUrl);
        for (var i = 0; i < 20; i++)
        {
            var client = await StartAsync(servers.FirstUrl, _name + i);
            await sender.CallAsync("SendToConnection", client.Id, "connection");
            Assert.Equal("connection", await client.ReadAsync());
            await sender.CallAsync("SendToUser", _name + i, "user");
            Assert.Equal("user", await client.ReadAsync());

            await member.CallAsync("Join", member.Id, _name + i);
            await sender.CallAsync("SendToGroup", _name + i, "group");
            Assert.Equal("group", await member.ReadAsync());

            await sender.CallAsync("Join", client.Id, "remote" + _name + i);
            await sender.CallAsync("SendToGroup", "remote" + _name + i, "remote group");
            Assert.Equal("remote group", await client.ReadAsync());
        }
    }

    // Around the size that no longer fits in one notification, and well above it.
    [Fact]
    public async Task MessagesOfAnySizeArriveWhole()
    {
        var sender = await StartAsync(servers.FirstUrl);
        var receiver = await StartAsync(servers.SecondUrl, _name);
        await receiver.CallAsync("Join", receiver.Id, _name);
        foreach (var length in (int[])[.. Enumerable.Range(0, 24).Select(i => 2700 + (20 * i)), 30_000])
        {
            var message = new string('a', length - 1) + 'ç';
            await sender.CallAsync("SendToConnection", receiver.Id, message);
            Assert.Equal(message, await receiver.ReadAsync());
            await sender.CallAsync("SendToGroup", _name, message);
            Assert.Equal(message, await receiver.ReadAsync());
            await sender.CallAsync("SendToUser", _name, message);
            Assert.Equal(message, await receiver.ReadAsync());
        }
    }

    [Fact]
    public async Task ClientsOfBothProtocolsReceive()
    {
        var json = await StartAsync(servers.FirstUrl);
        var messagePack = await StartAsync(servers.SecondUrl, messagePack: true);
        await json.CallAsync("Join", json.Id, _name);
        await messagePack.CallAsync("Join", messagePack.Id, _name);
        await json.CallAsync("SendToGroup", _name, "hello");
        await messagePack.CallAsync("SendToGroup", _name, "hello");
        await AssertReceivedAsync((json, 2), (messagePack, 2));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ClientReturnsItsResultOrItsError(bool acrossServers, bool messagePack)
    {
        var caller = await StartAsync(servers.FirstUrl);
        var callee = await StartAsync(acrossServers ? servers.SecondUrl : servers.FirstUrl, messagePack: messagePack);
        Assert.Equal("echo:hello", await caller.AskAsync(callee.Id, "hello"));

        callee.Answer = _ => throw new InvalidOperationException("no answer today");
        var error = await Assert.ThrowsAsync<Microsoft.AspNetCore.SignalR.HubException>(() => caller.AskAsync(callee.Id, "hello"));
        Assert.Contains("no answer today", error.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ClientThatLeavesWithoutAnsweringIsAnError(bool acrossServers)
    {
        var caller = await StartAsync(servers.FirstUrl);
        var callee = await StartAsync(acrossServers ? servers.SecondUrl : servers.FirstUrl);
        var asked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var never = new TaskCompletionSource<string>();
        callee.Answer = _ =>
        {
            asked.TrySetResult();
            return never.Task;
        };
        var answer = caller.AskAsync(callee.Id, "hello");
        await asked.Task.WaitAsync(TestBus.Limit);
        await callee.DisposeAsync();

        var error = await Assert.ThrowsAsync<Microsoft.AspNetCore.SignalR.HubException>(() => answer);
        Assert.Contains("disconnected", error.Message);
        never.TrySetCanceled();
    }

    [Fact]
    public async Task ClientReturnsItsResultAfterTheListenersAreLost()
    {
        var caller = await StartAsync(servers.FirstUrl);
        var callee = await StartAsync(servers.SecondUrl);
        await servers.RestartListenersAsync();
        Assert.Equal("echo:hello", await caller.AskAsync(callee.Id, "hello"));
    }

    private async Task<ScenarioClient> StartAsync(string url, string? user = null, bool messagePack = false, string path = "/scenario")
    {
        var client = await ScenarioClient.StartAsync(url + path, user, messagePack);
        _clients.Add(client);
        return client;
    }

    // The queues of two channels have no order between them, so the first message to all can come before the others. When
    // everything expected and that message have arrived, a second one shows that nothing else came.
    private static async Task AssertReceivedAsync(params (ScenarioClient Client, int Count)[] expected)
    {
        var first = Guid.NewGuid().ToString();
        await expected[0].Client.CallAsync("SendToAll", first);
        foreach (var (client, count) in expected)
        {
            var messages = new List<string>();
            for (var i = 0; i < count + 1; i++)
            {
                messages.Add(await client.ReadAsync());
            }

            Assert.True(messages.Remove(first), "Received more than expected.");
            Assert.All(messages, message => Assert.Equal("hello", message));
        }

        var second = Guid.NewGuid().ToString();
        await expected[0].Client.CallAsync("SendToAll", second);
        foreach (var (client, _) in expected)
        {
            Assert.Equal(second, await client.ReadAsync());
        }
    }
}
