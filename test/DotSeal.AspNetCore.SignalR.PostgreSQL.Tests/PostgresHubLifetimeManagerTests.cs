// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Protocol;
using Microsoft.AspNetCore.SignalR.Specification.Tests;
using Microsoft.Extensions.Options;
using Newtonsoft.Json.Linq;
using Newtonsoft.Json.Serialization;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public class DedicatedPostgresHubLifetimeManagerTests(PostgresFixture postgres) : PostgresHubLifetimeManagerTests(postgres, ChannelMode.Dedicated);

[Collection(PostgresCollection.Name)]
public class SharedPostgresHubLifetimeManagerTests(PostgresFixture postgres) : PostgresHubLifetimeManagerTests(postgres, ChannelMode.Shared);

// The backplane is a channel prefix in the database that all tests share.
public abstract class PostgresHubLifetimeManagerTests(PostgresFixture postgres, ChannelMode mode) : ScaleoutHubLifetimeManagerTests<string>, IDisposable
{
    private readonly List<TestManager> _managers = [];

    public class TestObject
    {
        public string? TestProperty { get; set; }
    }

    [Fact]
    public async Task CamelCasedJsonIsPreservedAcrossPostgresBoundary()
    {
        var prefix = CreateBackplane();
        var jsonOptions = new NewtonsoftJsonHubProtocolOptions();
        jsonOptions.PayloadSerializerSettings.ContractResolver = new CamelCasePropertyNamesContractResolver();

        using var client1 = new TestClient();
        using var client2 = new TestClient();

        // The sending manager has serializer settings
        var server1 = CreateServer(prefix, new NewtonsoftJsonHubProtocol(Options.Create(jsonOptions)));

        // The receiving one doesn't matter because of how we serialize!
        var server2 = CreateServer(prefix);

        await server1.EnterAsync(client1);
        await server2.EnterAsync(client2);

        await server1.Manager.SendAllAsync("Hello", [new TestObject { TestProperty = "Foo" }]);

        var message = Assert.IsType<InvocationMessage>(await client2.ReadAsync().WaitAsync(TestBus.Limit));
        Assert.Equal("Hello", message.Target);
        var property = Assert.Single(Assert.IsType<JObject>(Assert.Single(message.Arguments)).Properties());
        Assert.Equal("testProperty", property.Name);
        Assert.Equal("Foo", property.Value.Value<string>());
    }

    [Fact]
    public async Task ErrorFromFirstConnectionLogsAndAllowsDisconnect()
    {
        using var hold = new ManualResetEventSlim();
        var first = 0;
        var server = CreateServer(CreateBackplane(), executing: command =>
        {
            if (command.IsListen && Interlocked.Exchange(ref first, 1) == 0)
            {
                hold.Wait(TestBus.Limit);
                postgres.TerminateAsync(command.ProcessId).GetAwaiter().GetResult();
            }
        });
        using var client = new TestClient();

        var connected = server.Manager.OnConnectedAsync(client.HubConnection);
        hold.Set();

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => connected.WaitAsync(TestBus.Limit));
        await server.Manager.OnDisconnectedAsync(client.HubConnection).WaitAsync(TestBus.Limit);
        Assert.Single(server.Logger.Entries, entry => entry is { Id: 14, Message: "Error connecting to PostgreSQL." });

        // It connects by itself, and only the channels of the server are left.
        await server.ConnectAsync();
        Assert.Equal(["ack", "all", "groups"], server.Manager.Bus.Subscriptions.Order());
    }

    [Fact]
    public async Task PatternGroupAndUser()
    {
        var prefix = CreateBackplane();
        var server1 = CreateServer(prefix);
        var server2 = CreateServer(prefix);
        using var client = new TestClient("*");
        await server1.EnterAsync(client);
        await server1.Manager.AddToGroupAsync(client.Id, "*").WaitAsync(TestBus.Limit);

        await server2.Manager.SendGroupAsync("other", "Hello", ["group:other"]);
        await server2.Manager.SendUserAsync("other", "Hello", ["user:other"]);
        await server2.Manager.SendGroupAsync("*", "Hello", ["group:*"]);
        Assert.Equal("group:*", await client.ReadTextAsync());
        await server2.Manager.SendUserAsync("*", "Hello", ["user:*"]);
        Assert.Equal("user:*", await client.ReadTextAsync());
    }

    // Regression test:
    // There was a bug where internal state removed the group from the connection on mismatched casing.
    // Meaning we wouldn't remove the connection from the internal group collection and unsubscribe from the channel when the group was empty.
    [Fact]
    public async Task GroupCasingIsRespected()
    {
        var server = CreateServer(CreateBackplane());
        using var client = new TestClient();
        await server.EnterAsync(client);

        await server.Manager.AddToGroupAsync(client.Id, "customgroup").WaitAsync(TestBus.Limit);
        await server.Manager.RemoveFromGroupAsync(client.Id, "CUSTOMGROUP").WaitAsync(TestBus.Limit);
        Assert.Contains("group:customgroup", server.Manager.Bus.Subscriptions);

        await server.Manager.OnDisconnectedAsync(client.HubConnection).WaitAsync(TestBus.Limit);
        Assert.DoesNotContain("group:customgroup", server.Manager.Bus.Subscriptions);
    }

    [Fact]
    public async Task DisconnectingRemovesEverySubscription()
    {
        var server = CreateServer(CreateBackplane());
        using var client = new TestClient("user");
        await server.EnterAsync(client);
        await server.Manager.AddToGroupAsync(client.Id, "group1").WaitAsync(TestBus.Limit);
        await server.Manager.AddToGroupAsync(client.Id, "group2").WaitAsync(TestBus.Limit);
        Assert.Equal(7, server.Manager.Bus.Subscriptions.Count);

        await server.Manager.OnDisconnectedAsync(client.HubConnection).WaitAsync(TestBus.Limit);
        Assert.Equal(["ack", "all", "groups"], server.Manager.Bus.Subscriptions.Order());
    }

    public override string CreateBackplane() => Guid.NewGuid().ToString("N");

    public override HubLifetimeManager<Hub> CreateNewHubLifetimeManager() => CreateNewHubLifetimeManager(CreateBackplane());

    public override HubLifetimeManager<Hub> CreateNewHubLifetimeManager(string backplane) => CreateServer(backplane).Manager;

    private TestManager CreateServer(string prefix, IHubProtocol? jsonProtocol = null, Action<CommandTap.Command>? executing = null)
    {
        var server = new TestManager(postgres, prefix, mode, jsonProtocol: jsonProtocol, executing: executing);
        _managers.Add(server);
        return server;
    }

    public void Dispose()
    {
        foreach (var manager in _managers)
        {
            manager.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    // Client results aren't implemented yet. The specification has no way to leave tests out, so these hide them.
#pragma warning disable xUnit1024 // Test methods cannot have overloads
    private const string ClientResults = "Client results are not implemented yet.";

    [Fact(Skip = ClientResults)]
    public new Task CanProcessClientReturnResult() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task CanProcessClientReturnErrorResult() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task ExceptionWhenIncorrectClientCompletesClientResult() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task ConnectionIDNotPresentWhenInvokingClientResult() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task InvokesForMultipleClientsDoNotCollide() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task ClientDisconnectsWithoutCompletingClientResult() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task CanCancelClientResult() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task CanProcessClientReturnResultAcrossServers() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task CanProcessClientReturnErrorResultAcrossServers() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task ConnectionIDNotPresentMultiServerWhenInvokingClientResult() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task ClientDisconnectsWithoutCompletingClientResultOnSecondServer() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task InvocationsFromDifferentServersUseUniqueIDs() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task ConnectionDoesNotExist_FailsInvokeConnectionAsync() => Task.CompletedTask;

    [Fact(Skip = ClientResults)]
    public new Task ClientReturnResultAcrossServersWithWrongReturnedTypeErrors() => Task.CompletedTask;
#pragma warning restore xUnit1024
}
