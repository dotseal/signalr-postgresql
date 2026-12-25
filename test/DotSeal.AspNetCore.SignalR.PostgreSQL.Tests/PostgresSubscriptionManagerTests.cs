using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.AspNetCore.SignalR;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public class PostgresSubscriptionManagerTests
{
    private readonly PostgresSubscriptionManager _subscriptions = new();
    private readonly List<string> _calls = [];

    // The command of a group can arrive while the connection leaves (CVE-2026-114147).
    [Fact]
    public void ConnectionThatLeftDoesntEnterAGroup()
    {
        using var client = CreateClient();
        Add("a", client);
        Assert.Equal(["a"], _subscriptions.SetConnectionDisconnectedAndGetGroupNames(client.HubConnection));

        Add("b", client);

        Assert.Equal(["+group:a"], _calls);
        Assert.Equal(["a"], client.HubConnection.Features.Get<IPostgresFeature>()!.Groups);
    }

    [Fact]
    public void OnlyTheFirstSubscribesAndOnlyTheLastUnsubscribes()
    {
        using var client1 = CreateClient();
        using var client2 = CreateClient();
        Add("a", client1);
        Add("a", client1);
        Add("a", client2);
        Remove("a", client1);
        Remove("a", client1);
        Assert.Equal(["+group:a"], _calls);

        Remove("a", client2);
        Assert.Equal(["+group:a", "-group:a"], _calls);
    }

    private static TestClient CreateClient()
    {
        var client = new TestClient();
        client.HubConnection.Features.Set<IPostgresFeature>(new Feature());
        return client;
    }

    private void Add(string group, TestClient client)
        => _subscriptions.AddGroupSubscription("group:" + group, group, client.HubConnection, (channel, _) => _calls.Add("+" + channel));

    private void Remove(string group, TestClient client)
        => _subscriptions.RemoveGroupSubscription("group:" + group, group, client.HubConnection, channel => _calls.Add("-" + channel));

    private sealed class Feature : IPostgresFeature
    {
        public HashSet<string> Groups { get; } = new(StringComparer.Ordinal);

        public bool IsDisconnected { get; set; }
    }
}
