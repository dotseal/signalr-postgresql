using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public class PostgresChannelsTests
{
    private const string Server = "0123456789abcdef0123456789abcdef";
    private const string OtherServer = "fedcba9876543210fedcba9876543210";
    private const string Hub = "signalr:e64d3b56e85bcd0e";

    [Theory]
    [InlineData(ChannelMode.Dedicated)]
    [InlineData(ChannelMode.Shared)]
    public void BroadcastAndCheckUseTheHubChannel(ChannelMode mode)
    {
        var channels = Create(mode);

        Assert.Equal(Hub, channels.GetChannel(PostgresChannels.All));
        Assert.Equal(Hub, channels.GetChannel(PostgresChannels.Groups));
        Assert.Equal(Hub, channels.GetChannel(PostgresChannels.Check));
    }

    [Theory]
    [InlineData(ChannelMode.Dedicated)]
    [InlineData(ChannelMode.Shared)]
    public void RepliesAndWakeUseTheServerChannel(ChannelMode mode)
    {
        var channels = Create(mode);

        Assert.Equal(Hub + ":" + Server, channels.GetChannel(PostgresChannels.Ack));
        Assert.Equal(Hub + ":" + Server, channels.GetChannel(PostgresChannels.Return));
        Assert.Equal(Hub + ":" + Server, channels.GetChannel(PostgresChannels.Wake));
        Assert.Equal(Hub + ":" + OtherServer, channels.GetChannel(PostgresChannels.Ack, OtherServer));
    }

    [Theory]
    [InlineData("group:sala", "d335ffc19d1876b502ca3945eb724206")]
    [InlineData("group:Sala", "54daab2fcae0867d682937ca4575a3b1")]
    [InlineData("connection:abc", "8b0a938e384a6973143ec4be5fee58fb")]
    [InlineData("user:joão", "b29de58a9e76326adfef1b4ebaf32a02")]
    public void DedicatedGivesEachDestinationItsOwnChannel(string logicalChannel, string hash)
    {
        Assert.Equal(Hub + ":t:" + hash, Create(ChannelMode.Dedicated).GetChannel(logicalChannel));
        Assert.Equal(Hub, Create(ChannelMode.Shared).GetChannel(logicalChannel));
    }

    [Fact]
    public void LogicalChannelNames()
    {
        Assert.Equal("all", PostgresChannels.All);
        Assert.Equal("groups", PostgresChannels.Groups);
        Assert.Equal("check", PostgresChannels.Check);
        Assert.Equal("ack", PostgresChannels.Ack);
        Assert.Equal("return", PostgresChannels.Return);
        Assert.Equal("wake", PostgresChannels.Wake);
        Assert.Equal("connection:abc", PostgresChannels.Connection("abc"));
        Assert.Equal("user:joão", PostgresChannels.User("joão"));
        Assert.Equal("group:Sala", PostgresChannels.Group("Sala"));
    }

    [Theory]
    [InlineData(null, "signalr:e64d3b56e85bcd0e")]
    [InlineData("", "signalr:e64d3b56e85bcd0e")]
    [InlineData("app1", "signalr:8f887e1c63b8f61a")]
    public void ChannelPrefixChangesTheHubChannel(string? prefix, string expected)
    {
        var channels = new PostgresChannels(prefix, "MyApp.ChatHub", Server, ChannelMode.Dedicated);

        Assert.Equal(expected, channels.GetChannel(PostgresChannels.All));
    }

    [Fact]
    public void ChannelNamesFitInThePostgresLimit()
    {
        var channels = Create(ChannelMode.Dedicated);

        Assert.Equal(24, channels.GetChannel(PostgresChannels.All).Length);
        Assert.Equal(57, channels.GetChannel(PostgresChannels.Ack).Length);
        Assert.Equal(59, channels.GetChannel(PostgresChannels.Group(new string('x', 1000))).Length);
    }

    [Fact]
    public void SharedGroupsEveryDestinationInOneChannelAndKeepsRepeats()
    {
        var groups = Create(ChannelMode.Shared).GroupByChannel(["group:a", "group:b", "group:a"]);

        var group = Assert.Single(groups);
        Assert.Equal(Hub, group.Channel);
        Assert.Equal(["group:a", "group:b", "group:a"], group.LogicalChannels);
    }

    [Fact]
    public void DedicatedGroupsOneChannelPerDestinationInOrderAndKeepsRepeats()
    {
        var channels = Create(ChannelMode.Dedicated);

        var groups = channels.GroupByChannel(["group:b", "group:a", "group:b"]);

        Assert.Equal([channels.GetChannel("group:b"), channels.GetChannel("group:a")], groups.Select(g => g.Channel));
        Assert.Equal(["group:b", "group:b"], groups[0].LogicalChannels);
        Assert.Equal(["group:a"], groups[1].LogicalChannels);
    }

    [Theory]
    [InlineData("0123456789abcdef0123456789abcdef", true)]
    [InlineData("0123456789ABCDEF0123456789abcdef", false)]
    [InlineData("0123456789abcdef0123456789abcde", false)]
    [InlineData("0123456789abcdef0123456789abcdef0", false)]
    [InlineData("0123456789abcdef0123456789abcdeg", false)]
    [InlineData("0123456789abcdef0123456789abcde\n", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    public void ServerNameIs32LowercaseHexDigits(string? serverName, bool expected)
        => Assert.Equal(expected, PostgresChannels.IsValidServerName(serverName));

    private static PostgresChannels Create(ChannelMode mode) => new(null, "MyApp.ChatHub", Server, mode);
}
