using System.Buffers;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// A later version can add items at the end of these arrays, and this version has to read the rest as before.
public class PostgresProtocolGrowthTests
{
    // An array and a boolean: types that none of these messages has at the end.
    private static readonly byte[] UnknownItems = [0x92, 0xA1, 0x78, 0x2A, 0xC3];

    // Excludes the connection "a", and has the message for the protocol "p".
    private static readonly byte[] InvocationItems = [0x91, 0xA1, 0x61, 0x81, 0xA1, 0x70, 0xC4, 0x01, 0x2A];

    [Fact]
    public void IgnoresUnknownItemsInAnInvocation()
    {
        byte[] data = [0x96, .. InvocationItems, 0xA1, 0x69, 0xA1, 0x72, .. UnknownItems];

        var invocation = PostgresProtocol.ReadInvocation(data);

        AssertItems(invocation);
        Assert.Equal("i", invocation.InvocationId);
        Assert.Equal("r", invocation.ReturnChannel);
    }

    // Without a result to return, the places of the invocation ID and of the return channel are nil.
    [Fact]
    public void IgnoresUnknownItemsInAnInvocationWithoutResult()
    {
        byte[] data = [0x96, .. InvocationItems, 0xC0, 0xC0, .. UnknownItems];

        var invocation = PostgresProtocol.ReadInvocation(data);

        AssertItems(invocation);
        Assert.Null(invocation.InvocationId);
        Assert.Null(invocation.ReturnChannel);
    }

    [Fact]
    public void IgnoresUnknownItemsInAGroupCommand()
    {
        byte[] data = [0x97, 0x2A, 0xA1, 0x53, 0x01, 0xA1, 0x47, 0xA1, 0x43, .. UnknownItems];

        var command = PostgresProtocol.ReadGroupCommand(data);

        Assert.Equal(42, command.Id);
        Assert.Equal("S", command.ServerName);
        Assert.Equal(GroupAction.Add, command.Action);
        Assert.Equal("G", command.GroupName);
        Assert.Equal("C", command.ConnectionId);
    }

    [Fact]
    public void IgnoresUnknownItemsInAnAck()
    {
        byte[] data = [0x93, 0x2A, .. UnknownItems];

        Assert.Equal(42, PostgresProtocol.ReadAck(data));
    }

    [Fact]
    public void IgnoresUnknownItemsInACompletion()
    {
        byte[] data = [0x94, 0xA1, 0x70, 0xC4, 0x02, 0x01, 0x02, .. UnknownItems];

        var completion = PostgresProtocol.ReadCompletion(data);

        Assert.Equal("p", completion.ProtocolName);
        Assert.Equal([1, 2], completion.CompletionMessage.ToArray());
    }

    private static void AssertItems(PostgresInvocation invocation)
    {
        Assert.Equal(["a"], invocation.ExcludedConnectionIds);
        Assert.Equal([0x2A], invocation.Message.GetSerializedMessage(new DummyHubProtocol("p")).ToArray());
    }
}
