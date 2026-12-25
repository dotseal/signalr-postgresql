using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public class NotificationFormatTests
{
    [Fact]
    public void SinglePart()
        => Assert.Equal(
            ["10123456789abcdef0000000000000001kSo="],
            NotificationFormat.Split(new byte[] { 0x91, 0x2A }, 0x0123456789abcdef));

    [Fact]
    public void HeaderCarriesTheIndexAndTheTotalOfEachPart()
    {
        var parts = NotificationFormat.Split(new byte[5973 * 11 + 1], 0xff);

        Assert.Equal(12, parts.Count);
        Assert.StartsWith("100000000000000ff000000000000000c", parts[0]);
        Assert.StartsWith("100000000000000ff0000000b0000000c", parts[11]);
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(5973, 1)]
    [InlineData(5974, 2)]
    [InlineData(11946, 2)]
    [InlineData(11947, 3)]
    public void SplitsAtThePartSize(int length, int expected)
    {
        var parts = NotificationFormat.Split(new byte[length], 1);

        Assert.Equal(expected, parts.Count);
        Assert.All(parts, part =>
        {
            Assert.True(part.Length <= 7999);
            Assert.All(part, character => Assert.True(char.IsAscii(character)));
        });
    }

    [Fact]
    public void AFullPartHas7997Characters()
        => Assert.Equal(7997, Assert.Single(NotificationFormat.Split(new byte[5973], 1)).Length);
}
