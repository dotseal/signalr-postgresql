using Microsoft.Extensions.Logging;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public class NotificationReassemblerTests
{
    private const int MessageDiscarded = 16;
    private const int UnknownFormatVersion = 17;

    private readonly RecordingLogger _logger = new();
    private readonly NotificationReassembler _reassembler;

    public NotificationReassemblerTests() => _reassembler = new NotificationReassembler(_logger);

    [Theory]
    [InlineData(1)]
    [InlineData(5973)]
    [InlineData(5974)]
    [InlineData(17_920)]
    [InlineData(1_048_576)]
    public void RoundTrip(int length)
    {
        var message = Bytes(length);
        var parts = NotificationFormat.Split(message, 7);

        foreach (var part in parts.Take(parts.Count - 1))
        {
            Assert.Null(_reassembler.Add(part));
        }

        Assert.Equal(message, _reassembler.Add(parts[^1]));
        Assert.Empty(_logger.Entries);
    }

    [Theory]
    [InlineData("")]
    [InlineData("1")]
    [InlineData("10000000000000001000000000000000")] // one character short of a header
    [InlineData("100000000000000010000000g00000001AA==")] // the index isn't hexadecimal
    [InlineData("10000000000000001000000000000000gAA==")] // the total isn't hexadecimal
    [InlineData("10000000000000001 000000000000001AA==")] // the index has a space
    [InlineData("100000000000000010000000000000000AA==")] // no parts
    [InlineData("100000000000000010000000100000001AA==")] // index past the total
    [InlineData("100000000000000010000000000000001A===")] // invalid base64
    [InlineData("100000000000000010000000000000001****")] // invalid base64
    public void DiscardsInvalidText(string payload)
    {
        Assert.Null(_reassembler.Add(payload));

        AssertSingleWarning(MessageDiscarded);
        AssertNextMessageArrives();
    }

    [Fact]
    public void DiscardsAnUnknownVersionAndLogsItOncePerMessage()
    {
        Assert.Null(_reassembler.Add("200000000000000010000000000000002AA=="));
        Assert.Null(_reassembler.Add("200000000000000010000000100000002AA=="));

        AssertSingleWarning(UnknownFormatVersion);
        Assert.Contains("'2'", _logger.Entries[0].Message);
        AssertNextMessageArrives();
    }

    [Fact]
    public void DiscardsAMessageThatDoesNotStartAtPartZero()
    {
        var parts = NotificationFormat.Split(Bytes(12_000), 7);

        Assert.Null(_reassembler.Add(parts[1]));
        Assert.Null(_reassembler.Add(parts[2]));

        AssertSingleWarning(MessageDiscarded);
        AssertNextMessageArrives();
    }

    [Fact]
    public void DiscardsAMessageThatSkipsAPart()
    {
        var parts = NotificationFormat.Split(Bytes(20_000), 7);

        Assert.Null(_reassembler.Add(parts[0]));
        Assert.Null(_reassembler.Add(parts[2]));
        Assert.Null(_reassembler.Add(parts[3]));

        AssertSingleWarning(MessageDiscarded);
        AssertNextMessageArrives();
    }

    [Fact]
    public void DiscardsAMessageWhoseTotalChanges()
    {
        var parts = NotificationFormat.Split(Bytes(12_000), 7);

        Assert.Null(_reassembler.Add(parts[0]));
        Assert.Null(_reassembler.Add(string.Concat(parts[1].AsSpan(0, 25), "00000004", parts[1].AsSpan(33))));
        Assert.Null(_reassembler.Add(parts[2]));

        AssertSingleWarning(MessageDiscarded);
        AssertNextMessageArrives();
    }

    [Fact]
    public void DiscardsBothWhenTheIdChangesInTheMiddle()
    {
        var first = NotificationFormat.Split(Bytes(12_000), 7);
        var second = NotificationFormat.Split(Bytes(12_000), 8);

        Assert.Null(_reassembler.Add(first[0]));
        Assert.Null(_reassembler.Add(second[1]));
        Assert.Null(_reassembler.Add(second[2]));

        Assert.Equal(2, _logger.Entries.Count);
        Assert.All(_logger.Entries, entry => Assert.Equal(MessageDiscarded, entry.Id));
        AssertNextMessageArrives();
    }

    [Fact]
    public void ANewMessageReplacesTheOneThatWasOpen()
    {
        var first = NotificationFormat.Split(Bytes(12_000), 7);
        var message = Bytes(6_000);
        var second = NotificationFormat.Split(message, 8);

        Assert.Null(_reassembler.Add(first[0]));
        Assert.Null(_reassembler.Add(second[0]));
        Assert.Equal(message, _reassembler.Add(second[1]));

        AssertSingleWarning(MessageDiscarded);
    }

    [Fact]
    public void InvalidBase64InALaterPartDiscardsTheMessageOnce()
    {
        var parts = NotificationFormat.Split(Bytes(12_000), 7);

        Assert.Null(_reassembler.Add(parts[0]));
        Assert.Null(_reassembler.Add(string.Concat(parts[1].AsSpan(0, 33), "****")));
        Assert.Null(_reassembler.Add(parts[2]));

        AssertSingleWarning(MessageDiscarded);
        AssertNextMessageArrives();
    }

    [Fact]
    public void ResetForgetsTheOpenMessage()
    {
        var parts = NotificationFormat.Split(Bytes(6_000), 7);
        Assert.Null(_reassembler.Add(parts[0]));

        _reassembler.Reset();

        Assert.Null(_reassembler.Add(parts[1]));
        AssertSingleWarning(MessageDiscarded);
        AssertNextMessageArrives();
    }

    [Fact]
    public void DoesNotAllocateByTheDeclaredTotal()
    {
        var before = GC.GetAllocatedBytesForCurrentThread();

        Assert.Null(_reassembler.Add("10000000000000001000000007fffffffAA=="));

        Assert.True(GC.GetAllocatedBytesForCurrentThread() - before < 64 * 1024);
    }

    private static byte[] Bytes(int length)
    {
        var bytes = new byte[length];
        new Random(length).NextBytes(bytes);
        return bytes;
    }

    private void AssertSingleWarning(int eventId)
    {
        var entry = Assert.Single(_logger.Entries);
        Assert.Equal(eventId, entry.Id);
        Assert.Equal(LogLevel.Warning, entry.Level);
    }

    private void AssertNextMessageArrives()
    {
        var logged = _logger.Entries.Count;
        var message = Bytes(7_000);
        var parts = NotificationFormat.Split(message, 99);

        Assert.Null(_reassembler.Add(parts[0]));
        Assert.Equal(message, _reassembler.Add(parts[1]));
        Assert.Equal(logged, _logger.Entries.Count);
    }
}
