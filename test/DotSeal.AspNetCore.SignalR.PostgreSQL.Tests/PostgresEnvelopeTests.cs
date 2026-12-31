using System.Text;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public class PostgresEnvelopeTests
{
    private const string Server = "0123456789abcdef0123456789abcdef";

    private static readonly byte[] ToAll = [0x92, 0x91, 0xA3, 0x61, 0x6C, 0x6C, 0xC4, 0x02, 0x01, 0x02];

    private static readonly byte[] ServerText = [0xD9, 0x20, .. Encoding.ASCII.GetBytes(Server)];

    private static readonly byte[] ToAllWithReceipt = [0x93, .. ToAll[1..], 0x92, .. ServerText, 0x2A];

    private static readonly byte[] TraceContext = [0x91, 0xA1, 0x74];

    private static readonly byte[] DedicatedCheck = [0x92, .. ServerText, 0x00];

    [Fact]
    public void WritesAnEnvelopeWithoutReceipt()
        => Assert.Equal(ToAll, new PostgresEnvelope(["all"], new byte[] { 1, 2 }).Write());

    [Fact]
    public void WritesAnEnvelopeWithReceipt()
        => Assert.Equal(ToAllWithReceipt, new PostgresEnvelope(["all"], new byte[] { 1, 2 }, new(Server, 42)).Write());

    [Fact]
    public void ReadsChannelsAndContent()
    {
        var envelope = PostgresEnvelope.Read(ToAll);

        Assert.Equal(["all"], envelope.Channels);
        Assert.Equal([1, 2], envelope.Content.ToArray());
        Assert.Null(envelope.Receipt);
    }

    [Fact]
    public void ReadsReceipt()
        => Assert.Equal(new PostgresReceiptRequest(Server, 42), PostgresEnvelope.Read(ToAllWithReceipt).Receipt);

    [Fact]
    public void NilReceiptMeansNoReceipt()
    {
        byte[] data = [0x93, .. ToAll[1..], 0xC0];

        var envelope = PostgresEnvelope.Read(data);

        Assert.Equal(["all"], envelope.Channels);
        Assert.Null(envelope.Receipt);
    }

    [Theory]
    [InlineData(new byte[] { 0x01 })]
    [InlineData(new byte[] { 0xA1, 0x61 })]
    [InlineData(new byte[] { 0x80 })]
    [InlineData(new byte[] { 0x91, 0x2A })] // a receipt with a single item
    public void RejectsAnotherTypeAsReceipt(byte[] receipt)
    {
        byte[] data = [0x93, .. ToAll[1..], .. receipt];

        Assert.Throws<InvalidDataException>(() => PostgresEnvelope.Read(data));
    }

    [Fact]
    public void IgnoresUnknownItemsAfterTheReceipt()
    {
        byte[] data = [0x95, .. ToAll[1..], 0xC0, 0x92, 0xA1, 0x78, 0x2A, 0xC3];

        Assert.Equal(["all"], PostgresEnvelope.Read(data).Channels);
    }

    [Fact]
    public void IgnoresUnknownItemsInTheReceiptRequest()
    {
        byte[] data = [0x93, .. ToAll[1..], 0x93, .. ServerText, 0x2A, 0xC3];

        Assert.Equal(new PostgresReceiptRequest(Server, 42), PostgresEnvelope.Read(data).Receipt);
    }

    // Without a receipt its place is nil, and version 0.1 reads the message as before.
    [Fact]
    public void WritesTheTraceContextAsTheFourthItem()
    {
        byte[] withoutReceipt = [0x94, .. ToAll[1..], 0xC0, .. TraceContext];
        byte[] withReceipt = [0x94, .. ToAllWithReceipt[1..], .. TraceContext];

        Assert.Equal(withoutReceipt, new PostgresEnvelope(["all"], new byte[] { 1, 2 }, traceContext: TraceContext).Write());
        Assert.Equal(withReceipt, new PostgresEnvelope(["all"], new byte[] { 1, 2 }, new(Server, 42), TraceContext).Write());
    }

    [Fact]
    public void ReadsTheTraceContextWithoutInterpretingIt()
    {
        byte[] data = [0x95, .. ToAllWithReceipt[1..], .. TraceContext, 0xC3];

        var envelope = PostgresEnvelope.Read(data);

        Assert.Equal(new PostgresReceiptRequest(Server, 42), envelope.Receipt);
        Assert.Equal(TraceContext, envelope.TraceContext.ToArray());
        Assert.True(PostgresEnvelope.Read(ToAll).TraceContext.IsEmpty);
        Assert.True(PostgresEnvelope.Read(ToAllWithReceipt).TraceContext.IsEmpty);
    }

    [Theory]
    [InlineData(new byte[] { 0x91, 0x90 })] // a single item
    [InlineData(new byte[] { 0x92, 0x91, 0xC0, 0xC4, 0x00 })] // a nil channel
    [InlineData(new byte[] { 0x2A })]
    [InlineData(new byte[] { })]
    public void RejectsMalformedEnvelope(byte[] data)
        => Assert.Throws<InvalidDataException>(() => PostgresEnvelope.Read(data));

    [Fact]
    public void RejectsEveryTruncation()
    {
        for (var length = 0; length < ToAllWithReceipt.Length; length++)
        {
            var truncated = ToAllWithReceipt.AsMemory(0, length);

            Assert.Throws<InvalidDataException>(() => PostgresEnvelope.Read(truncated));
        }
    }

    [Fact]
    public void WritesCheck()
    {
        Assert.Equal(DedicatedCheck, PostgresEnvelope.WriteCheck(Server, ChannelMode.Dedicated));
        Assert.Equal([.. DedicatedCheck[..^1], 0x01], PostgresEnvelope.WriteCheck(Server, ChannelMode.Shared));
    }

    [Fact]
    public void ReadsCheck()
        => Assert.Equal((Server, 0), PostgresEnvelope.ReadCheck(DedicatedCheck));

    [Fact]
    public void ReadsCheckWithUnknownModeAndUnknownItems()
    {
        byte[] data = [0x93, .. ServerText, 0x07, 0xC3];

        Assert.Equal((Server, 7), PostgresEnvelope.ReadCheck(data));
    }

    [Fact]
    public void RejectsCheckWithoutMode()
    {
        byte[] data = [0x91, .. ServerText];

        Assert.Throws<InvalidDataException>(() => PostgresEnvelope.ReadCheck(data));
    }

    [Theory]
    [InlineData(new byte[] { 0x90 })]
    [InlineData(new byte[] { 0x92, 0xC0, 0x00 })] // nil server name
    [InlineData(new byte[] { 0x92, 0xA3, 0x61, 0x62, 0x63, 0x00 })] // not 32 hexadecimal digits
    public void RejectsCheckWithInvalidServerName(byte[] data)
        => Assert.Throws<InvalidDataException>(() => PostgresEnvelope.ReadCheck(data));
}
