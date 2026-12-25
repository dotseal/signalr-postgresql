using System.Buffers;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal.MsgPack;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public class MsgPackHostileInputTests
{
    [Fact]
    public void RandomInputThrowsOnlyInvalidData()
    {
        var random = new Random(20261224);
        var refused = 0;
        for (var i = 0; i < 100_000; i++)
        {
            var data = new byte[random.Next(0, 48)];
            random.NextBytes(data);
            refused += ReadEveryWay(data);
        }

        Assert.True(refused > 100_000, $"Only {refused} reads were refused.");
    }

    [Fact]
    public void TruncatedMessageThrowsOnlyInvalidData()
    {
        var message = ValidMessage();

        for (var length = 0; length < message.Length; length++)
        {
            var truncated = message.AsMemory(0, length);
            Assert.Throws<InvalidDataException>(() => { new MsgPackReader(truncated).Skip(); });
            ReadEveryWay(truncated);
        }

        var complete = new MsgPackReader(message);
        complete.Skip();
        Assert.True(complete.End);
    }

    [Theory]
    [InlineData(new byte[] { 0xDD, 0x7F, 0xFF, 0xFF, 0xFF })] // array32
    [InlineData(new byte[] { 0xDD, 0xFF, 0xFF, 0xFF, 0xFF })]
    [InlineData(new byte[] { 0xDC, 0xFF, 0xFF, 0x00 })] // array16
    [InlineData(new byte[] { 0x92, 0x00 })] // fixarray
    public void RejectsArrayLongerThanTheData(byte[] data)
        => Assert.Throws<InvalidDataException>(() => { new MsgPackReader(data).ReadArrayHeader(); });

    [Theory]
    [InlineData(new byte[] { 0xDF, 0x7F, 0xFF, 0xFF, 0xFF })]
    [InlineData(new byte[] { 0x81, 0x00 })]
    public void RejectsMapLongerThanTheData(byte[] data)
        => Assert.Throws<InvalidDataException>(() => { new MsgPackReader(data).ReadMapHeader(); });

    [Theory]
    [InlineData(new byte[] { 0xC6, 0x7F, 0xFF, 0xFF, 0xFF })]
    [InlineData(new byte[] { 0xC4, 0x02, 0x00 })]
    public void RejectsBinaryLongerThanTheData(byte[] data)
        => Assert.Throws<InvalidDataException>(() => { new MsgPackReader(data).ReadBytes(); });

    [Theory]
    [InlineData(new byte[] { 0xDB, 0x7F, 0xFF, 0xFF, 0xFF })]
    [InlineData(new byte[] { 0xA2, 0x61 })]
    public void RejectsTextLongerThanTheData(byte[] data)
        => Assert.Throws<InvalidDataException>(() => { new MsgPackReader(data).ReadString(); });

    [Theory]
    [InlineData(new byte[] { 0xA1, 0xFF })]
    [InlineData(new byte[] { 0xA2, 0xC3, 0x28 })]
    [InlineData(new byte[] { 0xA3, 0xED, 0xA0, 0x80 })] // a lone surrogate
    public void RejectsInvalidUtf8(byte[] data)
        => Assert.Throws<InvalidDataException>(() => { new MsgPackReader(data).ReadString(); });

    [Fact]
    public void SkipCrossesDeeplyNestedArraysWithoutOverflowingTheStack()
    {
        var data = new byte[100_001];
        data.AsSpan(0, 100_000).Fill(0x91);
        data[100_000] = 0xC0;

        var reader = new MsgPackReader(data);
        reader.Skip();

        Assert.True(reader.End);
    }

    [Theory]
    [InlineData(new byte[] { 0xD4, 0x01, 0x00 })] // fixext1
    [InlineData(new byte[] { 0xC7, 0x02, 0x01, 0x00, 0x00 })] // ext8
    [InlineData(new byte[] { 0xCB, 0, 0, 0, 0, 0, 0, 0, 0 })] // float64
    [InlineData(new byte[] { 0x82, 0xA1, 0x61, 0x01, 0xA1, 0x62, 0x92, 0xC2, 0xC3 })] // map
    public void SkipPassesOverAWholeUnknownItem(byte[] data)
    {
        var reader = new MsgPackReader(data);

        reader.Skip();

        Assert.True(reader.End);
    }

    [Theory]
    [InlineData(new byte[] { 0xC1 })]
    [InlineData(new byte[] { 0xC9, 0xFF, 0xFF, 0xFF, 0xFF, 0x00 })]
    public void SkipRejectsInvalidCodes(byte[] data)
        => Assert.Throws<InvalidDataException>(() => { new MsgPackReader(data).Skip(); });

    private static byte[] ValidMessage()
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new MsgPackWriter(output);
        writer.WriteArrayHeader(6);
        writer.Write("group:sala");
        writer.Write(new byte[300].AsSpan());
        writer.WriteMapHeader(1);
        writer.Write("json");
        writer.Write(-40_000);
        writer.Write(70_000);
        writer.WriteNil();
        writer.Write(new string('x', 40));
        return output.WrittenSpan.ToArray();
    }

    // Runs every read over the same input and counts the refusals; any other exception fails the test.
    private static int ReadEveryWay(ReadOnlyMemory<byte> data)
    {
        var refused = 0;
        for (var operation = 0; operation < 8; operation++)
        {
            var reader = new MsgPackReader(data);
            try
            {
                switch (operation)
                {
                    case 0: reader.TryReadNil(); break;
                    case 1: reader.ReadArrayHeader(); break;
                    case 2: reader.ReadMapHeader(); break;
                    case 3: reader.ReadBytes(); break;
                    case 4: reader.ReadString(); break;
                    case 5: reader.ReadInt32(); break;
                    case 6: reader.ReadByte(); break;
                    default: reader.Skip(); break;
                }
            }
            catch (InvalidDataException)
            {
                refused++;
            }
        }

        return refused;
    }
}
