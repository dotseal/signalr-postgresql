using System.Buffers;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal.MsgPack;
using MessagePack;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// The MessagePack package is the reference implementation: it is only used here, never by the library.
public class MsgPackTests
{
    public static TheoryData<int> Lengths => new() { 0, 31, 32, 255, 256, 65_535, 65_536 };

    public static TheoryData<int> Counts => new() { 0, 15, 16, 65_535, 65_536 };

    public static TheoryData<int> Integers => new()
    {
        0, 1, 127, 128, 255, 256, 65_535, 65_536, int.MaxValue,
        -1, -32, -33, -128, -129, -32_768, -32_769, int.MinValue,
    };

    [Theory]
    [MemberData(nameof(Lengths))]
    public void Text(int length)
    {
        var value = new string('a', length);
        var expected = Reference((ref MessagePackWriter w) => w.Write(value));

        var output = new ArrayBufferWriter<byte>();
        new MsgPackWriter(output).Write(value);

        Assert.Equal(expected, output.WrittenSpan.ToArray());
        var reader = new MsgPackReader(expected);
        Assert.Equal(value, reader.ReadString());
        Assert.True(reader.End);
    }

    [Fact]
    public void NonAsciiText()
    {
        var expected = Reference((ref MessagePackWriter w) => w.Write("joão ✓ 𝄞"));

        var output = new ArrayBufferWriter<byte>();
        new MsgPackWriter(output).Write("joão ✓ 𝄞");

        Assert.Equal(expected, output.WrittenSpan.ToArray());
        Assert.Equal("joão ✓ 𝄞", new MsgPackReader(expected).ReadString());
    }

    [Fact]
    public void NullTextIsNil()
    {
        var output = new ArrayBufferWriter<byte>();
        new MsgPackWriter(output).Write((string?)null);

        Assert.Equal(new byte[] { 0xC0 }, output.WrittenSpan.ToArray());
        Assert.Null(new MsgPackReader(new byte[] { 0xC0 }).ReadString());
    }

    [Theory]
    [MemberData(nameof(Lengths))]
    public void Binary(int length)
    {
        var value = new byte[length];
        new Random(length).NextBytes(value);
        var expected = Reference((ref MessagePackWriter w) => w.Write(value));

        var output = new ArrayBufferWriter<byte>();
        new MsgPackWriter(output).Write(value.AsSpan());

        Assert.Equal(expected, output.WrittenSpan.ToArray());
        var reader = new MsgPackReader(expected);
        Assert.Equal(value, reader.ReadBytes().ToArray());
        Assert.True(reader.End);
    }

    [Theory]
    [MemberData(nameof(Lengths))]
    public void BinaryHeaderThenRawBytes(int length)
    {
        var value = new byte[length];
        var expected = Reference((ref MessagePackWriter w) => w.Write(value));

        var output = new ArrayBufferWriter<byte>();
        var writer = new MsgPackWriter(output);
        writer.WriteBinHeader(length);
        writer.WriteRaw(value);

        Assert.Equal(expected, output.WrittenSpan.ToArray());
    }

    [Theory]
    [MemberData(nameof(Counts))]
    public void Arrays(int count)
    {
        var expected = Reference((ref MessagePackWriter w) =>
        {
            w.WriteArrayHeader(count);
            for (var i = 0; i < count; i++)
            {
                w.WriteNil();
            }
        });

        var output = new ArrayBufferWriter<byte>();
        var writer = new MsgPackWriter(output);
        writer.WriteArrayHeader(count);
        for (var i = 0; i < count; i++)
        {
            writer.WriteNil();
        }

        Assert.Equal(expected, output.WrittenSpan.ToArray());
        var reader = new MsgPackReader(expected);
        Assert.Equal(count, reader.ReadArrayHeader());
        for (var i = 0; i < count; i++)
        {
            Assert.True(reader.TryReadNil());
        }

        Assert.True(reader.End);
    }

    [Theory]
    [MemberData(nameof(Counts))]
    public void Maps(int count)
    {
        var expected = Reference((ref MessagePackWriter w) =>
        {
            w.WriteMapHeader(count);
            for (var i = 0; i < count * 2; i++)
            {
                w.WriteNil();
            }
        });

        var output = new ArrayBufferWriter<byte>();
        var writer = new MsgPackWriter(output);
        writer.WriteMapHeader(count);
        for (var i = 0; i < count * 2; i++)
        {
            writer.WriteNil();
        }

        Assert.Equal(expected, output.WrittenSpan.ToArray());
        Assert.Equal(count, new MsgPackReader(expected).ReadMapHeader());
    }

    [Theory]
    [MemberData(nameof(Integers))]
    public void Integer(int value)
    {
        var expected = Reference((ref MessagePackWriter w) => w.Write(value));

        var output = new ArrayBufferWriter<byte>();
        new MsgPackWriter(output).Write(value);

        Assert.Equal(expected, output.WrittenSpan.ToArray());
        var reader = new MsgPackReader(expected);
        Assert.Equal(value, reader.ReadInt32());
        Assert.True(reader.End);
    }

    [Theory]
    [InlineData(0, new byte[] { 0x00 })]
    [InlineData(127, new byte[] { 0x7F })]
    [InlineData(128, new byte[] { 0xCC, 0x80 })]
    [InlineData(255, new byte[] { 0xCC, 0xFF })]
    public void ReadsByte(int expected, byte[] data)
        => Assert.Equal((byte)expected, new MsgPackReader(data).ReadByte());

    [Theory]
    [InlineData(new byte[] { 0xCD, 0x01, 0x00 })]
    [InlineData(new byte[] { 0xFF })]
    public void RejectsByteOutOfRange(byte[] data)
        => Assert.Throws<InvalidDataException>(() => { new MsgPackReader(data).ReadByte(); });

    [Fact]
    public void NilBinaryReadsAsEmpty()
    {
        var reader = new MsgPackReader(new byte[] { 0xC0 });

        Assert.True(reader.ReadBytes().IsEmpty);
        Assert.True(reader.End);
    }

    private delegate void Write(ref MessagePackWriter writer);

    private static byte[] Reference(Write write)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new MessagePackWriter(output);
        write(ref writer);
        writer.Flush();
        return output.WrittenSpan.ToArray();
    }
}
