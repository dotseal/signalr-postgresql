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

    // Every format the specification has, by its first byte. 0xC1 is the only code that is never used.
    public static TheoryData<byte> Formats => new()
    {
        0x00, 0x7F, 0x80, 0x90, 0xA0, 0xC0, 0xC2, 0xC3, 0xC4, 0xC5, 0xC6, 0xC7, 0xC8, 0xC9, 0xCA, 0xCB,
        0xCC, 0xCD, 0xCE, 0xCF, 0xD0, 0xD1, 0xD2, 0xD3, 0xD4, 0xD5, 0xD6, 0xD7, 0xD8, 0xD9, 0xDA, 0xDB,
        0xDC, 0xDD, 0xDE, 0xDF, 0xE0, 0xFF,
    };

    // A later version adds items at the end of an array, so skipping one must land exactly on the next.
    [Theory]
    [MemberData(nameof(Formats))]
    public void SkipLandsOnTheNextItem(byte code)
    {
        var data = Reference((ref MessagePackWriter w) =>
        {
            WriteFormat(ref w, code);
            w.Write(42);
        });
        Assert.Equal(code, data[0]);

        var reader = new MsgPackReader(data);
        reader.Skip();

        Assert.Equal(42, reader.ReadInt32());
        Assert.True(reader.End);
    }

    [Theory]
    [InlineData(new byte[] { 0xCE, 0x80, 0x00, 0x00, 0x00 })] // uint32, int.MaxValue + 1
    [InlineData(new byte[] { 0xCE, 0xFF, 0xFF, 0xFF, 0xFF })]
    [InlineData(new byte[] { 0xCF, 0, 0, 0, 0, 0, 0, 0, 1 })] // uint64
    public void RejectsIntegerThatIsNotAnInt32(byte[] data)
        => Assert.Throws<InvalidDataException>(() => { new MsgPackReader(data).ReadInt32(); });

    private static void WriteFormat(ref MessagePackWriter writer, byte code)
    {
        switch (code)
        {
            case <= 0x7F: writer.Write((int)code); break;
            case 0x80: writer.WriteMapHeader(0); break;
            case 0x90: writer.WriteArrayHeader(0); break;
            case 0xA0: writer.Write(""); break;
            case 0xC0: writer.WriteNil(); break;
            case 0xC2: writer.Write(false); break;
            case 0xC3: writer.Write(true); break;
            case 0xC4: writer.Write(new byte[1]); break;
            case 0xC5: writer.Write(new byte[256]); break;
            case 0xC6: writer.Write(new byte[65_536]); break;
            case 0xC7: WriteExtension(ref writer, 3); break;
            case 0xC8: WriteExtension(ref writer, 256); break;
            case 0xC9: WriteExtension(ref writer, 65_536); break;
            case 0xCA: writer.Write(1.5f); break;
            case 0xCB: writer.Write(1.5d); break;
            case 0xCC: writer.WriteUInt8(1); break;
            case 0xCD: writer.WriteUInt16(1); break;
            case 0xCE: writer.WriteUInt32(1); break;
            case 0xCF: writer.WriteUInt64(1); break;
            case 0xD0: writer.WriteInt8(1); break;
            case 0xD1: writer.WriteInt16(1); break;
            case 0xD2: writer.WriteInt32(1); break;
            case 0xD3: writer.WriteInt64(1); break;
            case 0xD4: WriteExtension(ref writer, 1); break;
            case 0xD5: WriteExtension(ref writer, 2); break;
            case 0xD6: WriteExtension(ref writer, 4); break;
            case 0xD7: WriteExtension(ref writer, 8); break;
            case 0xD8: WriteExtension(ref writer, 16); break;
            case 0xD9: writer.Write(new string('a', 32)); break;
            case 0xDA: writer.Write(new string('a', 256)); break;
            case 0xDB: writer.Write(new string('a', 65_536)); break;
            case 0xDC: WriteNils(ref writer, 16, map: false); break;
            case 0xDD: WriteNils(ref writer, 65_536, map: false); break;
            case 0xDE: WriteNils(ref writer, 16, map: true); break;
            case 0xDF: WriteNils(ref writer, 65_536, map: true); break;
            case >= 0xE0: writer.Write((int)(sbyte)code); break;
            default: throw new ArgumentOutOfRangeException(nameof(code));
        }
    }

    private static void WriteExtension(ref MessagePackWriter writer, int length)
        => writer.WriteExtensionFormat(new ExtensionResult(1, new byte[length]));

    private static void WriteNils(ref MessagePackWriter writer, int count, bool map)
    {
        if (map)
        {
            writer.WriteMapHeader(count);
        }
        else
        {
            writer.WriteArrayHeader(count);
        }

        for (var i = 0; i < (map ? count * 2 : count); i++)
        {
            writer.WriteNil();
        }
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
