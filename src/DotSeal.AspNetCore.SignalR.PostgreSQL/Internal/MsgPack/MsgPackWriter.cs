using System.Buffers;
using System.Buffers.Binary;
using System.Text;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal.MsgPack;

// The part of MessagePack the library uses, in the shortest encoding of each value: array, map, text, binary,
// integer and nil. https://github.com/msgpack/msgpack/blob/master/spec.md
internal ref struct MsgPackWriter(IBufferWriter<byte> output)
{
    private static readonly UTF8Encoding Utf8 = new(encoderShouldEmitUTF8Identifier: false);
    private readonly IBufferWriter<byte> _output = output;

    public void WriteNil() => WriteByte(0xc0);

    public void WriteArrayHeader(int count) => WriteHeader(count, fix: 0x90, fixMax: 15, code8: 0, code16: 0xdc, code32: 0xdd);

    public void WriteMapHeader(int count) => WriteHeader(count, fix: 0x80, fixMax: 15, code8: 0, code16: 0xde, code32: 0xdf);

    public void WriteBinHeader(int length) => WriteHeader(length, fix: 0, fixMax: -1, code8: 0xc4, code16: 0xc5, code32: 0xc6);

    public void WriteRaw(ReadOnlySpan<byte> value) => _output.Write(value);

    public void Write(ReadOnlySpan<byte> value)
    {
        WriteBinHeader(value.Length);
        _output.Write(value);
    }

    public void Write(string? value)
    {
        if (value is null)
        {
            WriteNil();
            return;
        }

        var length = Utf8.GetByteCount(value);
        WriteHeader(length, fix: 0xa0, fixMax: 31, code8: 0xd9, code16: 0xda, code32: 0xdb);
        var span = _output.GetSpan(Math.Max(length, 1));
        _output.Advance(Utf8.GetBytes(value, span));
    }

    public void Write(int value)
    {
        var span = _output.GetSpan(5);
        int size;
        if (value >= -32 && value <= 127)
        {
            span[0] = (byte)value;
            size = 1;
        }
        else if (value > 0 && value <= byte.MaxValue)
        {
            span[0] = 0xcc;
            span[1] = (byte)value;
            size = 2;
        }
        else if (value > 0 && value <= ushort.MaxValue)
        {
            span[0] = 0xcd;
            BinaryPrimitives.WriteUInt16BigEndian(span[1..], (ushort)value);
            size = 3;
        }
        else if (value > 0)
        {
            span[0] = 0xce;
            BinaryPrimitives.WriteUInt32BigEndian(span[1..], (uint)value);
            size = 5;
        }
        else if (value >= sbyte.MinValue)
        {
            span[0] = 0xd0;
            span[1] = (byte)value;
            size = 2;
        }
        else if (value >= short.MinValue)
        {
            span[0] = 0xd1;
            BinaryPrimitives.WriteInt16BigEndian(span[1..], (short)value);
            size = 3;
        }
        else
        {
            span[0] = 0xd2;
            BinaryPrimitives.WriteInt32BigEndian(span[1..], value);
            size = 5;
        }

        _output.Advance(size);
    }

    private void WriteByte(byte value)
    {
        _output.GetSpan(1)[0] = value;
        _output.Advance(1);
    }

    private void WriteHeader(int count, byte fix, int fixMax, byte code8, byte code16, byte code32)
    {
        var span = _output.GetSpan(5);
        int size;
        if (count <= fixMax)
        {
            span[0] = (byte)(fix | count);
            size = 1;
        }
        else if (code8 != 0 && count <= byte.MaxValue)
        {
            span[0] = code8;
            span[1] = (byte)count;
            size = 2;
        }
        else if (count <= ushort.MaxValue)
        {
            span[0] = code16;
            BinaryPrimitives.WriteUInt16BigEndian(span[1..], (ushort)count);
            size = 3;
        }
        else
        {
            span[0] = code32;
            BinaryPrimitives.WriteInt32BigEndian(span[1..], count);
            size = 5;
        }

        _output.Advance(size);
    }
}
