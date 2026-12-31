using System.Buffers.Binary;
using System.Text;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal.MsgPack;

// Reads data that isn't trusted: every declared length is checked against what is left before it is used,
// and every failure is an InvalidDataException.
internal ref struct MsgPackReader(ReadOnlyMemory<byte> data)
{
    private static readonly UTF8Encoding Utf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    private readonly ReadOnlyMemory<byte> _data = data;
    private int _position;

    public readonly bool End => _position == _data.Length;

    public bool TryReadNil()
    {
        if (Peek() != 0xc0)
        {
            return false;
        }

        _position++;
        return true;
    }

    public int ReadArrayHeader() => ReadLength(fix: 0x90, fixMask: 0x0f, code8: 0, code16: 0xdc, code32: 0xdd, "array", minimumItemSize: 1);

    public int ReadMapHeader() => ReadLength(fix: 0x80, fixMask: 0x0f, code8: 0, code16: 0xde, code32: 0xdf, "map", minimumItemSize: 2);

    public ReadOnlyMemory<byte> ReadBytes()
    {
        if (TryReadNil())
        {
            return ReadOnlyMemory<byte>.Empty;
        }

        return Take(ReadLength(fix: 0, fixMask: 0, code8: 0xc4, code16: 0xc5, code32: 0xc6, "bin", minimumItemSize: 1));
    }

    public string? ReadString()
    {
        if (TryReadNil())
        {
            return null;
        }

        var bytes = Take(ReadStringLength()).Span;
        try
        {
            return Utf8.GetString(bytes);
        }
        catch (DecoderFallbackException ex)
        {
            throw new InvalidDataException("Invalid UTF-8.", ex);
        }
    }

    public int ReadInt32()
    {
        var code = Peek();
        _position++;
        if (code <= 0x7f || code >= 0xe0)
        {
            return (sbyte)code;
        }

        switch (code)
        {
            case 0xcc:
                return Take(1).Span[0];
            case 0xcd:
                return BinaryPrimitives.ReadUInt16BigEndian(Take(2).Span);
            case 0xce when BinaryPrimitives.ReadUInt32BigEndian(Take(4).Span) is <= int.MaxValue and var value:
                return (int)value;
            case 0xd0:
                return (sbyte)Take(1).Span[0];
            case 0xd1:
                return BinaryPrimitives.ReadInt16BigEndian(Take(2).Span);
            case 0xd2:
                return BinaryPrimitives.ReadInt32BigEndian(Take(4).Span);
            default:
                throw new InvalidDataException("Expected int32.");
        }
    }

    public byte ReadByte()
    {
        var value = ReadInt32();
        if (value is < byte.MinValue or > byte.MaxValue)
        {
            throw new InvalidDataException("Expected a byte.");
        }

        return (byte)value;
    }

    // A whole item as it was written, for whoever interprets it later.
    public ReadOnlyMemory<byte> ReadItem()
    {
        var start = _position;
        Skip();
        return _data[start.._position];
    }

    // Skips a whole unknown item without recursion, by counting the values that are still missing.
    public void Skip()
    {
        for (long pending = 1; pending > 0; pending--)
        {
            var code = Peek();
            if (code is >= 0x90 and <= 0x9f or 0xdc or 0xdd)
            {
                pending += ReadArrayHeader();
            }
            else if (code is >= 0x80 and <= 0x8f or 0xde or 0xdf)
            {
                pending += 2L * ReadMapHeader();
            }
            else if (code is >= 0xa0 and <= 0xbf or 0xd9 or 0xda or 0xdb)
            {
                Take(ReadStringLength());
            }
            else if (code is 0xc4 or 0xc5 or 0xc6)
            {
                ReadBytes();
            }
            else
            {
                _position++;
                SkipScalar(code);
            }
        }
    }

    private void SkipScalar(byte code)
    {
        var length = code switch
        {
            <= 0x7f or >= 0xe0 or 0xc0 or 0xc2 or 0xc3 => 0,
            0xcc or 0xd0 => 1,
            0xcd or 0xd1 or 0xd4 => 2,
            0xd5 => 3,
            0xca or 0xce or 0xd2 => 4,
            0xd6 => 5,
            0xcb or 0xcf or 0xd3 => 8,
            0xd7 => 9,
            0xd8 => 17,
            // ext8, ext16 and ext32: the declared length plus one byte for the type.
            0xc7 => Take(1).Span[0] + 1,
            0xc8 => BinaryPrimitives.ReadUInt16BigEndian(Take(2).Span) + 1,
            0xc9 when BinaryPrimitives.ReadInt32BigEndian(Take(4).Span) is >= 0 and < int.MaxValue and var declared => declared + 1,
            _ => throw new InvalidDataException("Invalid MessagePack code."),
        };
        Take(length);
    }

    private readonly byte Peek()
        => _position < _data.Length ? _data.Span[_position] : throw new InvalidDataException("Unexpected end of data.");

    private ReadOnlyMemory<byte> Take(int length)
    {
        if (length > _data.Length - _position)
        {
            throw new InvalidDataException("Unexpected end of data.");
        }

        var slice = _data.Slice(_position, length);
        _position += length;
        return slice;
    }

    private int ReadStringLength()
        => ReadLength(fix: 0xa0, fixMask: 0x1f, code8: 0xd9, code16: 0xda, code32: 0xdb, "str", minimumItemSize: 1);

    // No length larger than what is left gets past this, so a caller can safely allocate by it.
    private int ReadLength(byte fix, byte fixMask, byte code8, byte code16, byte code32, string kind, int minimumItemSize)
    {
        var code = Peek();
        _position++;
        long length;
        if (fixMask != 0 && (code & ~fixMask) == fix)
        {
            length = code & fixMask;
        }
        else if (code8 != 0 && code == code8)
        {
            length = Take(1).Span[0];
        }
        else if (code == code16)
        {
            length = BinaryPrimitives.ReadUInt16BigEndian(Take(2).Span);
        }
        else if (code == code32)
        {
            length = BinaryPrimitives.ReadUInt32BigEndian(Take(4).Span);
        }
        else
        {
            throw new InvalidDataException($"Expected {kind}.");
        }

        if (length * minimumItemSize > _data.Length - _position)
        {
            throw new InvalidDataException($"Declared {kind} is longer than the data.");
        }

        return (int)length;
    }
}
