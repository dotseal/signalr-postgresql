using System.Buffers;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal.MsgPack;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

internal readonly record struct PostgresReceiptRequest(string ServerName, int Id);

internal readonly struct PostgresEnvelope(IReadOnlyList<string> channels, ReadOnlyMemory<byte> content, PostgresReceiptRequest? receipt = null,
    ReadOnlyMemory<byte> traceContext = default)
{
    public IReadOnlyList<string> Channels { get; } = channels;

    public ReadOnlyMemory<byte> Content { get; } = content;

    public PostgresReceiptRequest? Receipt { get; } = receipt;

    // The item as it travels, or empty. PostgresTraceContext writes and interprets it.
    public ReadOnlyMemory<byte> TraceContext { get; } = traceContext;

    public byte[] Write()
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new MsgPackWriter(output);
        writer.WriteArrayHeader(!TraceContext.IsEmpty ? 4 : Receipt is null ? 2 : 3);
        writer.WriteArrayHeader(Channels.Count);
        foreach (var channel in Channels)
        {
            writer.Write(channel);
        }

        writer.Write(Content.Span);
        if (Receipt is { } request)
        {
            writer.WriteArrayHeader(2);
            writer.Write(request.ServerName);
            writer.Write(request.Id);
        }
        else if (!TraceContext.IsEmpty)
        {
            writer.WriteNil();
        }

        writer.WriteRaw(TraceContext.Span);
        return output.WrittenSpan.ToArray();
    }

    public static PostgresEnvelope Read(ReadOnlyMemory<byte> data)
    {
        var reader = new MsgPackReader(data);
        var items = ReadArrayOfAtLeast(ref reader, 2, "envelope");

        var channels = new string[reader.ReadArrayHeader()];
        for (var i = 0; i < channels.Length; i++)
        {
            channels[i] = reader.ReadString() ?? throw new InvalidDataException("A channel name is nil.");
        }

        var content = reader.ReadBytes();

        // Later versions add items at the end: they can be missing or nil, and unknown ones are skipped.
        PostgresReceiptRequest? receipt = null;
        if (items > 2 && !reader.TryReadNil())
        {
            var fields = ReadArrayOfAtLeast(ref reader, 2, "receipt request");
            var serverName = reader.ReadString() ?? throw new InvalidDataException("The server name is nil.");
            receipt = new PostgresReceiptRequest(serverName, reader.ReadInt32());
            Skip(ref reader, fields - 2);
        }

        // Not interpreted here: whatever it has inside, the message is good.
        var traceContext = items > 3 ? reader.ReadItem() : default;
        Skip(ref reader, items - 4);
        return new PostgresEnvelope(channels, content, receipt, traceContext);
    }

    public static byte[] WriteCheck(string serverName, ChannelMode mode)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new MsgPackWriter(output);
        writer.WriteArrayHeader(2);
        writer.Write(serverName);
        writer.Write((int)mode);
        return output.WrittenSpan.ToArray();
    }

    // The mode comes back as a number: a value this version doesn't know is still a different mode.
    public static (string ServerName, int Mode) ReadCheck(ReadOnlyMemory<byte> data)
    {
        var reader = new MsgPackReader(data);
        var items = ReadArrayOfAtLeast(ref reader, 2, "check");
        var serverName = reader.ReadString();
        if (!PostgresChannels.IsValidServerName(serverName))
        {
            throw new InvalidDataException("Invalid server name.");
        }

        var mode = reader.ReadInt32();
        Skip(ref reader, items - 2);
        return (serverName!, mode);
    }

    private static int ReadArrayOfAtLeast(ref MsgPackReader reader, int minimum, string name)
    {
        var items = reader.ReadArrayHeader();
        if (items < minimum)
        {
            throw new InvalidDataException($"Insufficient items in {name} array.");
        }

        return items;
    }

    private static void Skip(ref MsgPackReader reader, int count)
    {
        for (var i = 0; i < count; i++)
        {
            reader.Skip();
        }
    }
}
