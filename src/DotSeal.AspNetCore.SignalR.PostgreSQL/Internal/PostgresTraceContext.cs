using System.Buffers;
using System.Diagnostics;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal.MsgPack;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// The fourth item of the envelope: [traceparent] or [traceparent, tracestate], in the W3C format. Written without the
// DistributedContextPropagator of the application, which can send the context of its own caller instead, and never with
// the baggage, which can have personal data.
internal static class PostgresTraceContext
{
    public const int MaxStateLength = 512;

    // Empty when there is nothing to write: the envelope is then the same as in version 0.1.
    public static ReadOnlyMemory<byte> Write(Activity? activity)
    {
        if (activity is not { Recorded: true, IdFormat: ActivityIdFormat.W3C, Id: { } parent })
        {
            return default;
        }

        var state = activity.TraceStateString is { Length: > 0 and <= MaxStateLength } value ? value : null;
        var output = new ArrayBufferWriter<byte>();
        var writer = new MsgPackWriter(output);
        writer.WriteArrayHeader(state is null ? 1 : 2);
        writer.Write(parent);
        if (state is not null)
        {
            writer.Write(state);
        }

        return output.WrittenMemory;
    }

    // Anyone connected to the database can write this item, so anything unexpected means no context.
    public static ActivityContext? Read(ReadOnlyMemory<byte> item)
    {
        if (item.IsEmpty)
        {
            return null;
        }

        try
        {
            var reader = new MsgPackReader(item);
            var fields = reader.TryReadNil() ? 0 : reader.ReadArrayHeader();
            var parent = fields > 0 ? reader.ReadString() : null;
            var state = fields > 1 ? reader.ReadString() : null;
            return ActivityContext.TryParse(parent, state is { Length: > MaxStateLength } ? null : state, isRemote: true, out var context) ? context : null;
        }
        catch (InvalidDataException)
        {
            return null;
        }
    }
}
