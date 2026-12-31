using System.Buffers;
using System.Globalization;
using Microsoft.Extensions.Logging;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Joins the parts of one message at a time: the publisher's transaction keeps them together in the
// notification queue. Anyone connected to the database can send text here, so nothing is trusted, and memory
// grows only with the data that arrives, never with a declared count.
internal sealed class NotificationReassembler(ILogger logger, PostgresReceiveTracker? receives = null)
{
    private readonly ILogger _logger = logger;
    private readonly PostgresReceiveTracker? _receives = receives;

    private ArrayBufferWriter<byte>? _message;
    private string? _id;
    private uint _total;
    private uint _next;

    // Keeps a discarded message from being logged again for each of its remaining parts.
    private string? _discardedId;

    public byte[]? Add(string payload)
    {
        if (payload.Length == 0 || payload[0] != NotificationFormat.Version)
        {
            DiscardUnknownVersion(payload);
            return null;
        }

        if (payload.Length < NotificationFormat.HeaderLength)
        {
            _receives?.Fail(id: null, PostgresTelemetry.InvalidMessage);
            PostgresLog.MessageDiscarded(_logger, "the text is shorter than the header");
            return null;
        }

        var id = payload.Substring(1, NotificationFormat.IdLength);
        if (!TryReadCount(payload, NotificationFormat.IndexOffset, out var index)
            || !TryReadCount(payload, NotificationFormat.TotalOffset, out var total)
            || index >= total)
        {
            _receives?.Fail(id: null, PostgresTelemetry.InvalidMessage);
            PostgresLog.MessageDiscarded(_logger, "the part index or count is invalid");
            return null;
        }

        if (index == 0)
        {
            if (_message is not null)
            {
                Discard(_id!, "a new message started before the previous one finished");
            }

            _receives?.Start(id);
            _discardedId = null;
            _message = new ArrayBufferWriter<byte>();
            _id = id;
            _total = total;
            _next = 0;
        }
        else if (_message is null || id != _id)
        {
            if (_message is not null)
            {
                Discard(_id!, "another message started in the middle of it");
            }

            Discard(id, "it doesn't start at the first part");
            return null;
        }
        else if (index != _next || total != _total)
        {
            Discard(id, index != _next ? "a part is missing" : "the part count changed");
            return null;
        }

        var data = payload.AsSpan(NotificationFormat.HeaderLength);
        if (!Convert.TryFromBase64Chars(data, _message.GetSpan(Math.Max(1, data.Length)), out var written))
        {
            Discard(id, "a part isn't valid base64");
            return null;
        }

        _message.Advance(written);
        if (++_next < _total)
        {
            return null;
        }

        var message = _message.WrittenSpan.ToArray();
        _message = null;
        return message;
    }

    public void Reset()
    {
        _message = null;
        _discardedId = null;
    }

    private static bool TryReadCount(string payload, int offset, out uint value)
        => uint.TryParse(payload.AsSpan(offset, NotificationFormat.CountLength), NumberStyles.AllowHexSpecifier,
            CultureInfo.InvariantCulture, out value);

    private void Discard(string id, string reason)
    {
        if (id == _id)
        {
            _message = null;
        }

        if (id != _discardedId)
        {
            _discardedId = id;
            _receives?.Fail(id, PostgresTelemetry.InvalidMessage);
            PostgresLog.MessageDiscarded(_logger, reason);
        }
    }

    private void DiscardUnknownVersion(string payload)
    {
        if (payload.Length == 0)
        {
            _receives?.Fail(id: null, PostgresTelemetry.InvalidMessage);
            PostgresLog.MessageDiscarded(_logger, "the text is empty");
            return;
        }

        // A later format may not have an id here; when it doesn't, each part is logged.
        var id = payload.Length > NotificationFormat.IdLength ? payload.Substring(1, NotificationFormat.IdLength) : null;
        if (id is null || id != _discardedId)
        {
            _discardedId = id;
            _receives?.Fail(id, PostgresTelemetry.UnsupportedVersion);
            PostgresLog.UnknownFormatVersion(_logger, payload[0]);
        }
    }
}
