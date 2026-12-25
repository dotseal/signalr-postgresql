using Microsoft.Extensions.Logging;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Not nested in the manager, which is generic: each hub would get its own copy of every LoggerMessage.
// The ids 1 to 15 belong to the events ported from the Redis backplane. No event carries message content.
internal static partial class PostgresLog
{
    [LoggerMessage(16, LogLevel.Warning, "Discarded an invalid message: {Reason}.", EventName = "MessageDiscarded")]
    public static partial void MessageDiscarded(ILogger logger, string reason);

    [LoggerMessage(17, LogLevel.Warning, "Discarded a message with unsupported format version '{Version}'. This likely means you have different versions of your server deployed.", EventName = "UnknownFormatVersion")]
    public static partial void UnknownFormatVersion(ILogger logger, char version);
}
