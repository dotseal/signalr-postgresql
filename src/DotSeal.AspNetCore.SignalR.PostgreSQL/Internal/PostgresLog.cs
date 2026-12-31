using Microsoft.Extensions.Logging;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Not nested in the manager, which is generic: each hub would get its own copy of every LoggerMessage.
// The ids 1 to 15 belong to the events ported from the Redis backplane. No event carries message content.
internal static partial class PostgresLog
{
    [LoggerMessage(1, LogLevel.Information, "Connecting to PostgreSQL endpoints: {Endpoints}. Using Server Name: {ServerName}", EventName = "ConnectingToEndpoints")]
    public static partial void ConnectingToEndpoints(ILogger logger, string? endpoints, string serverName);

    [LoggerMessage(2, LogLevel.Information, "Connected to PostgreSQL.", EventName = "Connected")]
    public static partial void Connected(ILogger logger);

    [LoggerMessage(3, LogLevel.Trace, "Subscribing to channel: {Channel}.", EventName = "Subscribing")]
    public static partial void Subscribing(ILogger logger, string channel);

    [LoggerMessage(4, LogLevel.Trace, "Received message from PostgreSQL channel {Channel}.", EventName = "ReceivedFromChannel")]
    public static partial void ReceivedFromChannel(ILogger logger, string channel);

    [LoggerMessage(5, LogLevel.Trace, "Publishing message to PostgreSQL channel {Channel}.", EventName = "PublishToChannel")]
    public static partial void PublishToChannel(ILogger logger, string channel);

    [LoggerMessage(6, LogLevel.Trace, "Unsubscribing from channel: {Channel}.", EventName = "Unsubscribe")]
    public static partial void Unsubscribe(ILogger logger, string channel);

    [LoggerMessage(8, LogLevel.Information, "Connection to PostgreSQL restored.", EventName = "ConnectionRestored")]
    public static partial void ConnectionRestored(ILogger logger);

    [LoggerMessage(9, LogLevel.Error, "Connection to PostgreSQL failed.", EventName = "ConnectionFailed")]
    public static partial void ConnectionFailed(ILogger logger, Exception exception);

    [LoggerMessage(10, LogLevel.Debug, "Failed writing message.", EventName = "FailedWritingMessage")]
    public static partial void FailedWritingMessage(ILogger logger, Exception exception);

    [LoggerMessage(11, LogLevel.Warning, "Error processing message for internal server message.", EventName = "InternalMessageFailed")]
    public static partial void InternalMessageFailed(ILogger logger, Exception exception);

    [LoggerMessage(12, LogLevel.Error, "Received a client result for protocol {HubProtocol} which is not supported by this server. This likely means you have different versions of your server deployed.", EventName = "MismatchedServers")]
    public static partial void MismatchedServers(ILogger logger, string hubProtocol);

    [LoggerMessage(13, LogLevel.Error, "Error forwarding client result with ID '{InvocationID}' to server.", EventName = "ErrorForwardingResult")]
    public static partial void ErrorForwardingResult(ILogger logger, string invocationId, Exception ex);

    [LoggerMessage(14, LogLevel.Error, "Error connecting to PostgreSQL.", EventName = "ErrorConnecting")]
    public static partial void ErrorConnecting(ILogger logger, Exception ex);

    [LoggerMessage(15, LogLevel.Warning, "Error parsing client result with protocol {HubProtocol}.", EventName = "ErrorParsingResult")]
    public static partial void ErrorParsingResult(ILogger logger, string hubProtocol, Exception? ex);

    [LoggerMessage(16, LogLevel.Warning, "Discarded an invalid message: {Reason}.", EventName = "MessageDiscarded")]
    public static partial void MessageDiscarded(ILogger logger, string reason);

    [LoggerMessage(17, LogLevel.Warning, "Discarded a message with unsupported format version '{Version}'. This likely means you have different versions of your server deployed.", EventName = "UnknownFormatVersion")]
    public static partial void UnknownFormatVersion(ILogger logger, char version);

    [LoggerMessage(18, LogLevel.Error, "Error processing a message.", EventName = "MessageFailed")]
    public static partial void MessageFailed(ILogger logger, Exception exception);

    [LoggerMessage(19, LogLevel.Error, "This server doesn't receive the notifications it sends, so messages from other servers won't arrive either. The likely cause is a connection pooler in transaction or statement mode. Use a direct connection or session mode for SignalR.", EventName = "CheckNotReceived")]
    public static partial void CheckNotReceived(ILogger logger);

    [LoggerMessage(20, LogLevel.Debug, "This server receives the notifications it sends.", EventName = "CheckReceived")]
    public static partial void CheckReceived(ILogger logger);

    [LoggerMessage(21, LogLevel.Warning, "Server {ServerName} uses ChannelMode {Mode}, but this server uses {CurrentMode}. Messages sent to connections, users, or groups will be lost until all servers use the same mode.", EventName = "ChannelModeMismatch")]
    public static partial void ChannelModeMismatch(ILogger logger, string serverName, ChannelMode mode, ChannelMode currentMode);

    [LoggerMessage(22, LogLevel.Information, "ChannelMode.Dedicated uses more database CPU before PostgreSQL 19, and the cost grows with the number of connections, users, and groups. This server runs PostgreSQL {Version}. If this affects your app, use ChannelMode.Shared on every server.", EventName = "DedicatedOnOlderVersion")]
    public static partial void DedicatedOnOlderVersion(ILogger logger, Version version);

    [LoggerMessage(23, LogLevel.Debug, "Reconnecting to PostgreSQL failed.", EventName = "ReconnectFailed")]
    public static partial void ReconnectFailed(ILogger logger, Exception exception);

    [LoggerMessage(24, LogLevel.Error, "Publishing to PostgreSQL failed (SQLSTATE: {SqlState}). Messages from this server don't reach the others until it is restored.", EventName = "PublishFailed")]
    public static partial void PublishFailed(ILogger logger, string? sqlState, Exception exception);

    [LoggerMessage(25, LogLevel.Information, "Publishing to PostgreSQL restored.", EventName = "PublishRestored")]
    public static partial void PublishRestored(ILogger logger);

    [LoggerMessage(26, LogLevel.Debug, "The connection that publishes to PostgreSQL failed. Trying again with another one.", EventName = "PublishRetryFailed")]
    public static partial void PublishRetryFailed(ILogger logger, Exception exception);

    [LoggerMessage(27, LogLevel.Debug, "Canceling the work on a PostgreSQL connection failed.", EventName = "CancellationFailed")]
    public static partial void CancellationFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 28, Message = "A listener of the metrics or traces of the backplane threw an exception. The messages aren't affected.", EventName = "TelemetryFailed")]
    public static partial void TelemetryFailed(ILogger logger, LogLevel level, Exception exception);
}
