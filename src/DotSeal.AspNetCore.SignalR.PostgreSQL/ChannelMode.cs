namespace DotSeal.AspNetCore.SignalR.PostgreSQL;

/// <summary>
/// Specifies how messages sent to a connection, user, or group are distributed over PostgreSQL notification channels.
/// </summary>
public enum ChannelMode
{
    /// <summary>
    /// Each connection, user, and group has its own channel, and a server receives only the messages for its own connections.
    /// Before PostgreSQL 19, database CPU usage grows with the number of channels.
    /// </summary>
    Dedicated = 0,

    /// <summary>
    /// All servers listen on the same channel for each hub and ignore the messages that aren't for their own connections.
    /// Connecting a client or joining a group doesn't change what the server listens on.
    /// </summary>
    Shared = 1,
}
