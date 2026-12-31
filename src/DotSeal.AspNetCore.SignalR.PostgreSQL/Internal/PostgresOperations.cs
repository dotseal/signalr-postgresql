namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// The values of the operation in the telemetry: what the application asked for, and never to whom. What the servers
// send to each other on their own has none.
internal static class PostgresOperations
{
    public const string SendAll = "send_all";
    public const string SendGroup = "send_group";
    public const string SendGroups = "send_groups";
    public const string SendUser = "send_user";
    public const string SendUsers = "send_users";
    public const string SendConnection = "send_connection";
    public const string SendConnections = "send_connections";
    public const string InvokeConnection = "invoke_connection";
    public const string ChangeGroup = "change_group";

    // A copy doesn't say whether it came from a list. A group command has none here: every server receives it, and only
    // one acts on it.
    public static string? OfReceived(string channel, bool wantsReceipt) => channel switch
    {
        PostgresChannels.All => SendAll,
        _ when channel.StartsWith("group:", StringComparison.Ordinal) => SendGroup,
        _ when channel.StartsWith("user:", StringComparison.Ordinal) => SendUser,
        _ when channel.StartsWith("connection:", StringComparison.Ordinal) => wantsReceipt ? InvokeConnection : SendConnection,
        _ => null,
    };
}
