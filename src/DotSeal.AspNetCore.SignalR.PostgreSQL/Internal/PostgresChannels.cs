using System.Buffers;
using System.Security.Cryptography;
using System.Text;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Logical channels travel inside the message; GetChannel is the only place that decides which PostgreSQL
// channel carries each one.
internal sealed class PostgresChannels
{
    public const string All = "all";
    public const string Groups = "groups";
    public const string Check = "check";
    public const string Ack = "ack";
    public const string Return = "return";
    public const string Wake = "wake";

    private static readonly SearchValues<char> LowercaseHexDigits = SearchValues.Create("0123456789abcdef");

    private readonly string _hubChannel;
    private readonly string _serverName;
    private readonly ChannelMode _mode;

    public PostgresChannels(string? channelPrefix, string hubName, string serverName, ChannelMode mode)
    {
        _hubChannel = "signalr:" + Hash(channelPrefix + ":" + hubName, length: 16);
        _serverName = serverName;
        _mode = mode;
    }

    public static string Connection(string connectionId) => "connection:" + connectionId;

    public static string User(string userId) => "user:" + userId;

    public static string Group(string groupName) => "group:" + groupName;

    public string GetChannel(string logicalChannel, string? serverName = null) => logicalChannel switch
    {
        All or Groups or Check => _hubChannel,
        Ack or Return or Wake => _hubChannel + ":" + (serverName ?? _serverName),
        _ => _mode == ChannelMode.Shared ? _hubChannel : _hubChannel + ":t:" + Hash(logicalChannel, length: 32),
    };

    // One group per PostgreSQL channel, in the order each first appears. Repeats are kept: a destination that
    // is listed twice is delivered twice.
    public IReadOnlyList<(string Channel, IReadOnlyList<string> LogicalChannels)> GroupByChannel(IReadOnlyList<string> logicalChannels, string? serverName = null)
        => logicalChannels
            .GroupBy(logicalChannel => GetChannel(logicalChannel, serverName), StringComparer.Ordinal)
            .Select(group => (group.Key, (IReadOnlyList<string>)group.ToArray()))
            .ToArray();

    public static bool IsValidServerName(string? serverName)
        => serverName is { Length: 32 } && !serverName.AsSpan().ContainsAnyExcept(LowercaseHexDigits);

    private static string Hash(string value, int length)
        => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(value)))[..length];
}
