using Microsoft.Extensions.Logging;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Does for the hub lifetime manager what Redis does in the original: subscribe to a channel, publish, and deliver in
// order for each channel. Nothing connects yet.
internal sealed class PostgresBus : IAsyncDisposable
{
    public PostgresBus(NpgsqlDataSource dataSource, string? channelPrefix, string hubName, string serverName, ChannelMode mode, ILogger logger,
        TimeProvider? timeProvider = null, TimeSpan? idleTimeout = null)
    {
    }

    public Task ConnectAsync() => Task.CompletedTask;

    public Task PublishAsync(IReadOnlyList<string> channels, ReadOnlyMemory<byte> content) => Task.CompletedTask;

    public void Subscribe(string channel, Func<PostgresEnvelope, Task> handler)
    {
    }

    public void Unsubscribe(string channel)
    {
    }

    public Task WhenListeningAsync(string channel) => Task.CompletedTask;

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
