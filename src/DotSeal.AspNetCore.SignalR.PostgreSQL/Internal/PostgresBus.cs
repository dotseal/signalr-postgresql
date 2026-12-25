using Microsoft.Extensions.Logging;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Does for the hub lifetime manager what Redis does in the original: subscribe to a channel, publish, and deliver in
// order for each channel. It speaks only of logical channels.
internal sealed class PostgresBus : IAsyncDisposable
{
    private readonly ILogger _logger;

    // Guards the queues and keeps the order of the calls in the listener. The listener's lock is taken inside it.
    private readonly Lock _lock = new();
    private readonly Dictionary<string, PostgresMessageQueue> _queues = new(StringComparer.Ordinal);

    public PostgresBus(NpgsqlDataSource dataSource, string? channelPrefix, string hubName, string serverName, ChannelMode mode, ILogger logger,
        TimeProvider? timeProvider = null, TimeSpan? idleTimeout = null)
    {
        timeProvider ??= TimeProvider.System;
        _logger = logger;
        var channels = new PostgresChannels(channelPrefix, hubName, serverName, mode);
        Publisher = new PostgresPublisher(dataSource, channels, serverName, mode, timeProvider);
        Listener = new PostgresListener(dataSource, Publisher, channels, serverName, mode, Deliver, logger, timeProvider)
        {
            IdleTimeout = idleTimeout ?? TimeSpan.FromSeconds(30),
        };
    }

    internal PostgresPublisher Publisher { get; }

    internal PostgresListener Listener { get; }

    // For tests.
    internal IReadOnlyList<string> Subscriptions
    {
        get
        {
            lock (_lock)
            {
                return [.. _queues.Keys];
            }
        }
    }

    public Task ConnectAsync()
    {
        Publisher.Start();
        return Listener.ConnectAsync();
    }

    // Also while reconnecting: completes, or fails, with the attempt that is running or the next one.
    public Task WhenConnectedAsync() => Listener.WhenConnectedAsync();

    public Task PublishAsync(IReadOnlyList<string> channels, ReadOnlyMemory<byte> content, string? serverName = null)
        => Publisher.PublishAsync(channels, content, serverName);

    public void Subscribe(string channel, Func<PostgresEnvelope, Task> handler)
    {
        lock (_lock)
        {
            _queues.Add(channel, new PostgresMessageQueue(handler, _logger));
            Listener.Add(channel);
        }
    }

    public void Unsubscribe(string channel)
    {
        lock (_lock)
        {
            if (_queues.Remove(channel, out var queue))
            {
                queue.Complete();
                Listener.Remove(channel);
            }
        }
    }

    public Task WhenListeningAsync(string channel) => Listener.WhenListeningAsync(channel);

    public async ValueTask DisposeAsync()
    {
        await Listener.DisposeAsync().ConfigureAwait(false);
        await Publisher.DisposeAsync().ConfigureAwait(false);
        lock (_lock)
        {
            foreach (var queue in _queues.Values)
            {
                queue.Complete();
            }

            _queues.Clear();
        }
    }

    private void Deliver(string channel, PostgresEnvelope message)
    {
        lock (_lock)
        {
            if (_queues.TryGetValue(channel, out var queue))
            {
                queue.Add(message);
            }
        }
    }
}
