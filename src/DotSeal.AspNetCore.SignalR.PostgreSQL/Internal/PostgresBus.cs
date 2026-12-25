using Microsoft.Extensions.Logging;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Does for the hub lifetime manager what Redis does in the original: subscribe to a channel, publish, and deliver in
// order for each channel. It speaks only of logical channels.
internal sealed class PostgresBus : IAsyncDisposable
{
    private readonly ILogger _logger;
    private readonly PostgresChannels _channels;

    // Guards the queues and keeps the order of the calls in the listener. The listener's lock is taken inside it.
    private readonly Lock _lock = new();
    private readonly Dictionary<string, PostgresMessageQueue> _queues = new(StringComparer.Ordinal);

    public PostgresBus(NpgsqlDataSource dataSource, string? channelPrefix, string hubName, string serverName, ChannelMode mode, ILogger logger,
        TimeProvider? timeProvider = null, TimeSpan? idleTimeout = null)
    {
        timeProvider ??= TimeProvider.System;
        if (dataSource is NpgsqlMultiHostDataSource hosts)
        {
            // A standby accepts connections and refuses LISTEN and NOTIFY.
            dataSource = hosts.WithTargetSession(TargetSessionAttributes.Primary);
        }

        var idle = idleTimeout ?? TimeSpan.FromSeconds(30);
        _logger = logger;
        _channels = new PostgresChannels(channelPrefix, hubName, serverName, mode);
        Publisher = new PostgresPublisher(dataSource, _channels, serverName, mode, logger, timeProvider) { IdleTimeout = idle };
        Listener = new PostgresListener(dataSource, Publisher, _channels, serverName, mode, Deliver, logger, timeProvider) { IdleTimeout = idle };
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

    public Task PublishAsync(IReadOnlyList<string> channels, ReadOnlyMemory<byte> content, PostgresReceiptRequest? receipt = null)
        => PublishCoreAsync(channels, content, serverName: null, receipt);

    // An ack or a result, for the server that asked.
    public Task AnswerAsync(string channel, ReadOnlyMemory<byte> content, string serverName)
        => PublishCoreAsync([channel], content, serverName, receipt: null);

    private Task PublishCoreAsync(IReadOnlyList<string> channels, ReadOnlyMemory<byte> content, string? serverName, PostgresReceiptRequest? receipt)
    {
        foreach (var channel in channels)
        {
            Trace(PostgresLog.PublishToChannel, channel, serverName);
        }

        return Publisher.PublishAsync(channels, content, serverName, receipt);
    }

    // Accepting runs in the listener for each message, right before it enters the queue, so it can't wait for anything.
    public void Subscribe(string channel, Func<PostgresEnvelope, Task> handler, Action<PostgresEnvelope>? accepting = null)
    {
        Trace(PostgresLog.Subscribing, channel);
        lock (_lock)
        {
            _queues.Add(channel, new PostgresMessageQueue(handler, _logger) { Accepting = accepting });
            Listener.Add(channel);
        }
    }

    public void Unsubscribe(string channel)
    {
        Trace(PostgresLog.Unsubscribe, channel);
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
                Trace(PostgresLog.ReceivedFromChannel, channel);
                queue.Accepting?.Invoke(message);
                queue.Add(message);
            }
        }
    }

    // The PostgreSQL channel, which hashes the names of users and groups: they can be personal data.
    private void Trace(Action<ILogger, string> log, string channel, string? serverName = null)
    {
        if (_logger.IsEnabled(LogLevel.Trace))
        {
            log(_logger, _channels.GetChannel(channel, serverName));
        }
    }
}
