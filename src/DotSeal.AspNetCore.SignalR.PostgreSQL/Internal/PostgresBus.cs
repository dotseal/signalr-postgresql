using Microsoft.Extensions.Logging;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Does for the hub lifetime manager what Redis does in the original: subscribe to a channel, publish, and deliver in
// order for each channel. It speaks only of logical channels.
internal sealed class PostgresBus : IAsyncDisposable
{
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(5);

    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;
    private readonly PostgresChannels _channels;
    private readonly PostgresTelemetry _telemetry;

    // Guards the queues and keeps the order of the calls in the listener. The listener's lock is taken inside it.
    private readonly Lock _lock = new();
    private readonly Dictionary<string, PostgresMessageQueue> _queues = new(StringComparer.Ordinal);
    private volatile bool _stopping;

    public PostgresBus(NpgsqlDataSource dataSource, string? channelPrefix, string hubName, string serverName, ChannelMode mode, ILogger logger,
        TimeProvider? timeProvider = null, TimeSpan? idleTimeout = null, PostgresMetrics? metrics = null)
    {
        timeProvider ??= TimeProvider.System;
        if (dataSource is NpgsqlMultiHostDataSource hosts)
        {
            // A standby accepts connections and refuses LISTEN and NOTIFY.
            dataSource = hosts.WithTargetSession(TargetSessionAttributes.Primary);
        }

        var idle = idleTimeout ?? TimeSpan.FromSeconds(30);
        _logger = logger;
        _timeProvider = timeProvider;
        _channels = new PostgresChannels(channelPrefix, hubName, serverName, mode);
        _telemetry = new PostgresTelemetry(metrics ?? PostgresMetrics.Shared, hubName, logger);
        Publisher = new PostgresPublisher(dataSource, _channels, serverName, mode, _telemetry, logger, timeProvider) { IdleTimeout = idle };
        Listener = new PostgresListener(dataSource, Publisher, _channels, serverName, mode, Deliver, _telemetry, logger, timeProvider) { IdleTimeout = idle };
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

    // The operation is one of PostgresOperations.
    public Task PublishAsync(IReadOnlyList<string> channels, ReadOnlyMemory<byte> content, string operation, PostgresReceiptRequest? receipt = null)
    {
        // An empty list, as of users, sends nothing.
        var send = channels.Count == 0 ? default : _telemetry.StartSend(operation, content.Length, channels.Count);
        try
        {
            ObjectDisposedException.ThrowIf(_stopping, this);
            return PublishCoreAsync(channels, content, serverName: null, receipt, send);
        }
        catch (Exception ex) when (send.Operation is not null)
        {
            _telemetry.OnSendRefused(send, ex);
            throw;
        }
    }

    // An ack or a result, for the server that asked. Unlike a message, it still leaves while this server stops.
    public Task AnswerAsync(string channel, ReadOnlyMemory<byte> content, string serverName)
        => PublishCoreAsync([channel], content, serverName, receipt: null, send: default);

    // Accepting runs in the listener for each message, right before it enters the queue, so it can't wait for anything.
    public void Subscribe(string channel, Func<PostgresEnvelope, Task> handler, Action<PostgresEnvelope>? accepting = null)
    {
        Trace(PostgresLog.Subscribing, channel);
        lock (_lock)
        {
            _queues.Add(channel, new PostgresMessageQueue(handler, _telemetry, _logger) { Accepting = accepting });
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

    // Takes nothing else into the queue of the channel, and ends when what was in it has run.
    public Task DrainAsync(string channel)
    {
        lock (_lock)
        {
            if (!_queues.TryGetValue(channel, out var queue))
            {
                return Task.CompletedTask;
            }

            queue.Complete();
            return queue.Completion;
        }
    }

    public ValueTask DisposeAsync() => new(StopAsync(() => Task.CompletedTask));

    // Everything within one deadline: takes nothing new, answers the other servers, sends the queue, and only then stops
    // listening, because until then an answer to this server can still arrive.
    public async Task StopAsync(Func<Task> answerAsync)
    {
        lock (_lock)
        {
            if (_stopping)
            {
                return;
            }

            _stopping = true;
        }

        using var stopped = new CancellationTokenSource();
        var deadline = Task.Delay(StopTimeout, _timeProvider, stopped.Token);
        Listener.ReleaseWaiters();
        await Task.WhenAny(Task.Run(answerAsync), deadline).ConfigureAwait(false);
        await Publisher.StopAsync(deadline).ConfigureAwait(false);
        await Listener.StopAsync(deadline).ConfigureAwait(false);
        await Task.WhenAny(Task.WhenAll(DrainAsync(PostgresChannels.Ack), DrainAsync(PostgresChannels.Return)), deadline).ConfigureAwait(false);
        await stopped.CancelAsync().ConfigureAwait(false);

        lock (_lock)
        {
            foreach (var queue in _queues.Values)
            {
                queue.Complete();
            }

            _queues.Clear();
        }

        _telemetry.Dispose();
    }

    private Task PublishCoreAsync(IReadOnlyList<string> channels, ReadOnlyMemory<byte> content, string? serverName, PostgresReceiptRequest? receipt,
        PostgresSend send)
    {
        foreach (var channel in channels)
        {
            Trace(PostgresLog.PublishToChannel, channel, serverName);
        }

        return Publisher.PublishAsync(channels, content, serverName, receipt, send);
    }

    private void Deliver(string channel, PostgresEnvelope message, PostgresReceiveTracker receives)
    {
        lock (_lock)
        {
            if (_stopping && channel is not (PostgresChannels.Ack or PostgresChannels.Return))
            {
                return;
            }

            if (_queues.TryGetValue(channel, out var queue))
            {
                Trace(PostgresLog.ReceivedFromChannel, channel);
                queue.Accepting?.Invoke(message);
                queue.Add(message, receives.Accept(channel, message));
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
