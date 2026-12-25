using System.Text;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Owns the connection that listens. It keeps the channels that are wanted and the ones PostgreSQL confirmed, and each
// pass takes the second to the first; reconnecting is the same pass from an empty set.
internal sealed class PostgresListener(NpgsqlDataSource dataSource, PostgresPublisher publisher, PostgresChannels channels, string serverName,
    ChannelMode mode, Action<string, PostgresEnvelope> deliver, ILogger logger, TimeProvider timeProvider) : IAsyncDisposable
{
    private const int CommandTimeoutSeconds = 30;
    private static readonly TimeSpan CheckTimeout = TimeSpan.FromSeconds(30);

    private readonly CancellationTokenSource _stop = new();
    private readonly ReconnectDelay _delay = new(TimeSpan.FromSeconds(5), timeProvider);
    private readonly string _hubChannel = channels.GetChannel(PostgresChannels.All);
    private readonly string _serverChannel = channels.GetChannel(PostgresChannels.Wake);

    // Guards the fields below. The publisher's lock can be taken inside it, never the opposite.
    private readonly Lock _lock = new();
    private readonly Dictionary<string, int> _wanted = new(StringComparer.Ordinal);
    private TaskCompletionSource _attempt = NewSource();
    private bool _everConnected;
    private bool _disposed;
    private Task? _loop;

    // Used only by the loop.
    private readonly HashSet<string> _serversWithOtherMode = new(StringComparer.Ordinal);
    private PostgresCheck? _check;
    private bool _failureLogged;

    // The first connection. Completes, or fails with the attempt that is running or the next one.
    public Task ConnectAsync()
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_loop is null)
            {
                // Outside the caller's context: inside its TransactionScope, LISTEN would wait for its commit.
                using (ExecutionContext.SuppressFlow())
                {
                    _loop = Task.Run(RunAsync);
                }
            }

            return _everConnected ? Task.CompletedTask : _attempt.Task;
        }
    }

    public void Add(string logicalChannel)
    {
        var channel = channels.GetChannel(logicalChannel);
        lock (_lock)
        {
            _wanted[channel] = _wanted.GetValueOrDefault(channel) + 1;
        }
    }

    public void Remove(string logicalChannel)
    {
        var channel = channels.GetChannel(logicalChannel);
        lock (_lock)
        {
            if (--_wanted[channel] == 0)
            {
                _wanted.Remove(channel);
            }
        }
    }

    // Listening doesn't change after connecting yet.
    public Task WhenListeningAsync(string logicalChannel) => Task.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        Task? loop;
        lock (_lock)
        {
            _disposed = true;
            loop = _loop;
        }

        await _stop.CancelAsync().ConfigureAwait(false);
        if (loop is not null)
        {
            await loop.ConfigureAwait(false);
        }

        _attempt.TrySetException(new ObjectDisposedException(nameof(PostgresListener)));
        _ = _attempt.Task.Exception;
    }

    private async Task RunAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            NpgsqlConnection? connection = null;
            using var connectionStop = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            var verification = Task.CompletedTask;
            try
            {
                connection = await dataSource.OpenConnectionAsync(_stop.Token).ConfigureAwait(false);
                var reassembler = new NotificationReassembler(logger);
                connection.Notification += (_, e) => OnNotification(reassembler, e.Payload);

                await ListenAsync(connection).ConfigureAwait(false);
                OnConnected();
                _check = new PostgresCheck();
                verification = VerifyAsync(_check, connectionStop.Token);

                while (true)
                {
                    await connection.WaitAsync(_stop.Token).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                OnDisconnected(ex);
            }

            await connectionStop.CancelAsync().ConfigureAwait(false);
            await verification.ConfigureAwait(false);
            if (connection is not null)
            {
                await ReleaseAsync(connection).ConfigureAwait(false);
            }

            if (!_stop.IsCancellationRequested)
            {
                await _delay.WaitAsync(_stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }

    private async Task ListenAsync(NpgsqlConnection connection)
    {
        string[] names;
        lock (_lock)
        {
            names = [_hubChannel, _serverChannel, .. _wanted.Keys.Where(name => name != _hubChannel && name != _serverChannel)];
        }

        var sql = new StringBuilder();
        foreach (var name in names)
        {
            sql.Append("LISTEN \"").Append(name).Append("\";");
        }

        using var command = new NpgsqlCommand(sql.ToString(), connection) { CommandTimeout = CommandTimeoutSeconds };
        await command.ExecuteNonQueryAsync(_stop.Token).ConfigureAwait(false);
    }

    private void OnConnected()
    {
        bool first;
        lock (_lock)
        {
            first = !_everConnected;
            _everConnected = true;
        }

        _delay.Reset();
        _failureLogged = false;
        if (first)
        {
            PostgresLog.Connected(logger);

            _attempt.TrySetResult();
        }
        else
        {
            PostgresLog.ConnectionRestored(logger);
        }
    }

    private void OnDisconnected(Exception exception)
    {
        TaskCompletionSource attempt;
        bool everConnected;
        lock (_lock)
        {
            attempt = _attempt;
            everConnected = _everConnected;
            if (!everConnected && !_stop.IsCancellationRequested)
            {
                _attempt = NewSource();
            }
        }

        if (_check is not null)
        {
            publisher.CancelCheck(_check);
            _check = null;
        }

        if (_stop.IsCancellationRequested)
        {
            return;
        }

        if (!everConnected)
        {
            attempt.TrySetException(exception);
            _ = attempt.Task.Exception;
        }

        // Once when it fails, not at every attempt.
        if (_failureLogged)
        {
            PostgresLog.ReconnectFailed(logger, exception);
        }
        else if (everConnected)
        {
            PostgresLog.ConnectionFailed(logger, exception);
        }
        else
        {
            PostgresLog.ErrorConnecting(logger, exception);
        }

        _failureLogged = true;
    }

    // Behind a pooler in transaction mode, LISTEN succeeds and nothing ever arrives. The check goes out through the
    // publisher because, sent through the listening connection, it would come back anyway.
    private async Task VerifyAsync(PostgresCheck check, CancellationToken cancellationToken)
    {
        publisher.RequestCheck(check);
        try
        {
            await check.Committed.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            await check.Received.Task.WaitAsync(CheckTimeout, timeProvider, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // The deadline can expire together with the answer.
            if (!check.Received.Task.IsCompleted)
            {
                PostgresLog.CheckNotReceived(logger);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    // Npgsql swallows what this throws, so every error is handled here.
    private void OnNotification(NotificationReassembler reassembler, string payload)
    {
        try
        {
            if (reassembler.Add(payload) is not { } message)
            {
                return;
            }

            var envelope = PostgresEnvelope.Read(message);
            foreach (var channel in envelope.Channels)
            {
                switch (channel)
                {
                    case PostgresChannels.Wake:
                        break;
                    case PostgresChannels.Check:
                        OnCheck(envelope.Content);
                        break;
                    default:
                        deliver(channel, envelope);
                        break;
                }
            }
        }
        catch (InvalidDataException ex)
        {
            PostgresLog.MessageDiscarded(logger, ex.Message.TrimEnd('.'));
        }
        catch (Exception ex)
        {
            reassembler.Reset();
            PostgresLog.MessageFailed(logger, ex);
        }
    }

    private void OnCheck(ReadOnlyMemory<byte> content)
    {
        var (sender, senderMode) = PostgresEnvelope.ReadCheck(content);
        if (sender == serverName)
        {
            if (_check?.Received.TrySetResult() == true)
            {
                PostgresLog.CheckReceived(logger);
            }
        }
        else if (senderMode != (int)mode && _serversWithOtherMode.Add(sender))
        {
            PostgresLog.ChannelModeMismatch(logger, sender, (ChannelMode)senderMode, mode);
        }
    }

    private static async Task ReleaseAsync(NpgsqlConnection connection)
    {
        try
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The connection was already lost.
        }
    }

    private static TaskCompletionSource NewSource() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
