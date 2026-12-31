using System.Text;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Owns the connection that listens. It keeps the channels that are wanted and the ones PostgreSQL confirmed, and each
// pass takes the second to the first; reconnecting is the same pass from an empty set.
internal sealed class PostgresListener(NpgsqlDataSource dataSource, PostgresPublisher publisher, PostgresChannels channels, string serverName,
    ChannelMode mode, Action<string, PostgresEnvelope, PostgresReceiveTracker> deliver, PostgresTelemetry telemetry, ILogger logger, TimeProvider timeProvider)
{
    private const int ChannelsPerCommand = 1000;
    private static readonly TimeSpan ListenTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan CheckTimeout = TimeSpan.FromSeconds(30);

    private readonly CancellationTokenSource _stop = new();
    private readonly ReconnectDelay _delay = new(TimeSpan.FromSeconds(5), timeProvider);
    private readonly string _hubChannel = channels.GetChannel(PostgresChannels.All);
    private readonly string _serverChannel = channels.GetChannel(PostgresChannels.Wake);

    // Guards the fields below. The publisher's lock can be taken inside it, never the opposite.
    private readonly Lock _lock = new();
    private readonly Dictionary<string, int> _wanted = new(StringComparer.Ordinal);
    private readonly HashSet<string> _listening = new(StringComparer.Ordinal);
    private readonly HashSet<string> _changed = new(StringComparer.Ordinal);
    private readonly HashSet<string> _inPass = new(StringComparer.Ordinal);
    private TaskCompletionSource _currentPass = NewSource();
    private TaskCompletionSource _nextPass = NewSource();
    private TaskCompletionSource _attempt = NewSource();
    private bool _connected;
    private bool _everConnected;
    private bool _waiting;
    private bool _wakeRequested;
    private bool _disposed;
    private Task? _loop;

    // Used only by the loop.
    private readonly HashSet<string> _serversWithOtherMode = new(StringComparer.Ordinal);
    private PostgresCheck? _check;
    private bool _failureLogged;

    // Without a notification for this long, a probe checks the connection and the pass runs, so a wake that can't leave
    // only delays it.
    internal TimeSpan IdleTimeout { get; init; } = TimeSpan.FromSeconds(30);

    // For tests: runs on the listening connection each time it is about to wait.
    internal Func<NpgsqlConnection, Task>? BeforeWait { get; set; }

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

    // For whoever needs an answer, which only arrives while this server listens. While disconnected, takes the result of
    // the attempt that is running or, between attempts, of the next one.
    public Task WhenConnectedAsync()
    {
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _connected ? Task.CompletedTask : _attempt.Task;
        }
    }

    public void Add(string logicalChannel)
    {
        var channel = channels.GetChannel(logicalChannel);
        lock (_lock)
        {
            _wanted[channel] = _wanted.GetValueOrDefault(channel) + 1;
            Changed(channel);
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

            Changed(channel);
        }
    }

    // Completes when what is published from then on arrives here. While disconnected there is nothing to wait for:
    // reconnecting listens to everything that is wanted.
    public Task WhenListeningAsync(string logicalChannel)
    {
        var channel = channels.GetChannel(logicalChannel);
        lock (_lock)
        {
            if (_disposed || !_connected || !IsWanted(channel) || _listening.Contains(channel))
            {
                return Task.CompletedTask;
            }

            return _inPass.Contains(channel) ? _currentPass.Task : _nextPass.Task;
        }
    }

    // From here on nobody waits for this connection, which keeps listening. Whoever was entering enters, and whoever needs
    // an answer fails without having asked for anything.
    public void ReleaseWaiters()
    {
        lock (_lock)
        {
            _disposed = true;
            _currentPass.TrySetResult();
            _nextPass.TrySetResult();
            if (_attempt.TrySetException(new ObjectDisposedException(GetType().FullName)))
            {
                _ = _attempt.Task.Exception;
            }
        }
    }

    // Past the deadline the loop goes on alone, until the connection stops listening or breaks.
    public Task StopAsync(Task deadline)
    {
        ReleaseWaiters();
        _ = PostgresSession.CancelAsync(_stop, logger);
        return Task.WhenAny(_loop ?? Task.CompletedTask, deadline);
    }

    private bool IsWanted(string channel) => channel == _hubChannel || channel == _serverChannel || _wanted.ContainsKey(channel);

    private void Changed(string channel)
    {
        if (IsWanted(channel) == _listening.Contains(channel) && !_inPass.Contains(channel) && !_changed.Contains(channel))
        {
            return;
        }

        _changed.Add(channel);
        if (_waiting && !_wakeRequested)
        {
            _wakeRequested = true;
            publisher.RequestWake();
        }
    }

    private async Task RunAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            PostgresSession? session = null;
            Exception failure;
            using var connectionStop = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            var verification = Task.CompletedTask;
            var receives = new PostgresReceiveTracker(telemetry);
            try
            {
                var connection = await dataSource.OpenConnectionAsync(_stop.Token).ConfigureAwait(false);
                var current = session = new PostgresSession(dataSource, connection, listens: true, timeProvider);
                var reassembler = new NotificationReassembler(logger, receives);
                connection.Notification += (_, e) =>
                {
                    if (!current.IsAbandoned)
                    {
                        OnNotification(reassembler, receives, e.Payload);
                    }
                };

                StartFromNothing();

                // One pass listens to everything wanted by now, so the connection is up. Waiting until nothing changes
                // could never end while clients keep entering; the loop below takes what arrived meanwhile.
                await RunPassAsync(session, receives).ConfigureAwait(false);
                OnConnected(connection);
                _check = new PostgresCheck();
                verification = VerifyAsync(_check, connectionStop.Token);

                while (true)
                {
                    while (await RunPassAsync(session, receives).ConfigureAwait(false))
                    {
                    }

                    if (BeforeWait is { } beforeWait)
                    {
                        await beforeWait(connection).ConfigureAwait(false);
                    }

                    var held = receives.BeginWait();
                    var wait = connection.WaitAsync(IdleTimeout, _stop.Token);
                    if (!wait.IsCompleted)
                    {
                        // No other copy was already here.
                        receives.ReleaseIfHeld(held);
                    }

                    var notified = await wait.ConfigureAwait(false);
                    lock (_lock)
                    {
                        _waiting = false;
                    }

                    // Before the pass: on a dead connection, LISTEN would take its longer deadline to find out.
                    if (!notified)
                    {
                        receives.EndWait();
                        await session.ProbeAsync(_stop.Token).ConfigureAwait(false);
                    }
                }
            }
            catch (Exception ex)
            {
                failure = ex;
                receives.EndWait();
                OnDisconnected(ex);
            }

            await connectionStop.CancelAsync().ConfigureAwait(false);
            await verification.ConfigureAwait(false);
            if (session is not null)
            {
                await session.ReleaseAsync(failed: failure is not OperationCanceledException).ConfigureAwait(false);
            }

            if (!_stop.IsCancellationRequested)
            {
                await _delay.WaitAsync(_stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }

    private void StartFromNothing()
    {
        lock (_lock)
        {
            _listening.Clear();
            _changed.Clear();
            _changed.Add(_hubChannel);
            _changed.Add(_serverChannel);
            _changed.UnionWith(_wanted.Keys);
        }
    }

    // Returns false when nothing changed since the last one; from then on, a change asks for a wake.
    private async Task<bool> RunPassAsync(PostgresSession session, PostgresReceiveTracker receives)
    {
        List<string> listen = [];
        List<string> unlisten = [];
        TaskCompletionSource pass;
        lock (_lock)
        {
            if (_changed.Count == 0)
            {
                _waiting = _connected;
                return false;
            }

            _waiting = false;
            _wakeRequested = false;
            foreach (var channel in _changed)
            {
                if (!IsWanted(channel))
                {
                    // Out of the set before the command: whoever wants it again meanwhile waits for the next pass.
                    if (_listening.Remove(channel))
                    {
                        unlisten.Add(channel);
                    }
                }
                else if (!_listening.Contains(channel))
                {
                    listen.Add(channel);
                    _inPass.Add(channel);
                }
            }

            _changed.Clear();
            pass = _currentPass = _nextPass;
            _nextPass = NewSource();
        }

        // The commands can take their whole deadline.
        receives.EndWait();

        // The hub's and the server's channels come first when reconnecting.
        listen.Sort((x, y) => IsFixed(y).CompareTo(IsFixed(x)));
        await ExecuteAsync(session, "UNLISTEN", unlisten, _stop.Token).ConfigureAwait(false);
        await ExecuteAsync(session, "LISTEN", listen, _stop.Token).ConfigureAwait(false);

        lock (_lock)
        {
            _listening.UnionWith(listen);
            _inPass.Clear();
        }

        pass.TrySetResult();
        return true;
    }

    private bool IsFixed(string channel) => channel == _hubChannel || channel == _serverChannel;

    private static async Task ExecuteAsync(PostgresSession session, string verb, List<string> names, CancellationToken cancellationToken)
    {
        foreach (var chunk in names.Chunk(ChannelsPerCommand))
        {
            var sql = new StringBuilder();
            foreach (var name in chunk)
            {
                sql.Append(verb).Append(" \"").Append(name).Append("\";");
            }

            await session.ExecuteAsync(sql.ToString(), ListenTimeout, cancellationToken).ConfigureAwait(false);
        }
    }

    private void OnConnected(NpgsqlConnection connection)
    {
        bool first;
        TaskCompletionSource attempt;
        lock (_lock)
        {
            attempt = _attempt;
            first = !_everConnected;
            _connected = _everConnected = telemetry.IsListening = true;
        }

        _delay.Reset();
        _failureLogged = false;
        if (first)
        {
            PostgresLog.Connected(logger);
            if (mode == ChannelMode.Dedicated && connection.PostgreSqlVersion.Major < 19)
            {
                PostgresLog.DedicatedOnOlderVersion(logger, connection.PostgreSqlVersion);
            }
        }
        else
        {
            PostgresLog.ConnectionRestored(logger);
        }

        attempt.TrySetResult();
    }

    private void OnDisconnected(Exception exception)
    {
        TaskCompletionSource attempt;
        bool everConnected;
        bool wasConnected;
        lock (_lock)
        {
            wasConnected = _connected;
            _connected = _waiting = _wakeRequested = telemetry.IsListening = false;
            _inPass.Clear();

            // Whoever was entering enters without waiting, like the ones that were already in.
            _currentPass.TrySetResult();
            _nextPass.TrySetResult();
            _nextPass = NewSource();

            attempt = _attempt;
            everConnected = _everConnected;

            _attempt = NewSource();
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

        if (wasConnected)
        {
            telemetry.OnConnectionFailed(PostgresTelemetry.Listen, exception);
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

        // Only after the log: whoever is waiting goes on at once, and has to find the failure already there.
        if (attempt.TrySetException(exception))
        {
            _ = attempt.Task.Exception;
        }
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
            bool received;
            lock (_lock)
            {
                received = check.Received.Task.IsCompleted;
                telemetry.IsListening &= received;
            }

            if (!received)
            {
                PostgresLog.CheckNotReceived(logger);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    // Npgsql swallows what this throws, so every error is handled here.
    private void OnNotification(NotificationReassembler reassembler, PostgresReceiveTracker receives, string payload)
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
                        deliver(channel, envelope, receives);
                        break;
                }
            }
        }
        catch (InvalidDataException ex)
        {
            receives.Fail(PostgresTelemetry.InvalidMessage);
            PostgresLog.MessageDiscarded(logger, ex.Message.TrimEnd('.'));
        }
        catch (Exception ex)
        {
            reassembler.Reset();
            receives.Fail(PostgresTelemetry.GetErrorType(ex));
            PostgresLog.MessageFailed(logger, ex);
        }
        finally
        {
            receives.EndNotification();
        }
    }

    private void OnCheck(ReadOnlyMemory<byte> content)
    {
        var (sender, senderMode) = PostgresEnvelope.ReadCheck(content);
        if (sender == serverName)
        {
            bool received;
            lock (_lock)
            {
                // Late is still an answer: from here on, this server is known to hear.
                received = _check?.Received.TrySetResult() == true;
                telemetry.IsListening |= received && _connected;
            }

            if (received)
            {
                PostgresLog.CheckReceived(logger);
            }
        }
        else if (senderMode != (int)mode && _serversWithOtherMode.Add(sender))
        {
            PostgresLog.ChannelModeMismatch(logger, sender, (ChannelMode)senderMode, mode);
        }
    }

    private static TaskCompletionSource NewSource() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
