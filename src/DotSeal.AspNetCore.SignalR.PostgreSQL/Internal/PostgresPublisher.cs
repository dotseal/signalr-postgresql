using System.Security.Cryptography;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Sends one batch at a time, in order of arrival, over a connection of its own: one command, one transaction, with
// everything that arrived while the previous batch ran.
internal sealed class PostgresPublisher(NpgsqlDataSource dataSource, PostgresChannels channels, string serverName, ChannelMode mode,
    ILogger logger, TimeProvider timeProvider)
{
    private const int MaxBatchLength = 1024 * 1024;
    private const int DefaultBatchTimeoutSeconds = 30;
    private static readonly TimeSpan MaxQueueTime = TimeSpan.FromSeconds(5);

    private readonly CancellationTokenSource _stop = new();
    private readonly SemaphoreSlim _signal = new(0);
    private readonly ReconnectDelay _delay = new(TimeSpan.FromSeconds(1), timeProvider);

    // Guards the fields below. Nothing else is locked while it is held.
    private readonly Lock _lock = new();
    private readonly Queue<Item> _queue = new();
    private bool _signaled;
    private bool _wake;
    private PostgresCheck? _check;
    private Task? _loop;
    private bool _completed;
    private bool _disposed;

    // Used only by the loop.
    private bool _failing;

    private ulong _lastId = BitConverter.ToUInt64(RandomNumberGenerator.GetBytes(sizeof(ulong)));

    // Without anything to send for this long, a probe checks the connection.
    internal TimeSpan IdleTimeout { get; init; } = TimeSpan.FromSeconds(30);

    // For tests: runs each time the loop is about to wait.
    internal Action? BeforeWait { get; set; }

    public void Start()
    {
        lock (_lock)
        {
            StartCore();
        }
    }

    // Completes when the batch that carries the message commits. The server is the destination of an answer.
    public Task PublishAsync(IReadOnlyList<string> logicalChannels, ReadOnlyMemory<byte> content, string? destinationServer = null,
        PostgresReceiptRequest? receipt = null)
    {
        var item = new Item(timeProvider.GetTimestamp());
        foreach (var (channel, destinations) in channels.GroupByChannel(logicalChannels, destinationServer))
        {
            Add(item, channel, destinations, content, receipt);
        }

        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_completed, this);

            // Nothing to send, as with an empty list of users: a batch with no channel would never complete it.
            if (item.Channels.Count == 0)
            {
                return Task.CompletedTask;
            }

            _queue.Enqueue(item);
            StartCore();
            Signal();
        }

        return item.Committed.Task;
    }

    // The wake and the check aren't in the queue: they are marks that the next batch carries first, so they neither wait
    // for the queue nor fail with it.
    public void RequestWake()
    {
        lock (_lock)
        {
            _wake = true;
            Signal();
        }
    }

    public void RequestCheck(PostgresCheck check)
    {
        lock (_lock)
        {
            _check = check;
            Signal();
        }
    }

    public void CancelCheck(PostgresCheck check)
    {
        lock (_lock)
        {
            check.Canceled = true;
            if (_check == check)
            {
                _check = null;
            }
        }
    }

    // Sends what is in the queue until the deadline, and what is left fails. The batch in flight isn't cut: it can still
    // commit, so whoever is in it gets its own result, even after this returns.
    public async Task StopAsync(Task deadline)
    {
        Task loop;
        bool empty;
        lock (_lock)
        {
            _completed = true;
            loop = _loop ?? Task.CompletedTask;
            empty = _queue.Count == 0;
        }

        if (!empty)
        {
            await Task.WhenAny(loop, deadline).ConfigureAwait(false);
        }

        Item[] left;
        lock (_lock)
        {
            _disposed = true;
            left = [.. _queue];
            _queue.Clear();
        }

        foreach (var item in left)
        {
            item.Committed.TrySetException(new ObjectDisposedException(GetType().FullName));
        }

        _ = PostgresSession.CancelAsync(_stop, logger);
        await Task.WhenAny(loop, deadline).ConfigureAwait(false);
    }

    private bool IsFinished()
    {
        lock (_lock)
        {
            return _disposed || (_completed && _queue.Count == 0);
        }
    }

    // One signal is enough for everything that arrives until the loop takes it.
    private void Signal()
    {
        if (!_signaled)
        {
            _signaled = true;
            _signal.Release();
        }
    }

    private void StartCore()
    {
        if (_loop is null && !_disposed)
        {
            // Outside the caller's context: inside its TransactionScope, the messages would wait for its commit.
            using (ExecutionContext.SuppressFlow())
            {
                _loop = Task.Run(RunAsync);
            }
        }
    }

    private async Task RunAsync()
    {
        while (!IsFinished())
        {
            PostgresSession? session = null;
            var confirmed = false;
            var probing = false;
            Exception? failure = null;
            try
            {
                var connection = await dataSource.OpenConnectionAsync(_stop.Token).ConfigureAwait(false);
                session = new PostgresSession(dataSource, connection, listens: false, timeProvider);
                while (!IsFinished())
                {
                    while (TakeBatch() is { } batch)
                    {
                        await SendAsync(connection, batch).ConfigureAwait(false);
                        confirmed = true;
                        OnConfirmed();
                    }

                    if (IsFinished())
                    {
                        break;
                    }

                    BeforeWait?.Invoke();
                    if (!await _signal.WaitAsync(IdleTimeout, _stop.Token).ConfigureAwait(false))
                    {
                        probing = true;
                        await session.ProbeAsync(_stop.Token).ConfigureAwait(false);
                        probing = false;
                    }
                }
            }
            catch (Exception ex)
            {
                failure = ex;
            }

            // Only the stop cancels, and never a batch.
            if (failure is OperationCanceledException)
            {
                failure = null;
            }

            if (session is not null)
            {
                await session.ReleaseAsync(failed: failure is not null).ConfigureAwait(false);
            }

            if (failure is not null)
            {
                OnFailed(failure, idle: probing);
                if (!probing)
                {
                    FailQueue(failure, opened: session is not null, confirmed);
                }
            }

            if (!IsFinished())
            {
                await _delay.WaitAsync(_stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }

    private void OnConfirmed()
    {
        // Only here: a connection that merely opened can fail every batch, as when the role can't call pg_notify.
        _delay.Reset();
        if (_failing)
        {
            _failing = false;
            PostgresLog.PublishRestored(logger);
        }
    }

    // Once when it starts, not at every attempt: a batch with only the check or the wake has no caller to tell.
    private void OnFailed(Exception exception, bool idle)
    {
        if (_failing || idle)
        {
            PostgresLog.PublishRetryFailed(logger, exception);
            return;
        }

        _failing = true;
        PostgresLog.PublishFailed(logger, (exception as NpgsqlException)?.SqlState, exception);
    }

    // Whoever was in the batch already has the error. The rest wasn't sent, so sending it later duplicates nothing, and
    // it waits for the next connection. But not forever, nor through one command timeout after another.
    private void FailQueue(Exception exception, bool opened, bool confirmed)
    {
        var all = opened && exception is NpgsqlException { InnerException: TimeoutException };
        if (confirmed && !all)
        {
            return;
        }

        List<Item> failed = [];
        lock (_lock)
        {
            while (_queue.TryPeek(out var item) && (all || timeProvider.GetElapsedTime(item.Enqueued) >= MaxQueueTime))
            {
                failed.Add(_queue.Dequeue());
            }
        }

        foreach (var item in failed)
        {
            item.Committed.TrySetException(exception);
        }
    }

    private Batch? TakeBatch()
    {
        var batch = new Batch();
        lock (_lock)
        {
            _signaled = _signal.CurrentCount > 0;

            if (_wake)
            {
                _wake = false;
                batch.Wake = true;
                Add(batch, PostgresChannels.Wake, ReadOnlyMemory<byte>.Empty);
            }

            if (_check is not null)
            {
                batch.Check = _check;
                _check = null;
                Add(batch, PostgresChannels.Check, PostgresEnvelope.WriteCheck(serverName, mode));
            }

            // A message above the limit goes alone.
            var length = 0L;
            while (_queue.TryPeek(out var item) && (batch.Items.Count == 0 || length + item.Length <= MaxBatchLength))
            {
                _queue.Dequeue();
                length += item.Length;
                batch.Items.Add(item);
                batch.Channels.AddRange(item.Channels);
                batch.Payloads.AddRange(item.Payloads);
            }
        }

        return batch.Channels.Count == 0 ? null : batch;
    }

    private async Task SendAsync(NpgsqlConnection connection, Batch batch)
    {
        try
        {
            using var command = new NpgsqlCommand("SELECT count(pg_notify(c, p)) FROM unnest($1, $2) AS t(c, p)", connection);
            if (command.CommandTimeout == 0)
            {
                // Zero is no timeout, and the timeout is what stops the queue from waiting for a server that doesn't answer.
                command.CommandTimeout = DefaultBatchTimeoutSeconds;
            }

            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. batch.Channels] });
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. batch.Payloads] });
            await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The marks go again with the next connection, unless a newer one took their place.
            lock (_lock)
            {
                _wake |= batch.Wake;
                if (batch.Check is { Canceled: false })
                {
                    _check ??= batch.Check;
                }
            }

            foreach (var item in batch.Items)
            {
                item.Committed.TrySetException(ex);
            }

            throw;
        }

        // Only what this batch carried is done. A wake requested while it was in flight stays for the next one: the
        // listener can receive this one and go back to waiting before the commit is seen here.
        batch.Check?.Committed.TrySetResult();
        foreach (var item in batch.Items)
        {
            item.Committed.TrySetResult();
        }
    }

    private void Add(Item item, string channel, IReadOnlyList<string> destinations, ReadOnlyMemory<byte> content, PostgresReceiptRequest? receipt)
    {
        foreach (var payload in Split(destinations, content, receipt))
        {
            item.Channels.Add(channel);
            item.Payloads.Add(payload);
            item.Length += payload.Length;
        }
    }

    private void Add(Batch batch, string logicalChannel, ReadOnlyMemory<byte> content)
    {
        batch.Channels.Add(channels.GetChannel(logicalChannel));
        batch.Payloads.Add(Split([logicalChannel], content)[0]);
    }

    private IReadOnlyList<string> Split(IReadOnlyList<string> destinations, ReadOnlyMemory<byte> content, PostgresReceiptRequest? receipt = null)
        => NotificationFormat.Split(new PostgresEnvelope(destinations, content, receipt).Write(), Interlocked.Increment(ref _lastId));

    private sealed class Item(long enqueued)
    {
        public long Enqueued { get; } = enqueued;

        public List<string> Channels { get; } = [];

        public List<string> Payloads { get; } = [];

        public long Length { get; set; }

        public TaskCompletionSource Committed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class Batch
    {
        public List<string> Channels { get; } = [];

        public List<string> Payloads { get; } = [];

        public List<Item> Items { get; } = [];

        public bool Wake { get; set; }

        public PostgresCheck? Check { get; set; }
    }
}

// One connection's proof that it hears its own server.
internal sealed class PostgresCheck
{
    public TaskCompletionSource Committed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public TaskCompletionSource Received { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public bool Canceled { get; set; }
}
