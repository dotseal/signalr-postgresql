using System.Security.Cryptography;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Sends one batch at a time, in order of arrival, over a connection of its own: one command, one transaction, with
// everything that arrived while the previous batch ran.
internal sealed class PostgresPublisher(NpgsqlDataSource dataSource, PostgresChannels channels, string serverName, ChannelMode mode,
    TimeProvider timeProvider) : IAsyncDisposable
{
    private const int MaxBatchLength = 1024 * 1024;

    private readonly CancellationTokenSource _stop = new();
    private readonly SemaphoreSlim _signal = new(0);
    private readonly ReconnectDelay _delay = new(TimeSpan.FromSeconds(1), timeProvider);

    // Guards the fields below. Nothing else is locked while it is held.
    private readonly Lock _lock = new();
    private readonly Queue<Item> _queue = new();
    private bool _wake;
    private PostgresCheck? _check;
    private Task? _loop;
    private bool _disposed;

    private ulong _lastId = BitConverter.ToUInt64(RandomNumberGenerator.GetBytes(sizeof(ulong)));

    public void Start()
    {
        lock (_lock)
        {
            StartCore();
        }
    }

    // Completes when the batch that carries the message commits. The server is the destination of an answer.
    public Task PublishAsync(IReadOnlyList<string> logicalChannels, ReadOnlyMemory<byte> content, string? destinationServer = null)
    {
        var item = new Item();
        foreach (var (channel, destinations) in channels.GroupByChannel(logicalChannels, destinationServer))
        {
            Add(item, channel, destinations, content);
        }

        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            // Nothing to send, as with an empty list of users: a batch with no channel would never complete it.
            if (item.Channels.Count == 0)
            {
                return Task.CompletedTask;
            }

            _queue.Enqueue(item);
            StartCore();
        }

        _signal.Release();
        return item.Committed.Task;
    }

    // The wake and the check aren't in the queue: they are marks that the next batch carries first, so they neither wait
    // for the queue nor fail with it.
    public void RequestWake()
    {
        lock (_lock)
        {
            _wake = true;
        }

        _signal.Release();
    }

    public void RequestCheck(PostgresCheck check)
    {
        lock (_lock)
        {
            _check = check;
        }

        _signal.Release();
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

        while (_queue.TryDequeue(out var item))
        {
            item.Committed.TrySetException(new ObjectDisposedException(nameof(PostgresPublisher)));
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
        while (!_stop.IsCancellationRequested)
        {
            NpgsqlConnection? connection = null;
            try
            {
                connection = await dataSource.OpenConnectionAsync(_stop.Token).ConfigureAwait(false);
                while (true)
                {
                    while (TakeBatch() is { } batch)
                    {
                        await SendAsync(connection, batch).ConfigureAwait(false);
                        _delay.Reset();
                    }

                    await _signal.WaitAsync(_stop.Token).ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // Whoever was in the batch has the error. The rest of the queue wasn't sent, so it waits for the next connection.
            }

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

    private Batch? TakeBatch()
    {
        var batch = new Batch();
        lock (_lock)
        {
            // What is left when it stops was never sent, and DisposeAsync tells whoever is waiting.
            if (_disposed)
            {
                return null;
            }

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
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. batch.Channels] });
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. batch.Payloads] });
            await command.ExecuteNonQueryAsync(_stop.Token).ConfigureAwait(false);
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

    private void Add(Item item, string channel, IReadOnlyList<string> destinations, ReadOnlyMemory<byte> content)
    {
        foreach (var payload in Split(destinations, content))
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

    private IReadOnlyList<string> Split(IReadOnlyList<string> destinations, ReadOnlyMemory<byte> content)
        => NotificationFormat.Split(new PostgresEnvelope(destinations, content).Write(), Interlocked.Increment(ref _lastId));

    private sealed class Item
    {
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
