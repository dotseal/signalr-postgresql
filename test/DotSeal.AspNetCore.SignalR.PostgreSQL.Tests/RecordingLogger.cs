using Microsoft.Extensions.Logging;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

internal sealed class RecordingLogger : ILogger
{
    private readonly Lock _lock = new();
    private readonly List<(int Id, LogLevel Level, string Message, Exception? Exception)> _entries = [];
    private TaskCompletionSource _added = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public IReadOnlyList<(int Id, LogLevel Level, string Message, Exception? Exception)> Entries
    {
        get
        {
            lock (_lock)
            {
                return [.. _entries];
            }
        }
    }

    // Runs on the thread that logs, which stops there while the test holds it.
    public Action<int>? Logging { get; set; }

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        Logging?.Invoke(eventId.Id);
        lock (_lock)
        {
            _entries.Add((eventId.Id, logLevel, formatter(state, exception), exception));
            _added.TrySetResult();
            _added = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }

    // Completes when the event has been logged this many times.
    public async Task WaitForAsync(int id, int count = 1)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (true)
        {
            Task added;
            lock (_lock)
            {
                if (_entries.Count(entry => entry.Id == id) >= count)
                {
                    return;
                }

                added = _added.Task;
            }

            try
            {
                await added.WaitAsync(timeout.Token);
            }
            catch (OperationCanceledException)
            {
                throw new TimeoutException($"Event {id} wasn't logged {count} times. Logged: {string.Join(", ", Entries.Select(entry => entry.Id))}.");
            }
        }
    }
}
