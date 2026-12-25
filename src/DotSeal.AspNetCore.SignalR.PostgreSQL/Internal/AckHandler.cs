// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System.Collections.Concurrent;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

internal sealed class AckHandler : IDisposable
{
    private readonly ConcurrentDictionary<int, AckInfo> _acks = new ConcurrentDictionary<int, AckInfo>();
    private readonly TimeProvider _timeProvider;
    private readonly ITimer _timer;
    private readonly TimeSpan _ackInterval = TimeSpan.FromSeconds(5);
    private readonly Lock _lock = new();
    private bool _disposed;

    public AckHandler(TimeProvider timeProvider)
    {
        _timeProvider = timeProvider;

        // Don't capture the current ExecutionContext and its AsyncLocals onto the timer
        using (ExecutionContext.SuppressFlow())
        {
            _timer = timeProvider.CreateTimer(state => ((AckHandler)state!).CheckAcks(), state: this, dueTime: _ackInterval, period: _ackInterval);
        }
    }

    // Without a deadline until StartTimeout.
    public Task CreateAck(int id)
    {
        lock (_lock)
        {
            if (_disposed)
            {
                // The original returns a completed task, which here would say that the other server answered.
                return Task.FromCanceled(new CancellationToken(canceled: true));
            }

            return _acks.GetOrAdd(id, _ => new AckInfo()).Tcs.Task;
        }
    }

    // Called when the request commits: a slow database doesn't spend the time of whoever answers.
    public void StartTimeout(int id, TimeSpan timeout)
    {
        if (_acks.TryGetValue(id, out var ack))
        {
            ack.StartTimeout(_timeProvider.GetTimestamp(), timeout);
        }
    }

    public void TriggerAck(int id)
    {
        if (_acks.TryRemove(id, out var ack))
        {
            ack.Tcs.TrySetResult();
        }
    }

    // Returns false when it was already answered or canceled.
    public bool RemoveAck(int id) => _acks.TryRemove(id, out _);

    private void CheckAcks()
    {
        if (_disposed)
        {
            return;
        }

        foreach (var pair in _acks)
        {
            if (pair.Value.IsExpired(_timeProvider))
            {
                if (_acks.TryRemove(pair.Key, out var ack))
                {
                    ack.Tcs.TrySetCanceled();
                }
            }
        }
    }

    public void Dispose()
    {
        lock (_lock)
        {
            _disposed = true;

            _timer.Dispose();

            foreach (var pair in _acks)
            {
                if (_acks.TryRemove(pair.Key, out var ack))
                {
                    ack.Tcs.TrySetCanceled();
                }
            }
        }
    }

    private sealed class AckInfo
    {
        private readonly Lock _lock = new();
        private (long Started, TimeSpan Timeout)? _deadline;

        public TaskCompletionSource Tcs { get; } = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public void StartTimeout(long started, TimeSpan timeout)
        {
            lock (_lock)
            {
                _deadline = (started, timeout);
            }
        }

        public bool IsExpired(TimeProvider timeProvider)
        {
            lock (_lock)
            {
                return _deadline is { } deadline && timeProvider.GetElapsedTime(deadline.Started) > deadline.Timeout;
            }
        }
    }
}
