namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// Records every timer. The ones under 5 seconds, which are the waits between connections, fire at once; the others, which
// are deadlines, fire when the test says so, and the periodic ones when it advances the clock.
internal sealed class ManualTimeProvider : TimeProvider
{
    private static readonly TimeSpan MaxDelay = TimeSpan.FromSeconds(5);

    private readonly Lock _lock = new();
    private readonly List<TimeSpan> _delays = [];
    private readonly List<ManualTimer> _pending = [];
    private readonly List<ManualTimer> _periodic = [];
    private long _timestamp;
    private bool _holdDelays;

    public override long GetTimestamp() => Interlocked.Read(ref _timestamp);

    // While it is held, a short timer waits for FireDelays or FirePending: the time between two connections doesn't pass.
    public bool HoldDelays
    {
        get => Volatile.Read(ref _holdDelays);
        set => Volatile.Write(ref _holdDelays, value);
    }

    public IReadOnlyList<TimeSpan> Delays
    {
        get
        {
            lock (_lock)
            {
                return [.. _delays];
            }
        }
    }

    public int Pending
    {
        get
        {
            lock (_lock)
            {
                return _pending.Count;
            }
        }
    }

    // The waits between connections that HoldDelays is holding.
    public int HeldDelays
    {
        get
        {
            lock (_lock)
            {
                return _pending.Count(timer => timer.DueTime < MaxDelay);
            }
        }
    }

    // Until this many deadlines of this length are running.
    public async Task WaitForPendingAsync(TimeSpan dueTime, int count = 1)
    {
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (PendingOf(dueTime) != count)
        {
            await Task.Delay(5, limit.Token);
        }
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new ManualTimer(this, callback, state, dueTime);
        if (period != Timeout.InfiniteTimeSpan && period != TimeSpan.Zero)
        {
            lock (_lock)
            {
                _periodic.Add(timer);
            }
        }
        else if (dueTime < MaxDelay)
        {
            var fire = false;
            lock (_lock)
            {
                _delays.Add(dueTime);
                fire = !HoldDelays;
                if (!fire)
                {
                    _pending.Add(timer);
                }
            }

            if (fire)
            {
                ThreadPool.QueueUserWorkItem(_ => callback(state));
            }
        }
        else
        {
            lock (_lock)
            {
                _pending.Add(timer);
            }
        }

        return timer;
    }

    public void Advance(TimeSpan time)
    {
        Interlocked.Add(ref _timestamp, (long)(time.TotalSeconds * TimestampFrequency));
        ManualTimer[] timers;
        lock (_lock)
        {
            timers = [.. _periodic];
        }

        foreach (var timer in timers)
        {
            timer.Fire();
        }
    }

    public void FirePending(TimeSpan? dueTime = null) => Fire(timer => dueTime is null || timer.DueTime == dueTime);

    // For a deadline that starts after another of the same length: the timer of the first can still be here when it ends.
    public async Task FireUntilAsync(TimeSpan dueTime, Func<bool> done)
    {
        using var limit = new CancellationTokenSource(TestBus.Limit);
        while (!done())
        {
            FirePending(dueTime);
            await Task.Delay(5, limit.Token);
        }
    }

    // For what stops with this clock: its deadline only expires when someone fires it.
    public async Task ExpireStopAsync(Task stop)
    {
        while (!stop.IsCompleted)
        {
            FirePending(MaxDelay);
            await Task.WhenAny(stop, Task.Delay(5));
        }

        await stop;
    }

    public void FireDelays() => Fire(timer => timer.DueTime < MaxDelay);

    private void Fire(Predicate<ManualTimer> match)
    {
        ManualTimer[] timers;
        lock (_lock)
        {
            timers = [.. _pending.Where(timer => match(timer))];
            _pending.RemoveAll(timers.Contains);
        }

        foreach (var timer in timers)
        {
            timer.Fire();
        }
    }

    private int PendingOf(TimeSpan dueTime)
    {
        lock (_lock)
        {
            return _pending.Count(timer => timer.DueTime == dueTime);
        }
    }

    private sealed class ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state, TimeSpan dueTime) : ITimer
    {
        public TimeSpan DueTime => dueTime;

        public void Fire() => callback(state);

        public bool Change(TimeSpan dueTime, TimeSpan period) => true;

        public void Dispose()
        {
            lock (owner._lock)
            {
                owner._pending.Remove(this);
                owner._periodic.Remove(this);
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
