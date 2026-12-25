namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// Records every timer. The short ones, which are the waits between connections, fire at once; the long ones fire when
// the test says so, and the periodic ones when it advances the clock.
internal sealed class ManualTimeProvider : TimeProvider
{
    private readonly Lock _lock = new();
    private readonly List<TimeSpan> _delays = [];
    private readonly List<ManualTimer> _pending = [];
    private readonly List<ManualTimer> _periodic = [];
    private long _timestamp;
    private bool _holdDelays;

    public override long GetTimestamp() => Interlocked.Read(ref _timestamp);

    // While it is held, a short timer waits for FirePending too: the time between two connections doesn't pass.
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

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new ManualTimer(this, callback, state);
        if (period != Timeout.InfiniteTimeSpan && period != TimeSpan.Zero)
        {
            lock (_lock)
            {
                _periodic.Add(timer);
            }
        }
        else if (dueTime <= TimeSpan.FromSeconds(5) && !HoldDelays)
        {
            lock (_lock)
            {
                _delays.Add(dueTime);
            }

            ThreadPool.QueueUserWorkItem(_ => callback(state));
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

    public void FirePending()
    {
        ManualTimer[] timers;
        lock (_lock)
        {
            timers = [.. _pending];
            _pending.Clear();
        }

        foreach (var timer in timers)
        {
            timer.Fire();
        }
    }

    private sealed class ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state) : ITimer
    {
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
