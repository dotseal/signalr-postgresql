using System.Diagnostics;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// One message on this server, from the first channel that accepts it until the last one has delivered it. Whoever holds it
// keeps it open: the listening loop, and each channel.
internal sealed class PostgresReceive(PostgresTelemetry telemetry, string? operation, Activity? activity)
{
    private int _holders = 1;
    private string? _error;

    public Activity? Activity => activity;

    // Returns false when it has already ended.
    public bool TryHold()
    {
        var holders = Volatile.Read(ref _holders);
        while (holders > 0)
        {
            var seen = Interlocked.CompareExchange(ref _holders, holders + 1, holders);
            if (seen == holders)
            {
                return true;
            }

            holders = seen;
        }

        return false;
    }

    // The first failure is the one that counts.
    public void Fail(string error) => Interlocked.CompareExchange(ref _error, error, null);

    public void Release()
    {
        if (Interlocked.Decrement(ref _holders) == 0)
        {
            telemetry.OnReceiveEnded(operation, activity, Volatile.Read(ref _error));
        }
    }
}

// Joins the copies of a message, which arrive one after the other with the same identifier, in one receive. One for each
// connection that listens. The notifications come one at a time, but the loop lets go of a receive from another thread.
internal sealed class PostgresReceiveTracker(PostgresTelemetry telemetry)
{
    private readonly Lock _lock = new();
    private string? _id;
    private PostgresReceive? _receive;
    private bool _accepted;
    private bool _discarded;
    private bool _holding;
    private bool _waiting;

    // The first part of a message or of another copy of it.
    public void Start(string id)
    {
        PostgresReceive? released;
        lock (_lock)
        {
            if (id == _id)
            {
                return;
            }

            released = LetGo();
            _id = id;
            _receive = null;
            _accepted = _discarded = false;
        }

        released?.Release();
    }

    // For a channel that accepted the message. Null when nobody would see it, or when it comes after the end.
    public PostgresReceive? Accept(string channel, in PostgresEnvelope envelope)
    {
        lock (_lock)
        {
            if (!_accepted)
            {
                _accepted = true;
                _receive = telemetry.StartReceive(channel, envelope);
                _holding = _receive is not null;
            }

            return _receive?.TryHold() == true ? _receive : null;
        }
    }

    // Once for each message, whatever the number of copies or of channels.
    public void Fail(string? id, string error)
    {
        if (id is not null)
        {
            Start(id);
        }

        lock (_lock)
        {
            if (id is not null && _accepted)
            {
                _receive?.Fail(error);
                return;
            }

            if (id is not null && _discarded)
            {
                return;
            }

            _discarded |= id is not null;
        }

        telemetry.OnReceiveEnded(operation: null, activity: null, error);
    }

    // For what fails after the message was put together.
    public void Fail(string error) => Fail(_id, error);

    // Outside a wait, such as during a LISTEN, a receive isn't held for the next copy: the command can take 30 seconds.
    public void EndNotification()
    {
        PostgresReceive? released;
        lock (_lock)
        {
            released = _waiting ? null : LetGo();
        }

        released?.Release();
    }

    // Returns what is held now, for ReleaseIfHeld.
    public PostgresReceive? BeginWait()
    {
        lock (_lock)
        {
            _waiting = true;
            return _holding ? _receive : null;
        }
    }

    // There was nothing left to read. Another message can have arrived meanwhile, and that one stays.
    public void ReleaseIfHeld(PostgresReceive? receive)
    {
        PostgresReceive? released;
        lock (_lock)
        {
            released = receive is not null && receive == _receive ? LetGo() : null;
        }

        released?.Release();
    }

    // Before a command, and at the end of the loop.
    public void EndWait()
    {
        PostgresReceive? released;
        lock (_lock)
        {
            _waiting = false;
            released = LetGo();
        }

        released?.Release();
    }

    private PostgresReceive? LetGo()
    {
        var held = _holding ? _receive : null;
        _holding = false;
        return held;
    }
}
