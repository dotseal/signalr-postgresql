namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// The wait between connection attempts: 250 ms, doubled after each one, with up to half of it taken off at random.
internal sealed class ReconnectDelay(TimeSpan maximum, TimeProvider timeProvider)
{
    private static readonly TimeSpan Initial = TimeSpan.FromMilliseconds(250);

    private TimeSpan _next = Initial;

    public Task WaitAsync(CancellationToken cancellationToken)
    {
        var delay = _next * (0.5 + (Random.Shared.NextDouble() / 2));
        _next = _next * 2 < maximum ? _next * 2 : maximum;
        return Task.Delay(delay, timeProvider, cancellationToken);
    }

    // Only a connection that proved useful restarts the wait; one that merely opened doesn't.
    public void Reset() => _next = Initial;
}
