using System.Collections.Concurrent;
using System.Diagnostics;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// The call to a hub method, with everything that belongs to its trace or is linked to it. Nothing else is sampled, so the
// tests that run at the same time don't see each other.
internal sealed class TraceRecorder : IDisposable
{
    public const string Library = "DotSeal.AspNetCore.SignalR.PostgreSQL";

    private readonly Activity? _previous = Activity.Current;
    private readonly ConcurrentQueue<Activity> _stopped = new();
    private readonly ActivityListener _listener;

    public TraceRecorder()
    {
        Activity.Current = null;
        Call = new Activity("hub call").SetIdFormat(ActivityIdFormat.W3C);
        Call.ActivityTraceFlags = ActivityTraceFlags.Recorded;
        Call.Start();
        _listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name is Library or "Npgsql",
            Sample = (ref ActivityCreationOptions<ActivityContext> options) => IsOurs(options.Parent, options.Links)
                ? ActivitySamplingResult.AllDataAndRecorded
                : ActivitySamplingResult.None,
            ActivityStopped = activity =>
            {
                if (IsOurs(activity))
                {
                    _stopped.Enqueue(activity);
                }
            },
        };
        ActivitySource.AddActivityListener(_listener);
    }

    public Activity Call { get; }

    public IReadOnlyList<Activity> Sends => [.. Of(ActivityKind.Producer)];

    public IReadOnlyList<Activity> Receives => [.. Of(ActivityKind.Consumer)];

    // The commands that Npgsql ran inside this trace.
    public IReadOnlyList<Activity> Commands => [.. _stopped.Where(activity => activity.Source.Name == "Npgsql")];

    public async Task<Activity> WaitForReceiveAsync() => (await WaitForReceivesAsync(1))[0];

    public async Task<IReadOnlyList<Activity>> WaitForReceivesAsync(int count)
    {
        await TestBus.WaitUntilAsync(() => Receives.Count >= count);
        return Receives;
    }

    public void Dispose()
    {
        _listener.Dispose();
        Call.Dispose();
        Activity.Current = _previous;
    }

    public bool IsOurs(Activity activity) => IsOurs(new ActivityContext(activity.TraceId, default, default), activity.Links);

    public bool IsOurs(ActivityContext parent, IEnumerable<ActivityLink>? links)
        => parent.TraceId == Call.TraceId || links?.Any(link => link.Context.TraceId == Call.TraceId) == true;

    private IEnumerable<Activity> Of(ActivityKind kind) => _stopped.Where(activity => activity.Source.Name == Library && activity.Kind == kind);
}
