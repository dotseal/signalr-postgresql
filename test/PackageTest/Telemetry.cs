// What an application that listens to the package gets, without a package to collect it. The names are written here, as they
// are in the application.
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;

internal sealed class Telemetry : IDisposable
{
    private const string Library = "DotSeal.AspNetCore.SignalR.PostgreSQL";
    private const string Hub = "Microsoft.AspNetCore.SignalR.Server";

    private readonly ConcurrentQueue<Activity> _spans = new();
    private readonly ConcurrentDictionary<string, double> _metrics = new();
    private readonly ActivityListener _activities;
    private readonly MeterListener _meters = new();

    public Telemetry()
    {
        _activities = new ActivityListener
        {
            ShouldListenTo = source => source.Name is Library or Hub or "Npgsql",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = _spans.Enqueue,
        };
        ActivitySource.AddActivityListener(_activities);
        _meters.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == Library)
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _meters.SetMeasurementEventCallback<long>((instrument, value, _, _) => _metrics.AddOrUpdate(instrument.Name, value, (_, sum) => sum + value));
        _meters.SetMeasurementEventCallback<double>((instrument, _, _, _) => _metrics.AddOrUpdate(instrument.Name, 1, (_, count) => count + 1));
        _meters.Start();
    }

    // Every message has its send inside the call to the hub, and every receive points to its send. With an earlier version on the
    // other side, what it sends has no trace, and is received without a link.
    public async Task CheckAsync(bool alone, TimeSpan limit)
    {
        using var timeout = new CancellationTokenSource(limit);
        while (Of(Library, ActivityKind.Consumer).Length < 2)
        {
            await Task.Delay(20, timeout.Token);
        }

        _meters.RecordObservableInstruments();
        var calls = Of(Hub, ActivityKind.Server).Select(call => call.SpanId).ToHashSet();
        var sends = Of(Library, ActivityKind.Producer).ToDictionary(send => send.SpanId);
        var receives = Of(Library, ActivityKind.Consumer);
        var commands = _spans.Where(span => span.Source.Name == "Npgsql" && !span.OperationName.StartsWith("CONNECT", StringComparison.Ordinal)).ToArray();
        Expect(sends.Values.All(send => calls.Contains(send.ParentSpanId)), "a send isn't inside its call");
        Expect(receives.All(receive => receive.ParentSpanId == default && receive.Links.All(link => sends.ContainsKey(link.Context.SpanId))), "a receive isn't a root linked to its send");
        Expect(receives.Any(receive => !receive.Links.Any()) == !alone, "only a message of the earlier version has no link");
        Expect(commands.Length > 0 && commands.All(command => sends.ContainsKey(command.ParentSpanId)), "an internal command was traced");
        Expect(_metrics.GetValueOrDefault("dotseal.signalr.postgresql.sent_messages") == sends.Count, "sent_messages is wrong");
        Expect(_metrics.GetValueOrDefault("dotseal.signalr.postgresql.send.duration") == sends.Count, "send.duration is wrong");
        Expect(_metrics.GetValueOrDefault("dotseal.signalr.postgresql.received_messages") >= 2, "received_messages is wrong");
        Expect(_metrics.GetValueOrDefault("dotseal.signalr.postgresql.active_listeners") == (alone ? 2 : 1), "active_listeners is wrong");
        Expect(_metrics.ContainsKey("dotseal.signalr.postgresql.queued_sends") && _metrics.ContainsKey("dotseal.signalr.postgresql.queued_deliveries"), "a queue is missing");
        Expect(!_metrics.ContainsKey("dotseal.signalr.postgresql.connection_failures"), "a connection failed");
    }

    public void Dispose()
    {
        _activities.Dispose();
        _meters.Dispose();
    }

    private Activity[] Of(string source, ActivityKind kind) => [.. _spans.Where(span => span.Source.Name == source && span.Kind == kind)];

    private static void Expect(bool condition, string problem)
    {
        if (!condition)
        {
            throw new InvalidOperationException("Telemetry: " + problem + ".");
        }
    }
}
