using System.Diagnostics.Metrics;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// The instruments, one set for all the hubs of a container. Each hub reports with its name in a tag.
internal sealed class PostgresMetrics
{
    private const string Prefix = "dotseal.signalr.postgresql.";

    // From a commit on the same machine up to the timeout of a batch.
    private static readonly double[] DurationBuckets = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30];

    private readonly Lock _lock = new();
    private readonly List<PostgresTelemetry> _hubs = [];

    public PostgresMetrics(IMeterFactory meterFactory)
        : this(meterFactory.Create(PostgresTelemetry.Name))
    {
    }

    private PostgresMetrics(Meter meter)
    {
        Meter = meter;
        SentMessages = meter.CreateCounter<long>(Prefix + "sent_messages", "{message}",
            "Number of messages that the application sent through the backplane.");
        ReceivedMessages = meter.CreateCounter<long>(Prefix + "received_messages", "{message}",
            "Number of messages that this server received from the backplane and finished processing or discarded. A failure to write to a client is only logged.");
        SendDuration = meter.CreateHistogram(Prefix + "send.duration", "s",
            "The time from queuing a message until PostgreSQL commits it or it fails.",
            advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = DurationBuckets });
        ConnectionFailures = meter.CreateCounter<long>(Prefix + "connection_failures", "{failure}",
            "Number of times a working connection to PostgreSQL failed.");

        // Read when the metrics are collected, so they are right even for whoever starts to collect later.
        meter.CreateObservableUpDownCounter(Prefix + "queued_sends", () => Observe(static hub => hub.QueuedSends), "{message}",
            "Number of messages waiting to be committed.");
        meter.CreateObservableUpDownCounter(Prefix + "queued_deliveries", () => Observe(static hub => hub.QueuedDeliveries), "{delivery}",
            "Number of received messages waiting for, or in, delivery to the clients of a channel.");
        meter.CreateObservableUpDownCounter(Prefix + "active_listeners", () => Observe(static hub => hub.IsListening ? 1 : 0), "{listener}",
            "Number of connections that are listening for messages: 1 or 0 for each hub.");
    }

    // For a hub registered without AddPostgres: the public constructor of the manager doesn't receive a factory.
    public static PostgresMetrics Shared { get; } = new(new Meter(PostgresTelemetry.Name));

    public Meter Meter { get; }

    public Counter<long> SentMessages { get; }

    public Counter<long> ReceivedMessages { get; }

    public Histogram<double> SendDuration { get; }

    public Counter<long> ConnectionFailures { get; }

    public void Add(PostgresTelemetry hub)
    {
        lock (_lock)
        {
            _hubs.Add(hub);
        }
    }

    public void Remove(PostgresTelemetry hub)
    {
        lock (_lock)
        {
            _hubs.Remove(hub);
        }
    }

    private Measurement<long>[] Observe(Func<PostgresTelemetry, long> read)
    {
        lock (_lock)
        {
            return [.. _hubs.Select(hub => new Measurement<long>(read(hub), hub.HubTag))];
        }
    }
}
