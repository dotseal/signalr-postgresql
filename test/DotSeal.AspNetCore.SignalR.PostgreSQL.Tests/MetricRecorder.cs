using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.Extensions.DependencyInjection;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// The metrics of one server, with a meter of its own, so that the tests that run at the same time don't mix.
internal sealed class MetricRecorder : IDisposable
{
    private const string Prefix = "dotseal.signalr.postgresql.";

    private readonly ServiceProvider _services = new ServiceCollection().AddMetrics().BuildServiceProvider();
    private readonly MeterListener _listener = new();
    private readonly ConcurrentQueue<Measurement> _measurements = new();

    public MetricRecorder()
    {
        Metrics = new PostgresMetrics(_services.GetRequiredService<IMeterFactory>());
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter == Metrics.Meter)
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => _measurements.Enqueue(new(instrument.Name, value, tags.ToArray())));
        _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => _measurements.Enqueue(new(instrument.Name, value, tags.ToArray())));
        _listener.Start();
    }

    public PostgresMetrics Metrics { get; }

    public IReadOnlyCollection<Measurement> All => _measurements;

    // One line for each set of tags, in order, such as "operation=send_all error.type=42501: 2". The hub is in all of them.
    public string[] Read(string name) => [.. _measurements
        .Where(measurement => measurement.Name == Prefix + name)
        .GroupBy(measurement => string.Join(' ', measurement.Tags.Where(tag => tag.Key != "dotseal.signalr.hub").Select(tag => $"{tag.Key.Replace(Prefix, "")}={tag.Value}")))
        .Select(group => $"{group.Key}: {(name == "send.duration" ? group.Count() : group.Sum(measurement => measurement.Value))}")
        .Order(StringComparer.Ordinal)];

    // What an observable instrument says now.
    public double Observe(string name)
    {
        var before = _measurements.Count;
        _listener.RecordObservableInstruments();
        return _measurements.Skip(before).Single(measurement => measurement.Name == Prefix + name).Value;
    }

    public Task WaitAsync(string name, params string[] expected) => WaitAsync(() => Read(name), expected);

    public static async Task WaitAsync(Func<string[]> read, string[] expected)
    {
        try
        {
            await TestBus.WaitUntilAsync(() => read().SequenceEqual(expected));
        }
        catch (OperationCanceledException)
        {
            Xunit.Assert.Equal(expected, read());
        }
    }

    public void Dispose()
    {
        _listener.Dispose();
        _services.Dispose();
    }

    internal sealed record Measurement(string Name, double Value, KeyValuePair<string, object?>[] Tags);
}
