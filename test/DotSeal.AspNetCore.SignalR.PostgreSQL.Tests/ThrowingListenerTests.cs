using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Threading.Channels;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.Extensions.Logging;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public sealed class DedicatedThrowingListenerTests(PostgresFixture postgres) : ThrowingListenerTests(postgres, ChannelMode.Dedicated);

[Collection(PostgresCollection.Name)]
public sealed class SharedThrowingListenerTests(PostgresFixture postgres) : ThrowingListenerTests(postgres, ChannelMode.Shared);

// .NET runs the listeners of the application inside the calls of the library, and lets what they throw come back.
public abstract class ThrowingListenerTests(PostgresFixture postgres, ChannelMode mode)
{
    private readonly string _prefix = Guid.NewGuid().ToString("N");

    [Theory]
    [InlineData("sample", 0)]
    [InlineData("start", 3)]
    [InlineData("stop", 3)]
    public async Task ListenerOfTheTracesDoesntStopTheMessages(string callback, int spans)
    {
        await using var bus = new TestBus(postgres, _prefix, mode);
        var received = bus.Subscribe("group:a");
        await bus.ConnectAsync();
        using var trace = new TraceRecorder();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == PostgresTelemetry.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
            {
                ThrowIf("sample", trace.IsOurs(options.Parent, options.Links));
                return ActivitySamplingResult.None;
            },
            ActivityStarted = activity => ThrowIf("start", trace.IsOurs(activity)),
            ActivityStopped = activity => ThrowIf("stop", trace.IsOurs(activity)),
        };
        ActivitySource.AddActivityListener(listener);

        await SendAndReceiveAsync(bus, received);

        await TestBus.WaitUntilAsync(() => bus.Metrics.Observe("queued_deliveries") == 0);
        await bus.Metrics.WaitAsync("received_messages", "operation=send_group: 3");

        // A receive is counted before its span ends.
        var receives = await trace.WaitForReceivesAsync(spans);
        Assert.Equal(spans, trace.Sends.Count);
        Assert.Equal(trace.Sends.Select(send => send.SpanId), receives.Select(receive => Assert.Single(receive.Links).Context.SpanId));
        await AssertWarnedOnceAsync(bus);

        void ThrowIf(string current, bool ours)
        {
            if (current == callback && ours)
            {
                throw new InvalidOperationException("listener of the application");
            }
        }
    }

    // Also when a connection is lost: both loops count it before they connect again.
    [Fact]
    public async Task ListenerOfTheMetricsDoesntStopTheMessages()
    {
        await using var bus = new TestBus(postgres, _prefix, mode);
        var received = bus.Subscribe("group:a");
        await bus.ConnectAsync();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter == bus.Metrics.Metrics.Meter && !instrument.IsObservable)
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((_, _, _, _) => throw new InvalidOperationException("listener of the application"));
        listener.SetMeasurementEventCallback<double>((_, _, _, _) => throw new InvalidOperationException("listener of the application"));
        listener.Start();

        await SendAndReceiveAsync(bus, received);
        Assert.Equal(["operation=send_group: 3"], bus.Metrics.Read("sent_messages"));

        await postgres.TerminateAsync(bus.ListenerProcessId);
        await bus.Logger.WaitForAsync(20, 2);
        await postgres.TerminateAsync(bus.PublisherProcessId);
        await Assert.ThrowsAnyAsync<Exception>(() => bus.Bus.PublishAsync(["group:a"], new byte[] { 0 }).WaitAsync(TestBus.Limit));
        await SendAndReceiveAsync(bus, received);
        await AssertWarnedOnceAsync(bus);
    }

    private static async Task SendAndReceiveAsync(TestBus bus, ChannelReader<byte[]> received)
    {
        for (byte i = 1; i <= 3; i++)
        {
            await bus.Bus.PublishAsync(["group:a"], new[] { i }, PostgresOperations.SendGroup).WaitAsync(TestBus.Limit);
            Assert.Equal([i], await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit));
        }
    }

    // A send and a receive can fail at the same time on two threads, so the warning isn't always the first one in the log.
    private static async Task AssertWarnedOnceAsync(TestBus bus)
    {
        await bus.Logger.WaitForAsync(28, 2);
        await TestBus.WaitUntilAsync(() => bus.Logger.Entries.Any(entry => entry is { Id: 28, Level: LogLevel.Warning }));
        var entries = bus.Logger.Entries.Where(entry => entry.Id == 28).ToArray();
        Assert.Single(entries, entry => entry.Level == LogLevel.Warning);
        Assert.All(entries, entry => Assert.True(entry.Level is LogLevel.Warning or LogLevel.Debug));
        Assert.All(entries, entry => Assert.IsType<InvalidOperationException>(entry.Exception));
    }
}
