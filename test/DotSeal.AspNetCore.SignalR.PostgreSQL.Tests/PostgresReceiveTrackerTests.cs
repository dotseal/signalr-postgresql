using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// When a receive ends, step by step. Each channel that accepts a copy delivers it at once, which is the worst case.
public sealed class PostgresReceiveTrackerTests : IDisposable
{
    private readonly MetricRecorder _metrics = new();
    private readonly PostgresTelemetry _telemetry;
    private readonly PostgresReceiveTracker _receives;

    public PostgresReceiveTrackerTests()
    {
        _telemetry = new PostgresTelemetry(_metrics.Metrics, "TestHub", new RecordingLogger());
        _receives = new PostgresReceiveTracker(_telemetry);
    }

    public void Dispose()
    {
        _telemetry.Dispose();
        _metrics.Dispose();
    }

    [Fact]
    public void CopiesReadInAWaitAreOneReceiveThatEndsWhenNothingIsLeft()
    {
        _receives.BeginWait();
        Assert.True(Deliver("1", "group:a"));
        _receives.BeginWait();
        Assert.True(Deliver("1", "group:b"));
        var held = _receives.BeginWait();
        AssertReceived();

        _receives.ReleaseIfHeld(held);

        AssertReceived("operation=send_group: 1");
    }

    [Fact]
    public void AnotherIdentifierEndsTheReceive()
    {
        _receives.BeginWait();
        Deliver("1", "group:a");

        _receives.Start("2");

        AssertReceived("operation=send_group: 1");
    }

    // Before LISTEN, UNLISTEN and the probe, and at the end of the loop.
    [Fact]
    public void ACommandEndsTheReceiveAndHoldsNoOther()
    {
        _receives.BeginWait();
        Deliver("1", "group:a");
        _receives.EndWait();
        AssertReceived("operation=send_group: 1");

        Deliver("2", "group:a");

        AssertReceived("operation=send_group: 2");
    }

    [Fact]
    public void CopyThatComesAfterTheEndIsntCountedAgain()
    {
        Assert.True(Deliver("1", "group:a"));

        Assert.False(Deliver("1", "group:b"));
        _receives.Fail("1", PostgresTelemetry.InvalidMessage);

        AssertReceived("operation=send_group: 1");
    }

    // The wait goes on reading in another thread while the loop finds out that it didn't end at once.
    [Fact]
    public void LettingGoOfAReceiveKeepsTheOneThatCameMeanwhile()
    {
        _receives.BeginWait();
        Deliver("1", "group:a");
        var held = _receives.BeginWait();
        Deliver("2", "group:a");
        AssertReceived("operation=send_group: 1");

        _receives.ReleaseIfHeld(held);

        AssertReceived("operation=send_group: 1");
        Assert.True(Deliver("2", "group:b"));
    }

    [Fact]
    public void ReceiveHasTheFirstFailureOfItsChannels()
    {
        _receives.BeginWait();
        _receives.Start("1");
        var first = _receives.Accept("group:a", Envelope("group:a"))!;
        var second = _receives.Accept("group:b", Envelope("group:b"))!;
        second.Fail("second");
        first.Fail("first");
        _receives.Fail("1", PostgresTelemetry.InvalidMessage);
        first.Release();
        second.Release();

        _receives.EndWait();

        AssertReceived("operation=send_group error.type=second: 1");
        Assert.False(first.TryHold());
    }

    [Fact]
    public void DiscardedMessageCountsOnceForAllItsCopies()
    {
        _receives.Fail("1", PostgresTelemetry.UnsupportedVersion);
        _receives.Fail("1", PostgresTelemetry.UnsupportedVersion);
        _receives.Fail("2", PostgresTelemetry.UnsupportedVersion);
        _receives.Fail(id: null, PostgresTelemetry.InvalidMessage);
        _receives.Fail(id: null, PostgresTelemetry.InvalidMessage);

        AssertReceived("error.type=invalid_message: 2", "error.type=unsupported_version: 2");
    }

    // Returns whether the channel is part of the receive.
    private bool Deliver(string id, string channel)
    {
        _receives.Start(id);
        var receive = _receives.Accept(channel, Envelope(channel));
        receive?.Release();
        _receives.EndNotification();
        return receive is not null;
    }

    private static PostgresEnvelope Envelope(string channel) => new([channel], new byte[] { 1 });

    private void AssertReceived(params string[] expected) => Assert.Equal(expected, _metrics.Read("received_messages"));
}
