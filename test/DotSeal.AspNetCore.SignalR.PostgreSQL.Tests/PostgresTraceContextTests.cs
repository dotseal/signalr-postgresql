using System.Diagnostics;
using System.Text;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public sealed class PostgresTraceContextTests : IDisposable
{
    private const string Parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    private readonly Activity? _previous = Activity.Current;

    public void Dispose() => Activity.Current = _previous;

    [Theory]
    [InlineData(null)]
    [InlineData("vendor=value")]
    public void RoundTrip(string? state)
    {
        using var activity = Start(ActivityTraceFlags.Recorded);
        activity.TraceStateString = state;

        var context = PostgresTraceContext.Read(PostgresTraceContext.Write(activity));

        Assert.Equal(new ActivityContext(activity.TraceId, activity.SpanId, ActivityTraceFlags.Recorded, state, isRemote: true), context);
    }

    [Fact]
    public void WritesTheTextOfW3C()
    {
        using var activity = Start(ActivityTraceFlags.Recorded);

        Assert.Equal([0x91, 0xD9, 0x37, .. Encoding.ASCII.GetBytes(activity.Id!)], PostgresTraceContext.Write(activity).ToArray());
    }

    // The envelope is then the same as in version 0.1.
    [Fact]
    public void WritesNothingWithoutARecordedActivity()
    {
        using var notRecorded = Start(ActivityTraceFlags.None);
        using var hierarchical = new Activity("test").SetIdFormat(ActivityIdFormat.Hierarchical).Start();
        hierarchical.ActivityTraceFlags = ActivityTraceFlags.Recorded;

        Assert.True(PostgresTraceContext.Write(null).IsEmpty);
        Assert.True(PostgresTraceContext.Write(notRecorded).IsEmpty);
        Assert.True(PostgresTraceContext.Write(hierarchical).IsEmpty);
    }

    [Fact]
    public void NeverWritesTheBaggage()
    {
        using var activity = Start(ActivityTraceFlags.Recorded);
        activity.AddBaggage("secret", "secret");

        Assert.DoesNotContain("secret", Encoding.UTF8.GetString(PostgresTraceContext.Write(activity).Span));
    }

    [Theory]
    [InlineData(512, 512)]
    [InlineData(513, null)]
    public void StateHasALimitInBothDirections(int length, int? expected)
    {
        var state = "a=" + new string('b', length - 2);
        using var activity = Start(ActivityTraceFlags.Recorded);
        activity.TraceStateString = state;

        var written = PostgresTraceContext.Read(PostgresTraceContext.Write(activity));
        var read = PostgresTraceContext.Read(Item(Parent, state));

        Assert.Equal(expected, written!.Value.TraceState?.Length);
        Assert.Equal(expected, read!.Value.TraceState?.Length);
        Assert.Equal("b7ad6b7169203331", read.Value.SpanId.ToString());
    }

    public static TheoryData<byte[]> Unusable => new()
    {
        Array.Empty<byte>(),
        new byte[] { 0xC0 },
        new byte[] { 0x05 },
        new byte[] { 0x80 },
        new byte[] { 0x90 },
        new byte[] { 0x91, 0x05 },
        new byte[] { 0x91, 0xC0 },
        new byte[] { 0x91, 0xA2, 0xFF, 0xFE },
        Item("not a parent"),
        Item("00-00000000000000000000000000000000-0000000000000000-01"),
        Item(new string('a', 5000)),
        Item(Parent, state: null, stateItem: [0x05]),
    };

    // Whoever can write to the database can write anything here, and the message still arrives.
    [Theory]
    [MemberData(nameof(Unusable))]
    public void AnythingElseMeansNoContextAndKeepsTheMessage(byte[] item)
    {
        var envelope = PostgresEnvelope.Read(new PostgresEnvelope(["all"], new byte[] { 1, 2 }, traceContext: item).Write());

        Assert.Equal([1, 2], envelope.Content.ToArray());
        Assert.Null(PostgresTraceContext.Read(envelope.TraceContext));
    }

    private static Activity Start(ActivityTraceFlags flags)
    {
        Activity.Current = null;
        var activity = new Activity("test").SetIdFormat(ActivityIdFormat.W3C).Start();
        activity.ActivityTraceFlags = flags;
        return activity;
    }

    private static byte[] Item(string parent, string? state = null, byte[]? stateItem = null)
    {
        stateItem ??= state is null ? null : Text(state);
        return [stateItem is null ? (byte)0x91 : (byte)0x92, .. Text(parent), .. stateItem ?? []];
    }

    private static byte[] Text(string value) => [0xDA, (byte)(value.Length >> 8), (byte)value.Length, .. Encoding.ASCII.GetBytes(value)];
}
