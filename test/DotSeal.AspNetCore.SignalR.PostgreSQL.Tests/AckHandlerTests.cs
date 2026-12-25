using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public class AckHandlerTests
{
    private readonly ManualTimeProvider _time = new();

    [Fact]
    public async Task TimeoutCountsFromWhenItStartsAndIsOfEachAck()
    {
        using var acks = new AckHandler(_time);
        var first = acks.CreateAck(1);
        var second = acks.CreateAck(2);
        _time.Advance(TimeSpan.FromMinutes(5));
        Assert.False(first.IsCompleted);

        acks.StartTimeout(1, TimeSpan.FromSeconds(30));
        acks.StartTimeout(2, TimeSpan.FromSeconds(10));
        _time.Advance(TimeSpan.FromSeconds(11));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.WaitAsync(TestBus.Limit));
        Assert.False(first.IsCompleted);

        _time.Advance(TimeSpan.FromSeconds(20));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(TestBus.Limit));
    }

    [Fact]
    public async Task AnswerCompletesOnlyItsAck()
    {
        using var acks = new AckHandler(_time);
        var first = acks.CreateAck(1);
        var second = acks.CreateAck(2);
        acks.TriggerAck(1);
        acks.TriggerAck(3);
        await first.WaitAsync(TestBus.Limit);
        Assert.False(second.IsCompleted);
        Assert.False(acks.RemoveAck(1));
        Assert.True(acks.RemoveAck(2));
    }

    [Fact]
    public async Task DisposingCancelsWhoeverWaits()
    {
        var acks = new AckHandler(_time);
        var ack = acks.CreateAck(1);
        acks.Dispose();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ack.WaitAsync(TestBus.Limit));

        // A completed one would be a receipt that nobody gave.
        Assert.True(acks.CreateAck(2).IsCanceled);
    }

    // A timer that kept the context would keep alive what its AsyncLocals hold, and run in the caller's transaction.
    [Fact]
    public void TimerDoesntCaptureTheContext()
    {
        var local = new AsyncLocal<string?> { Value = "caller" };
        var time = new ContextTimeProvider(() => local.Value);
        using var acks = new AckHandler(time);
        Assert.True(time.Suppressed);
        Assert.False(ExecutionContext.IsFlowSuppressed());
    }

    private sealed class ContextTimeProvider(Func<string?> read) : TimeProvider
    {
        public bool Suppressed { get; private set; }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Assert.Equal("caller", read());
            Suppressed = ExecutionContext.IsFlowSuppressed();
            return base.CreateTimer(callback, state, dueTime, period);
        }
    }
}
