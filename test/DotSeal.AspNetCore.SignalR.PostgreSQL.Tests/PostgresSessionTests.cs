using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.Extensions.Logging;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public sealed class PostgresSessionTests
{
    // Npgsql can throw inside the callbacks of the token, and whoever stops doesn't wait for the cancellation.
    [Fact]
    public async Task WhatTheCancellationThrowsIsOnlyLogged()
    {
        using var source = new CancellationTokenSource();
        var logger = new RecordingLogger();
        var thrown = new InvalidOperationException("The cancellation failed.");
        using var registration = source.Token.Register(() => throw thrown);

        await PostgresSession.CancelAsync(source, logger).WaitAsync(TestBus.Limit);

        Assert.True(source.IsCancellationRequested);
        var entry = Assert.Single(logger.Entries);
        Assert.Equal((27, LogLevel.Debug), (entry.Id, entry.Level));
        Assert.Same(thrown, Assert.IsType<AggregateException>(entry.Exception).InnerException);
    }

    // Without a database, Npgsql holds the thread that cancels. In the pool, the deadlines of the stop would wait for it.
    [Fact]
    public async Task CancellationDoesntHoldAThreadOfThePool()
    {
        using var source = new CancellationTokenSource();
        bool? fromThePool = null;
        using var registration = source.Token.Register(() => fromThePool = Thread.CurrentThread.IsThreadPoolThread);

        await PostgresSession.CancelAsync(source, new RecordingLogger()).WaitAsync(TestBus.Limit);

        Assert.False(fromThePool);
    }
}
