using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(FailureCollection.Name)]
public sealed class DedicatedFailureTests(PostgresFixture postgres) : FailureTests(postgres, ChannelMode.Dedicated)
{
    // LISTEN has a longer deadline, so on a dead connection it can't be the first to go.
    [Fact]
    public async Task ProbeGoesBeforeThePassOfWhoeverIsEntering()
    {
        await using var proxy = Postgres.CreateProxy();
        await using var bus = CreateBus(proxy, idleTimeout: TimeSpan.FromSeconds(1));
        await bus.ConnectAsync();
        var before = bus.Commands.Count;

        proxy.SilenceOpen();
        var received = bus.Subscribe("group:a");
        var entry = bus.Bus.WhenListeningAsync("group:a");
        await bus.Time.WaitForPendingAsync(ProbeTimeout);

        Assert.False(entry.IsCompleted);
        Assert.Equal("SELECT 1", bus.Commands.Skip(before).First(command => command.ProcessId == bus.ListenerProcessId).Text);
        bus.Time.FirePending(ProbeTimeout);
        await entry.WaitAsync(TestBus.Limit);
        await bus.Logger.WaitForAsync(8);
    }
}

[Collection(FailureCollection.Name)]
public sealed class SharedFailureTests(PostgresFixture postgres) : FailureTests(postgres, ChannelMode.Shared);

// Each test provokes its failure and holds the clock, so no deadline is waited for.
public abstract class FailureTests(PostgresFixture postgres, ChannelMode mode)
{
    protected static readonly TimeSpan ProbeTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan ListenTimeout = TimeSpan.FromSeconds(30);

    private readonly string _prefix = Guid.NewGuid().ToString("N");

    protected PostgresFixture Postgres => postgres;

    private protected TestBus CreateBus(TcpProxy? proxy = null, string settings = "", TimeSpan? idleTimeout = null)
        => new(postgres, _prefix, mode, idleTimeout, manualTime: true, proxy is null ? null : postgres.Through(proxy, settings));

    [Fact]
    public async Task ListenHasItsOwnDeadline()
    {
        await using var proxy = postgres.CreateProxy();
        await using var bus = CreateBus(proxy, "Command Timeout=0");
        var silenced = false;
        bus.Executing = command =>
        {
            if (command.IsListen && !silenced)
            {
                silenced = true;
                proxy.SilenceOpen();
            }
        };

        var connecting = bus.Bus.ConnectAsync();
        await bus.Time.WaitForPendingAsync(ListenTimeout);
        bus.Time.FirePending(ListenTimeout);

        await Assert.ThrowsAsync<TimeoutException>(() => connecting.WaitAsync(TestBus.Limit));
        await bus.Logger.WaitForAsync(2);
    }
}
