using System.Collections.Concurrent;
using System.Threading.Channels;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// One server: a bus with its own data source, tap, log and clock.
internal sealed class TestBus : IAsyncDisposable
{
    private const string HubName = "TestHub";

    public TestBus(PostgresFixture? postgres, string prefix, ChannelMode mode, TimeSpan? idleTimeout = null, bool manualTime = false,
        string? connectionString = null, NpgsqlDataSource? dataSource = null)
    {
        DataSource = dataSource ?? Tap.CreateDataSource(connectionString ?? postgres!.ConnectionString);
        Channels = new PostgresChannels(prefix, HubName, ServerName, mode);
        Tap.Executing = OnExecuting;
        Tap.Executed = command => Executed?.Invoke(command);
        Bus = new PostgresBus(DataSource, prefix, HubName, ServerName, mode, Logger, manualTime ? Time : null, idleTimeout, Metrics.Metrics);
    }

    public string ServerName { get; } = Guid.NewGuid().ToString("N");

    public CommandTap Tap { get; } = new();

    public RecordingLogger Logger { get; } = new();

    public MetricRecorder Metrics { get; } = new();

    public ManualTimeProvider Time { get; } = new();

    public NpgsqlDataSource DataSource { get; }

    public PostgresChannels Channels { get; }

    public PostgresBus Bus { get; }

    public ConcurrentQueue<CommandTap.Command> Commands { get; } = new();

    public Action<CommandTap.Command>? Executing { get; set; }

    public Action<CommandTap.Command>? Executed { get; set; }

    public int ListenerProcessId => Commands.Last(command => command.IsListen).ProcessId;

    public int PublisherProcessId => Commands.Last(command => command.IsBatch).ProcessId;

    public ChannelReader<byte[]> Subscribe(string channel)
    {
        var received = Channel.CreateUnbounded<byte[]>();
        Bus.Subscribe(channel, message =>
        {
            received.Writer.TryWrite(message.Content.ToArray());
            return Task.CompletedTask;
        });
        return received.Reader;
    }

    // Connected, and with the check already back, so that nothing of the start is still on its way.
    public async Task ConnectAsync()
    {
        await Bus.ConnectAsync().WaitAsync(Limit);
        await Logger.WaitForAsync(20);
    }

    public static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);

    public static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var limit = new CancellationTokenSource(Limit);
        while (!condition())
        {
            await Task.Delay(5, limit.Token);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await Time.ExpireStopAsync(Bus.DisposeAsync().AsTask());
        await DataSource.DisposeAsync();
        Tap.Dispose();
        Metrics.Dispose();
    }

    private void OnExecuting(CommandTap.Command command)
    {
        Commands.Enqueue(command);
        Executing?.Invoke(command);
    }
}

internal static class TestBusExtensions
{
    // For the tests where the operation doesn't matter.
    public static Task PublishAsync(this PostgresBus bus, IReadOnlyList<string> channels, ReadOnlyMemory<byte> content, PostgresReceiptRequest? receipt = null)
        => bus.PublishAsync(channels, content, PostgresOperations.SendAll, receipt);
}
