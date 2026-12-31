using System.Collections.Concurrent;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Protocol;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// One server: a manager with its own data source, tap, log and clock.
internal sealed class TestManager : IDisposable
{
    public TestManager(PostgresFixture postgres, string prefix, ChannelMode mode, bool manualTime = false, IHubProtocol? jsonProtocol = null,
        Action<CommandTap.Command>? executing = null, string? connectionString = null)
    {
        Executing = executing;
        Tap.Executing = command =>
        {
            Commands.Enqueue(command);
            Executing?.Invoke(command);
        };
        Tap.Executed = command => Executed?.Invoke(command);
        DataSource = Tap.CreateDataSource(connectionString ?? postgres.ConnectionString);
        Manager = new PostgresHubLifetimeManager<Hub>(
            Logger,
            Options.Create(new PostgresOptions { DataSource = DataSource, ChannelPrefix = prefix, ChannelMode = mode, Metrics = Metrics.Metrics }),
            new TestHubProtocolResolver([jsonProtocol ?? new NewtonsoftJsonHubProtocol(), new MessagePackHubProtocol()]),
            Options.Create(new HubOptions { SupportedProtocols = ["json", "messagepack"] }),
            Options.Create(new HubOptions<Hub>()),
            manualTime ? Time : TimeProvider.System);
    }

    public CommandTap Tap { get; } = new();

    public RecordingLogger Logger { get; } = new();

    public MetricRecorder Metrics { get; } = new();

    public ManualTimeProvider Time { get; } = new();

    public NpgsqlDataSource DataSource { get; }

    public PostgresHubLifetimeManager<Hub> Manager { get; }

    public ConcurrentQueue<CommandTap.Command> Commands { get; } = new();

    public Action<CommandTap.Command>? Executing { get; set; }

    public Action<CommandTap.Command>? Executed { get; set; }

    public string ServerName => Logger.Entries.First(entry => entry.Id == 1).Message[^32..];

    public int ListenerProcessId => Commands.Last(command => command.IsListen).ProcessId;

    public int ListenCommands => Commands.Count(command => command.Text.Contains("LISTEN", StringComparison.Ordinal));

    public int Published(string channel) => Commands.Count(command => command.Carries(channel));

    // Connected, and with the check already back, so that nothing of the start is still on its way.
    public async Task ConnectAsync()
    {
        await Manager.Bus.ConnectAsync().WaitAsync(TestBus.Limit);
        await Logger.WaitForAsync(20);
    }

    // Until this many acks and results have arrived here.
    public Task WaitForAnswersAsync(int count)
        => TestBus.WaitUntilAsync(() => Logger.Entries.Count(entry => entry.Id == 4 && entry.Message.Contains(":" + ServerName, StringComparison.Ordinal)) >= count);

    public Task EnterAsync(TestClient client) => Manager.OnConnectedAsync(client.HubConnection).WaitAsync(TestBus.Limit);

    // Dispose blocks, so a test that does something meanwhile needs another thread for it.
    public Task StopAsync() => Task.Factory.StartNew(Manager.Dispose, TaskCreationOptions.LongRunning);

    public void Dispose()
    {
        Time.ExpireStopAsync(StopAsync()).GetAwaiter().GetResult();
        DataSource.Dispose();
        Tap.Dispose();
        Metrics.Dispose();
    }
}
