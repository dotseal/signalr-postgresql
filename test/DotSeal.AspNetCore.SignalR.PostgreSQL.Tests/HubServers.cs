// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System.Threading.Channels;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public sealed class DedicatedHubServers(PostgresFixture postgres) : HubServers(postgres, ChannelMode.Dedicated);

public sealed class SharedHubServers(PostgresFixture postgres) : HubServers(postgres, ChannelMode.Shared);

// Two applications with Kestrel, registered with AddPostgres and a connection string, the way an application does it.
public abstract class HubServers(PostgresFixture postgres, ChannelMode mode) : HubServerPair(postgres.ConnectionString, mode)
{
    // The tests of this collection run one at a time, so the sessions are of these servers: two, with four hubs each.
    // An idle session is probed, and then its last query no longer says what it does. Right after every hub has
    // published, the sessions that didn't are the ones that listen. Ends when all of them listen again.
    public async Task RestartListenersAsync()
    {
        const string Idle = "FROM pg_stat_activity WHERE application_name = 'DotSeal.SignalR' AND state = 'idle'";
        await PublishFromEveryHubAsync();
        await postgres.ExecuteAsync($"SELECT pg_terminate_backend(pid, 10000) {Idle} AND query NOT LIKE '%pg_notify%'");
        await postgres.WaitForAsync($"SELECT count(*) = 8 {Idle} AND query LIKE 'LISTEN%'");
    }
}

public class HubServerPair(string connectionString, ChannelMode mode) : IAsyncLifetime
{
    private readonly string _prefix = Guid.NewGuid().ToString("N");
    private readonly List<WebApplication> _applications = [];

    public string FirstUrl => _applications[0].Urls.Single();

    public string SecondUrl => _applications[1].Urls.Single();

    public async Task InitializeAsync()
    {
        await StartAsync();
        await StartAsync();
    }

    public async Task RestartFirstAsync()
    {
        await _applications[0].DisposeAsync();
        _applications.RemoveAt(0);
        await StartAsync();
        _applications.Reverse();
    }

    protected async Task PublishFromEveryHubAsync()
    {
        foreach (var application in _applications)
        {
            await PublishAsync<EchoHub>(application);
            await PublishAsync<StatefulHub>(application);
            await PublishAsync<ScenarioHub>(application);
            await PublishAsync<OtherScenarioHub>(application);
        }

        static Task PublishAsync<THub>(WebApplication application) where THub : Hub
            => application.Services.GetRequiredService<IHubContext<THub>>().Clients.Group("nobody").SendAsync("Message").WaitAsync(TestBus.Limit);
    }

    private async Task StartAsync()
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services
            .AddSignalR(options => options.EnableDetailedErrors = true)
            .AddMessagePackProtocol()
            .AddPostgres(connectionString, options =>
            {
                options.ChannelMode = mode;
                options.ChannelPrefix = _prefix;
            });
        builder.Services.AddSingleton<IUserIdProvider, UserNameIdProvider>();

        var application = builder.Build();
        application.MapHub<EchoHub>("/echo");
        application.MapHub<StatefulHub>("/stateful", options => options.AllowStatefulReconnects = true);
        application.MapHub<ScenarioHub>("/scenario");
        application.MapHub<OtherScenarioHub>("/other");
        _applications.Add(application);
        await application.StartAsync();
    }

    public async Task DisposeAsync()
    {
        foreach (var application in _applications)
        {
            await application.DisposeAsync();
        }
    }

    private sealed class UserNameIdProvider : IUserIdProvider
    {
        // This is an AWFUL way to authenticate users! We're just using it for test purposes.
        public string? GetUserId(HubConnectionContext connection)
            => connection.GetHttpContext()!.Request.Headers["UserName"].ToString() is { Length: > 0 } name ? name : null;
    }
}

internal sealed class ScenarioClient : IAsyncDisposable
{
    private readonly HubConnection _connection;
    private readonly Channel<string> _messages = Channel.CreateUnbounded<string>();

    private ScenarioClient(string url, string? user, bool messagePack)
    {
        var builder = new HubConnectionBuilder().WithUrl(url, HttpTransportType.WebSockets, options =>
        {
            if (user is not null)
            {
                options.Headers["UserName"] = user;
            }
        });
        if (messagePack)
        {
            builder.AddMessagePackProtocol();
        }

        _connection = builder.Build();
        _connection.On<string>("Message", message => _messages.Writer.TryWrite(message));
        _connection.On<string, string>("Question", message => Answer(message));
    }

    public Func<string, Task<string>> Answer { get; set; } = message => Task.FromResult("echo:" + message);

    public string Id => _connection.ConnectionId!;

    public static async Task<ScenarioClient> StartAsync(string url, string? user = null, bool messagePack = false)
    {
        var client = new ScenarioClient(url, user, messagePack);
        await client._connection.StartAsync().WaitAsync(TestBus.Limit);

        // StartAsync ends with the handshake, before the server subscribes. A call only runs after that.
        await client.CallAsync("Ready");
        return client;
    }

    public Task CallAsync(string method, params object?[] arguments) => _connection.InvokeCoreAsync(method, arguments).WaitAsync(TestBus.Limit);

    public Task<string> AskAsync(string connectionId, string message) => _connection.InvokeAsync<string>("Ask", connectionId, message).WaitAsync(TestBus.Limit);

    public Task<string> ReadAsync() => _messages.Reader.ReadAsync().AsTask().WaitAsync(TestBus.Limit);

    // Everything up to a message sent to all after the others: what is not here didn't come.
    public async Task<string[]> ReadUntilAsync(string end)
    {
        var messages = new List<string>();
        while (await ReadAsync() is var message && message != end)
        {
            messages.Add(message);
        }

        return [.. messages];
    }

    public ValueTask DisposeAsync() => _connection.DisposeAsync();
}
