// An application that uses the package as it is published. Runs with the runtime and as a native executable.
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;
using DotSeal.AspNetCore.SignalR.PostgreSQL;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Client;

var connectionString = Environment.GetEnvironmentVariable("CONNECTION_STRING")
    ?? throw new InvalidOperationException("Set CONNECTION_STRING.");
var limit = TimeSpan.FromSeconds(30);

foreach (var mode in new[] { ChannelMode.Dedicated, ChannelMode.Shared })
{
    await using var server1 = await StartServerAsync(mode);
    await using var server2 = await StartServerAsync(mode);
    var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var caller = await StartClientAsync(server1, _ => { });
    await using var other = await StartClientAsync(server2, message => received.TrySetResult(message));

    await caller.InvokeAsync("Join", other.ConnectionId, "group").WaitAsync(limit);
    await caller.InvokeAsync("SendToGroup", "group", "hello").WaitAsync(limit);
    Expect("hello", await received.Task.WaitAsync(limit));
    Expect("echo:hello", await caller.InvokeAsync<string>("Ask", other.ConnectionId, "hello").WaitAsync(limit));
    Console.WriteLine($"{mode}: passed on .NET {Environment.Version}, {(RuntimeFeature.IsDynamicCodeCompiled ? "JIT" : "native")}");

    // Stopped one by one, so that every disconnection ends before the services are gone.
    await caller.StopAsync();
    await other.StopAsync();
    await server1.StopAsync();
    await server2.StopAsync();
}

static void Expect(string expected, string actual)
{
    if (actual != expected)
    {
        throw new InvalidOperationException($"Expected '{expected}' and received '{actual}'.");
    }
}

async Task<WebApplication> StartServerAsync(ChannelMode mode)
{
    var builder = WebApplication.CreateSlimBuilder();
    builder.WebHost.UseUrls("http://127.0.0.1:0");
    builder.Logging.SetMinimumLevel(LogLevel.Warning);
    builder.Services.AddSignalR()
        .AddJsonProtocol(options => options.PayloadSerializerOptions.TypeInfoResolverChain.Insert(0, AppJsonContext.Default))
        .AddPostgres(connectionString, options => options.ChannelMode = mode);
    var app = builder.Build();
    app.MapHub<TestHub>("/hub");
    await app.StartAsync();
    return app;
}

async Task<HubConnection> StartClientAsync(WebApplication server, Action<string> onMessage)
{
    var connection = new HubConnectionBuilder()
        .WithUrl(server.Urls.Single() + "/hub")
        .AddJsonProtocol(options => options.PayloadSerializerOptions.TypeInfoResolverChain.Insert(0, AppJsonContext.Default))
        .Build();
    connection.On("Message", onMessage);
    connection.On<string, string>("Question", question => Task.FromResult("echo:" + question));
    await connection.StartAsync().WaitAsync(limit);

    // StartAsync ends with the handshake, before the server subscribes. A call only runs after that.
    await connection.InvokeAsync("Ready").WaitAsync(limit);
    return connection;
}

internal sealed class TestHub : Hub
{
    public Task Ready() => Task.CompletedTask;

    public Task Join(string connectionId, string group) => Groups.AddToGroupAsync(connectionId, group);

    public Task SendToGroup(string group, string message) => Clients.Group(group).SendAsync("Message", message);

    public Task<string> Ask(string connectionId, string question)
        => Clients.Client(connectionId).InvokeAsync<string>("Question", question, Context.ConnectionAborted);
}

[JsonSerializable(typeof(string))]
internal sealed partial class AppJsonContext : JsonSerializerContext;
