// An application that uses the package as it is published. Runs with the runtime and as a native executable. With PREVIOUS, the
// path of this application built with an earlier version of the package, that one is the second server.
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;
using DotSeal.AspNetCore.SignalR.PostgreSQL;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Client;

var connectionString = Environment.GetEnvironmentVariable("CONNECTION_STRING")
    ?? throw new InvalidOperationException("Set CONNECTION_STRING.");
var limit = TimeSpan.FromSeconds(30);

// The second server of another process: writes its address, and stops when its input ends.
if (args is ["serve", var servedMode])
{
    await using var server = await StartServerAsync(Enum.Parse<ChannelMode>(servedMode));
    Console.WriteLine(server.Urls.Single());
    await Console.In.ReadToEndAsync();
    await server.StopAsync();
    return;
}

var previous = Environment.GetEnvironmentVariable("PREVIOUS") is { Length: > 0 } path ? path : null;
foreach (var mode in new[] { ChannelMode.Dedicated, ChannelMode.Shared })
{
    using var telemetry = new Telemetry();
    await using var server1 = await StartServerAsync(mode);
    await using var server2 = previous is null ? await StartServerAsync(mode) : null;
    using var other = previous is null ? null : StartPrevious(previous, mode);
    var url1 = server1.Urls.Single();
    var url2 = server2?.Urls.Single() ?? await other!.StandardOutput.ReadLineAsync().WaitAsync(limit) ?? throw new InvalidOperationException("The other server didn't start.");

    // Alone, one direction is enough. With an earlier version, each one sends to the other.
    await ExchangeAsync(url1, url2);
    if (previous is not null)
    {
        await ExchangeAsync(url2, url1);
    }

    await telemetry.CheckAsync(alone: previous is null, limit);
    Console.WriteLine($"{mode}: passed on .NET {Environment.Version}, {(RuntimeFeature.IsDynamicCodeCompiled ? "JIT" : "native")}{(previous is null ? "" : ", with the previous version")}");

    // Stopped one by one, so that every disconnection ends before the services are gone.
    await server1.StopAsync();
    if (server2 is not null)
    {
        await server2.StopAsync();
    }

    if (other is not null)
    {
        other.StandardInput.Close();
        await other.WaitForExitAsync().WaitAsync(limit);
    }
}

async Task ExchangeAsync(string callerUrl, string otherUrl)
{
    var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
    await using var caller = await StartClientAsync(callerUrl, _ => { });
    await using var other = await StartClientAsync(otherUrl, message => received.TrySetResult(message));

    await caller.InvokeAsync("Join", other.ConnectionId, "group").WaitAsync(limit);
    await caller.InvokeAsync("SendToGroup", "group", "hello").WaitAsync(limit);
    Expect("hello", await received.Task.WaitAsync(limit));
    Expect("echo:hello", await caller.InvokeAsync<string>("Ask", other.ConnectionId, "hello").WaitAsync(limit));
    await caller.StopAsync();
    await other.StopAsync();
}

static Process StartPrevious(string path, ChannelMode mode)
    => Process.Start(new ProcessStartInfo("dotnet", [path, "serve", mode.ToString()]) { RedirectStandardInput = true, RedirectStandardOutput = true })!;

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

async Task<HubConnection> StartClientAsync(string url, Action<string> onMessage)
{
    var connection = new HubConnectionBuilder()
        .WithUrl(url + "/hub")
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
