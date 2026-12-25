// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System.Net.WebSockets;
using System.Threading.Channels;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.Http.Connections.Client;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.AspNetCore.SignalR.Protocol;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public class DedicatedPostgresEndToEndTests(DedicatedHubServers servers) : PostgresEndToEndTests(servers), IClassFixture<DedicatedHubServers>;

[Collection(PostgresCollection.Name)]
public class SharedPostgresEndToEndTests(SharedHubServers servers) : PostgresEndToEndTests(servers), IClassFixture<SharedHubServers>;

public abstract class PostgresEndToEndTests(HubServers servers)
{
    [Theory]
    [MemberData(nameof(TransportTypesAndProtocolTypes))]
    public async Task HubConnectionCanSendAndReceiveMessages(HttpTransportType transportType, string protocolName)
    {
        var protocol = GetHubProtocol(protocolName);

        await using var connection = CreateConnection(servers.FirstUrl + "/echo", transportType, protocol);

        await StartAndEnterAsync(connection);
        var str = await connection.InvokeAsync<string>("Echo", "Hello, World!").WaitAsync(TestBus.Limit);

        Assert.Equal("Hello, World!", str);
    }

    [Theory]
    [MemberData(nameof(TransportTypesAndProtocolTypes))]
    public async Task HubConnectionCanSendAndReceiveGroupMessages(HttpTransportType transportType, string protocolName)
    {
        var protocol = GetHubProtocol(protocolName);

        await using var connection = CreateConnection(servers.FirstUrl + "/echo", transportType, protocol);
        await using var secondConnection = CreateConnection(servers.SecondUrl + "/echo", transportType, protocol);

        var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.On<string>("Echo", message => tcs.TrySetResult(message));
        var tcs2 = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        secondConnection.On<string>("Echo", message => tcs2.TrySetResult(message));

        var groupName = $"TestGroup_{transportType}_{protocolName}_{Guid.NewGuid()}";

        await StartAndEnterAsync(secondConnection);
        await StartAndEnterAsync(connection);
        await connection.InvokeAsync("AddSelfToGroup", groupName).WaitAsync(TestBus.Limit);
        await secondConnection.InvokeAsync("AddSelfToGroup", groupName).WaitAsync(TestBus.Limit);
        await connection.InvokeAsync("EchoGroup", groupName, "Hello, World!").WaitAsync(TestBus.Limit);

        Assert.Equal("Hello, World!", await tcs.Task.WaitAsync(TestBus.Limit));
        Assert.Equal("Hello, World!", await tcs2.Task.WaitAsync(TestBus.Limit));
    }

    [Theory]
    [MemberData(nameof(TransportTypesAndProtocolTypes))]
    public async Task CanSendAndReceiveUserMessagesFromMultipleConnectionsWithSameUser(HttpTransportType transportType, string protocolName)
    {
        var protocol = GetHubProtocol(protocolName);

        await using var connection = CreateConnection(servers.FirstUrl + "/echo", transportType, protocol, userName: "userA");
        await using var secondConnection = CreateConnection(servers.SecondUrl + "/echo", transportType, protocol, userName: "userA");

        var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.On<string>("Echo", message => tcs.TrySetResult(message));
        var tcs2 = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        secondConnection.On<string>("Echo", message => tcs2.TrySetResult(message));

        await StartAndEnterAsync(secondConnection);
        await StartAndEnterAsync(connection);
        await connection.InvokeAsync("EchoUser", "userA", "Hello, World!").WaitAsync(TestBus.Limit);

        Assert.Equal("Hello, World!", await tcs.Task.WaitAsync(TestBus.Limit));
        Assert.Equal("Hello, World!", await tcs2.Task.WaitAsync(TestBus.Limit));
    }

    [Theory]
    [MemberData(nameof(TransportTypesAndProtocolTypes))]
    public async Task CanSendAndReceiveUserMessagesWhenOneConnectionWithUserDisconnects(HttpTransportType transportType, string protocolName)
    {
        // Regression test:
        // When multiple connections from the same user were connected and one left, it used to unsubscribe from the user channel
        // Now we keep track of users connections and only unsubscribe when no users are listening
        var protocol = GetHubProtocol(protocolName);

        await using var firstConnection = CreateConnection(servers.FirstUrl + "/echo", transportType, protocol, userName: "userA");
        await using var secondConnection = CreateConnection(servers.SecondUrl + "/echo", transportType, protocol, userName: "userA");

        var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        firstConnection.On<string>("Echo", message => tcs.TrySetResult(message));

        await StartAndEnterAsync(secondConnection);
        await StartAndEnterAsync(firstConnection);
        await secondConnection.DisposeAsync().AsTask().WaitAsync(TestBus.Limit);
        await firstConnection.InvokeAsync("EchoUser", "userA", "Hello, World!").WaitAsync(TestBus.Limit);

        Assert.Equal("Hello, World!", await tcs.Task.WaitAsync(TestBus.Limit));
    }

    [Theory]
    [MemberData(nameof(TransportTypesAndProtocolTypes))]
    public async Task HubConnectionCanSendAndReceiveGroupMessagesGroupNameWithPatternIsTreatedAsLiteral(HttpTransportType transportType, string protocolName)
    {
        var protocol = GetHubProtocol(protocolName);

        await using var connection = CreateConnection(servers.FirstUrl + "/echo", transportType, protocol);
        await using var secondConnection = CreateConnection(servers.SecondUrl + "/echo", transportType, protocol);

        var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.On<string>("Echo", message => tcs.TrySetResult(message));
        var tcs2 = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        secondConnection.On<string>("Echo", message => tcs2.TrySetResult(message));

        var groupName = $"TestGroup_{transportType}_{protocolName}_{Guid.NewGuid()}";

        await StartAndEnterAsync(secondConnection);
        await StartAndEnterAsync(connection);
        await connection.InvokeAsync("AddSelfToGroup", "*").WaitAsync(TestBus.Limit);
        await secondConnection.InvokeAsync("AddSelfToGroup", groupName).WaitAsync(TestBus.Limit);
        await connection.InvokeAsync("EchoGroup", groupName, "Hello, World!").WaitAsync(TestBus.Limit);

        Assert.Equal("Hello, World!", await tcs2.Task.WaitAsync(TestBus.Limit));
        Assert.False(tcs.Task.IsCompleted);

        await connection.InvokeAsync("EchoGroup", "*", "Hello, World!").WaitAsync(TestBus.Limit);
        Assert.Equal("Hello, World!", await tcs.Task.WaitAsync(TestBus.Limit));
    }

    [Theory]
    [MemberData(nameof(TransportTypesAndProtocolTypes))]
    public async Task CanSendAndReceiveUserMessagesUserNameWithPatternIsTreatedAsLiteral(HttpTransportType transportType, string protocolName)
    {
        var protocol = GetHubProtocol(protocolName);

        await using var connection = CreateConnection(servers.FirstUrl + "/echo", transportType, protocol, userName: "*");
        await using var secondConnection = CreateConnection(servers.SecondUrl + "/echo", transportType, protocol, userName: "userA");

        var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.On<string>("Echo", message => tcs.TrySetResult(message));
        var tcs2 = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        secondConnection.On<string>("Echo", message => tcs2.TrySetResult(message));

        await StartAndEnterAsync(secondConnection);
        await StartAndEnterAsync(connection);
        await connection.InvokeAsync("EchoUser", "userA", "Hello, World!").WaitAsync(TestBus.Limit);

        Assert.Equal("Hello, World!", await tcs2.Task.WaitAsync(TestBus.Limit));
        Assert.False(tcs.Task.IsCompleted);

        await connection.InvokeAsync("EchoUser", "*", "Hello, World!").WaitAsync(TestBus.Limit);
        Assert.Equal("Hello, World!", await tcs.Task.WaitAsync(TestBus.Limit));
    }

    [Theory]
    [InlineData("messagepack")]
    [InlineData("json")]
    public async Task StatefulReconnectPreservesMessageFromOtherServer(string protocolName)
    {
        var protocol = GetHubProtocol(protocolName);

        ClientWebSocket? innerWs = null;
        WebSocketWrapper? ws = null;
        TaskCompletionSource? reconnectTcs = null;
        TaskCompletionSource? startedReconnectTcs = null;

        await using var connection = CreateConnection(servers.FirstUrl + "/stateful", HttpTransportType.WebSockets, protocol,
            customizeConnection: builder =>
            {
                builder.WithStatefulReconnect();
                builder.Services.Configure<HttpConnectionOptions>(o =>
                {
                    // Replace the websocket creation for the first connection so we can make the client think there was an ungraceful closure
                    // Which will trigger the stateful reconnect flow
                    o.WebSocketFactory = async (context, token) =>
                    {
                        if (reconnectTcs is null)
                        {
                            reconnectTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            startedReconnectTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        }
                        else
                        {
                            startedReconnectTcs!.SetResult();
                            // We only want to wait on the reconnect, not the initial connection attempt
                            await reconnectTcs.Task.WaitAsync(TestBus.Limit);
                        }

                        innerWs = new ClientWebSocket();
                        ws = new WebSocketWrapper(innerWs);
                        await innerWs.ConnectAsync(context.Uri, token);

                        _ = Task.Run(async () =>
                        {
                            try
                            {
                                while (innerWs.State == WebSocketState.Open)
                                {
                                    var buffer = new byte[1024];
                                    var res = await innerWs.ReceiveAsync(buffer, default);
                                    ws.SetReceiveResult((res, buffer.AsMemory(0, res.Count)));
                                }
                            }
                            // Ignore receive errors, that likely just means the connection closed
                            catch (Exception)
                            {
                            }
                        });

                        return ws;
                    };
                });
            });
        await using var secondConnection = CreateConnection(servers.SecondUrl + "/stateful", HttpTransportType.WebSockets, protocol);

        var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.On<string>("SendToAll", message => tcs.TrySetResult(message));

        var tcs2 = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        secondConnection.On<string>("SendToAll", message => tcs2.TrySetResult(message));

        await StartAndEnterAsync(connection);
        await StartAndEnterAsync(secondConnection);

        // Close first connection before the second connection sends a message to all clients
        await ws!.CloseOutputAsync(WebSocketCloseStatus.InternalServerError, statusDescription: null, default);
        await startedReconnectTcs!.Task.WaitAsync(TestBus.Limit);

        // Send to all clients, since both clients are on different servers this means the backplane will be used
        // And we want to test that messages are still preserved for stateful reconnect purposes when a client disconnects
        // But is on a different server from the original message sender.
        await secondConnection.SendAsync("SendToAll", "test message").WaitAsync(TestBus.Limit);

        // Check that second connection still receives the message
        Assert.Equal("test message", await tcs2.Task.WaitAsync(TestBus.Limit));
        Assert.False(tcs.Task.IsCompleted);

        // allow first connection to reconnect
        reconnectTcs!.SetResult();

        // Check that first connection received the message once it reconnected
        Assert.Equal("test message", await tcs.Task.WaitAsync(TestBus.Limit));
    }

    // StartAsync ends with the handshake, before the server subscribes. A call only runs after that, so without it a
    // message sent by the other connection can come too early.
    private static async Task StartAndEnterAsync(HubConnection connection)
    {
        await connection.StartAsync().WaitAsync(TestBus.Limit);
        await connection.InvokeAsync("Ready").WaitAsync(TestBus.Limit);
    }

    private static IHubProtocol GetHubProtocol(string name)
        => name == "json" ? new NewtonsoftJsonHubProtocol() : new MessagePackHubProtocol();

    private static HubConnection CreateConnection(string url, HttpTransportType transportType, IHubProtocol protocol, string? userName = null,
        Action<IHubConnectionBuilder>? customizeConnection = null)
    {
        var hubConnectionBuilder = new HubConnectionBuilder()
            .WithUrl(url, transportType, httpConnectionOptions =>
            {
                if (!string.IsNullOrEmpty(userName))
                {
                    httpConnectionOptions.Headers["UserName"] = userName;
                }
            });

        hubConnectionBuilder.Services.AddSingleton(protocol);

        customizeConnection?.Invoke(hubConnectionBuilder);

        return hubConnectionBuilder.Build();
    }

    private static IEnumerable<HttpTransportType> TransportTypes()
    {
        yield return HttpTransportType.WebSockets;
        yield return HttpTransportType.ServerSentEvents;
        yield return HttpTransportType.LongPolling;
    }

    public static IEnumerable<object[]> TransportTypesAndProtocolTypes
    {
        get
        {
            foreach (var transport in TransportTypes())
            {
                yield return new object[] { transport, "json" };

                if (transport != HttpTransportType.ServerSentEvents)
                {
                    yield return new object[] { transport, "messagepack" };
                }
            }
        }
    }

    internal sealed class WebSocketWrapper : WebSocket
    {
        private readonly WebSocket _inner;
        // The original keeps one result, and its reader stops for good when two messages arrive before the first is read.
        private readonly Channel<(WebSocketReceiveResult Result, ReadOnlyMemory<byte> Data)> _received = Channel.CreateUnbounded<(WebSocketReceiveResult, ReadOnlyMemory<byte>)>();

        public WebSocketWrapper(WebSocket inner)
        {
            _inner = inner;
        }

        public override WebSocketCloseStatus? CloseStatus => _inner.CloseStatus;

        public override string? CloseStatusDescription => _inner.CloseStatusDescription;

        public override WebSocketState State => _inner.State;

        public override string? SubProtocol => _inner.SubProtocol;

        public override void Abort()
        {
            _inner.Abort();
        }

        public override Task CloseAsync(WebSocketCloseStatus closeStatus, string? statusDescription, CancellationToken cancellationToken)
        {
            return _inner.CloseAsync(closeStatus, statusDescription, cancellationToken);
        }

        public override Task CloseOutputAsync(WebSocketCloseStatus closeStatus, string? statusDescription, CancellationToken cancellationToken)
        {
            _received.Writer.TryComplete(new IOException("force reconnect"));
            return Task.CompletedTask;
        }

        public override void Dispose()
        {
            _inner.Dispose();
        }

        public void SetReceiveResult((WebSocketReceiveResult, ReadOnlyMemory<byte>) result)
        {
            _received.Writer.TryWrite(result);
        }

        public override async Task<WebSocketReceiveResult> ReceiveAsync(ArraySegment<byte> buffer, CancellationToken cancellationToken)
        {
            // Handle zero-byte reads
            if (buffer.Count == 0)
            {
                await _received.Reader.WaitToReadAsync(cancellationToken);
                _received.Reader.TryPeek(out var next);
                return next.Result;
            }

            var (result, data) = await _received.Reader.ReadAsync(cancellationToken);
            data.CopyTo(buffer);
            return result;
        }

        public override Task SendAsync(ArraySegment<byte> buffer, WebSocketMessageType messageType, bool endOfMessage, CancellationToken cancellationToken)
        {
            return _inner.SendAsync(buffer, messageType, endOfMessage, cancellationToken);
        }
    }
}
