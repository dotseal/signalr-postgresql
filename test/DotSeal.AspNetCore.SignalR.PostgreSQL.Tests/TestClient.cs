// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System.IO.Pipelines;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Protocol;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// The part of SignalR's TestClient, which is internal, that a lifetime manager needs: a connection whose other end is the test.
internal sealed class TestClient : IDisposable
{
    private readonly IHubProtocol _protocol = new NewtonsoftJsonHubProtocol();
    private readonly DefaultInvocationBinder _invocationBinder = new();

    public TestClient(string? userIdentifier = null, long pauseWriterThreshold = 32768, string? connectionId = null)
    {
        var options = new PipeOptions(readerScheduler: PipeScheduler.Inline, writerScheduler: PipeScheduler.Inline, useSynchronizationContext: false,
            pauseWriterThreshold: pauseWriterThreshold, resumeWriterThreshold: pauseWriterThreshold / 2);
        var input = new Pipe(options);
        var output = new Pipe(options);
        Connection = new DefaultConnectionContext(connectionId ?? Guid.NewGuid().ToString(), new DuplexPipe(input.Reader, output.Writer), new DuplexPipe(output.Reader, input.Writer));
        HubConnection = new HubConnectionContext(Connection, new HubConnectionContextOptions { KeepAliveInterval = TimeSpan.FromSeconds(15) }, NullLoggerFactory.Instance)
        {
            Protocol = new JsonHubProtocol(),
            UserIdentifier = userIdentifier,
        };
    }

    public DefaultConnectionContext Connection { get; }

    public HubConnectionContext HubConnection { get; }

    public string Id => Connection.ConnectionId;

    public async Task<HubMessage?> ReadAsync()
    {
        while (true)
        {
            var message = TryRead();

            if (message == null)
            {
                var result = await Connection.Application!.Input.ReadAsync();
                var buffer = result.Buffer;

                try
                {
                    if (!buffer.IsEmpty)
                    {
                        continue;
                    }

                    if (result.IsCompleted)
                    {
                        return null;
                    }
                }
                finally
                {
                    Connection.Application.Input.AdvanceTo(buffer.Start);
                }
            }
            else
            {
                return message;
            }
        }
    }

    // The argument of the next message, which has only one.
    public async Task<string> ReadTextAsync()
        => (string)Assert.Single(Assert.IsType<InvocationMessage>(await ReadAsync().WaitAsync(TestBus.Limit)).Arguments)!;

    public HubMessage? TryRead()
    {
        if (!Connection.Application!.Input.TryRead(out var result))
        {
            return null;
        }

        var buffer = result.Buffer;

        try
        {
            if (_protocol.TryParseMessage(ref buffer, _invocationBinder, out var message))
            {
                return message;
            }
        }
        finally
        {
            Connection.Application.Input.AdvanceTo(buffer.Start);
        }

        return null;
    }

    public void Dispose() => Connection.Application!.Output.Complete();

    private sealed class DuplexPipe(PipeReader reader, PipeWriter writer) : IDuplexPipe
    {
        public PipeReader Input { get; } = reader;

        public PipeWriter Output { get; } = writer;
    }

    private sealed class DefaultInvocationBinder : IInvocationBinder
    {
        public IReadOnlyList<Type> GetParameterTypes(string methodName) => [typeof(object)];

        public Type GetReturnType(string invocationId) => typeof(object);

        public Type GetStreamItemType(string streamId) => throw new NotImplementedException();
    }
}
