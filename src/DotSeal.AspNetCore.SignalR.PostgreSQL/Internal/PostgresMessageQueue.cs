using System.Diagnostics;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Runs the handler of one logical channel, one message at a time and in order, so that a slow client delays only
// its own channels and never the listener. Like in the Redis backplane, it has no limit.
internal sealed class PostgresMessageQueue
{
    private readonly Channel<(PostgresEnvelope Message, PostgresReceive? Receive)> _messages =
        Channel.CreateUnbounded<(PostgresEnvelope, PostgresReceive?)>(new UnboundedChannelOptions { SingleReader = true });
    private readonly Func<PostgresEnvelope, Task> _handler;
    private readonly PostgresTelemetry _telemetry;
    private readonly ILogger _logger;

    public PostgresMessageQueue(Func<PostgresEnvelope, Task> handler, PostgresTelemetry telemetry, ILogger logger)
    {
        _handler = handler;
        _telemetry = telemetry;
        _logger = logger;
        using (ExecutionContext.SuppressFlow())
        {
            Completion = Task.Run(RunAsync);
        }
    }

    public Action<PostgresEnvelope>? Accepting { get; init; }

    // Ends after the last message that was in the queue when it was completed.
    public Task Completion { get; }

    // The receive is held for this queue, which releases it.
    public void Add(PostgresEnvelope message, PostgresReceive? receive)
    {
        _telemetry.OnDeliveryQueued();
        if (!_messages.Writer.TryWrite((message, receive)))
        {
            End(receive);
        }
    }

    // What is already in the queue still runs.
    public void Complete() => _messages.Writer.TryComplete();

    private async Task RunAsync()
    {
        await foreach (var (message, receive) in _messages.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            await HandleAsync(message, receive).ConfigureAwait(false);
        }
    }

    // The receive is the current activity only in this method, for the logs of the delivery to have its trace.
    private async Task HandleAsync(PostgresEnvelope message, PostgresReceive? receive)
    {
        if (receive?.Activity is { } activity)
        {
            Activity.Current = activity;
        }

        try
        {
            await _handler(message).ConfigureAwait(false);
        }
        catch (InvalidDataException ex)
        {
            receive?.Fail(PostgresTelemetry.InvalidMessage);
            PostgresLog.MessageDiscarded(_logger, ex.Message.TrimEnd('.'));
        }
        catch (Exception ex)
        {
            receive?.Fail(PostgresTelemetry.GetErrorType(ex));
            PostgresLog.MessageFailed(_logger, ex);
        }
        finally
        {
            End(receive);
        }
    }

    private void End(PostgresReceive? receive)
    {
        _telemetry.OnDeliveryEnded();
        receive?.Release();
    }
}
