using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Runs the handler of one logical channel, one message at a time and in order, so that a slow client delays only
// its own channels and never the listener. Like in the Redis backplane, it has no limit.
internal sealed class PostgresMessageQueue
{
    private readonly Channel<PostgresEnvelope> _messages =
        Channel.CreateUnbounded<PostgresEnvelope>(new UnboundedChannelOptions { SingleReader = true });
    private readonly Func<PostgresEnvelope, Task> _handler;
    private readonly ILogger _logger;

    public PostgresMessageQueue(Func<PostgresEnvelope, Task> handler, ILogger logger)
    {
        _handler = handler;
        _logger = logger;
        using (ExecutionContext.SuppressFlow())
        {
            Completion = Task.Run(RunAsync);
        }
    }

    public Action<PostgresEnvelope>? Accepting { get; init; }

    // Ends after the last message that was in the queue when it was completed.
    public Task Completion { get; }

    public void Add(PostgresEnvelope message) => _messages.Writer.TryWrite(message);

    // What is already in the queue still runs.
    public void Complete() => _messages.Writer.TryComplete();

    private async Task RunAsync()
    {
        await foreach (var message in _messages.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            try
            {
                await _handler(message).ConfigureAwait(false);
            }
            catch (InvalidDataException ex)
            {
                PostgresLog.MessageDiscarded(_logger, ex.Message.TrimEnd('.'));
            }
            catch (Exception ex)
            {
                PostgresLog.MessageFailed(_logger, ex);
            }
        }
    }
}
