using System.Data;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// The connection of one loop, and the rules for leaving it: a deadline that doesn't wait for Npgsql to give up, and what
// may go back to the pool, which can belong to the application.
internal sealed class PostgresSession(NpgsqlDataSource dataSource, NpgsqlConnection connection, bool listens, TimeProvider timeProvider)
{
    private const int UnlistenTimeoutSeconds = 5;
    private static readonly TimeSpan ProbeTimeout = TimeSpan.FromSeconds(5);

    private volatile Task? _unanswered;

    // From here on, what it still receives has to be ignored: the next connection receives it too.
    public bool IsAbandoned => _unanswered is not null;

    // A connection can die without a sign, and Npgsql doesn't notice by default.
    public Task ProbeAsync(CancellationToken cancellationToken) => ExecuteAsync("SELECT 1", ProbeTimeout, cancellationToken);

    // Past the deadline, abandons the connection with the command still running.
    public async Task ExecuteAsync(string sql, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var execution = RunAsync(sql, (int)timeout.TotalSeconds, cancellationToken);
        try
        {
            await execution.WaitAsync(timeout, timeProvider, CancellationToken.None).ConfigureAwait(false);
        }
        catch (TimeoutException) when (!execution.IsCompleted)
        {
            _unanswered = execution;
            throw;
        }
        catch (TimeoutException)
        {
            // The deadline can expire together with the answer.
            await execution.ConfigureAwait(false);
        }
    }

    // Npgsql does part of the cancellation inside the callbacks, and what they throw has nobody to go to (npgsql/npgsql#6792).
    // To cancel a command it also opens a connection there, synchronously. Without a database that holds the thread for the whole
    // Timeout, so it gets one of its own: the deadlines of a server that stops need the threads of the pool.
    public static async Task CancelAsync(CancellationTokenSource source, ILogger logger)
    {
        try
        {
            await Task.Factory.StartNew(source.Cancel, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            PostgresLog.CancellationFailed(logger, ex);
        }
    }

    // An abandoned connection is given back later, when its command ends, and nobody waits for that: the timeouts of Npgsql
    // end the command, and nothing that can throw is left outside a catch.
    public Task ReleaseAsync(bool failed)
    {
        if (_unanswered is not { } unanswered)
        {
            return ReturnAsync(reusable: !failed);
        }

        _ = ReturnLaterAsync(unanswered);
        return Task.CompletedTask;
    }

    private async Task ReturnLaterAsync(Task unanswered)
    {
        await unanswered.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await ReturnAsync(reusable: true).ConfigureAwait(false);
    }

    private async Task ReturnAsync(bool reusable)
    {
        try
        {
            // A command that failed on a connection that stayed open can mean a server that became a standby, and the pool
            // would keep handing out the same session. Clearing the pool makes Npgsql close it when it is given back.
            if (connection.State == ConnectionState.Open && (!reusable || !await TryUnlistenAsync().ConfigureAwait(false)))
            {
                dataSource.Clear();
            }

            await connection.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The connection was already lost.
        }
    }

    // A session in the pool that still listens, with nobody reading, holds the notification queue of the whole instance.
    private async Task<bool> TryUnlistenAsync()
    {
        try
        {
            if (listens)
            {
                await RunAsync("UNLISTEN *", UnlistenTimeoutSeconds, CancellationToken.None).ConfigureAwait(false);
            }

            return true;
        }
        catch (Exception)
        {
            return false;
        }
    }

    private async Task RunAsync(string sql, int timeoutSeconds, CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = timeoutSeconds };
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}
