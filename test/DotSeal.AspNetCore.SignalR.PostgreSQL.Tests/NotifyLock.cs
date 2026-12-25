using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// Another application's transaction that made a NOTIFY and stopped in its commit, waiting for a standby that doesn't
// exist. It holds the lock that every NOTIFY of the instance needs.
internal sealed class NotifyLock : IAsyncDisposable
{
    private readonly PostgresFixture _postgres;
    private readonly NpgsqlConnection _connection;
    private readonly Task _commit;

    private NotifyLock(PostgresFixture postgres, NpgsqlConnection connection, Task commit)
    {
        _postgres = postgres;
        _connection = connection;
        _commit = commit;
    }

    public static async Task<NotifyLock> TakeAsync(PostgresFixture postgres, string table)
    {
        await postgres.ExecuteAsync($"CREATE TABLE {table} (id int)");
        var connection = await postgres.Admin.OpenConnectionAsync();
        var command = new NpgsqlCommand($"SET synchronous_commit = on; BEGIN; INSERT INTO {table} VALUES (1); NOTIFY blocker; COMMIT", connection);
        var held = new NotifyLock(postgres, connection, command.ExecuteNonQueryAsync());
        await postgres.WaitForAsync($"SELECT count(*) = 1 FROM pg_stat_activity WHERE pid = {connection.ProcessID} AND wait_event = 'SyncRep'");
        return held;
    }

    public async Task ReleaseAsync()
    {
        if (!_commit.IsCompleted)
        {
            await _postgres.TerminateAsync(_connection.ProcessID);
            await _commit.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await ReleaseAsync();
        await _connection.DisposeAsync();
    }
}
