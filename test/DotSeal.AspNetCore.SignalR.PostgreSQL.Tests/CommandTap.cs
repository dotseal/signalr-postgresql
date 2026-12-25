using System.Diagnostics;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// Stops a test's connections at an exact command, through the tracing callbacks of Npgsql, which run on the thread that
// executes the command: Executing before it is sent, Executed after its result is read and before the caller sees it.
internal sealed class CommandTap : IDisposable
{
    private const string Key = "tap";
    private readonly ActivityListener _listener;

    public CommandTap()
    {
        _listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Npgsql",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (activity.GetCustomProperty(Key) is (CommandTap tap, Command command)
                    && tap == this && activity.Status != ActivityStatusCode.Error)
                {
                    Executed?.Invoke(command);
                }
            },
        };
        ActivitySource.AddActivityListener(_listener);
    }

    public Action<Command>? Executing { get; set; }

    public Action<Command>? Executed { get; set; }

    public NpgsqlDataSource CreateDataSource(string connectionString)
    {
        var builder = new NpgsqlDataSourceBuilder(connectionString);
        builder.ConfigureTracing(options => options.ConfigureCommandEnrichmentCallback((activity, command) =>
        {
            var isBatch = command.Parameters.Count == 2;
            var tapped = new Command(command.CommandText, command.Connection!.ProcessID,
                isBatch ? (string[])command.Parameters[0].Value! : [], isBatch ? (string[])command.Parameters[1].Value! : [], command.CommandTimeout);
            activity.SetCustomProperty(Key, (this, tapped));
            Executing?.Invoke(tapped);
        }));
        return builder.Build();
    }

    public void Dispose() => _listener.Dispose();

    internal sealed record Command(string Text, int ProcessId, string[] Channels, string[] Payloads, int Timeout)
    {
        public bool IsListen => Text.StartsWith("LISTEN", StringComparison.Ordinal);

        public bool IsBatch => Channels.Length > 0;

        // Whether a message of one part in this batch goes to the logical channel.
        public bool Carries(string logicalChannel) => Payloads.Any(payload =>
            new NotificationReassembler(NullLogger.Instance).Add(payload) is { } message
            && PostgresEnvelope.Read(message).Channels.Contains(logicalChannel));

        public int Count => Text.Count(c => c == ';');
    }
}
