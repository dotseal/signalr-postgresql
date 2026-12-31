using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// A send that the application asked for, or nothing for what the servers send to each other on their own.
internal readonly record struct PostgresSend(string? Operation, Activity? Activity);

// What one hub reports. No measurement or span has message content, a connection string, or the name of a user, group,
// connection or channel. With nobody listening, nothing here allocates. A listener of the application runs inside these calls,
// and what it throws never leaves here: it would end the loop that called.
internal sealed class PostgresTelemetry : IDisposable
{
    public const string Name = "DotSeal.AspNetCore.SignalR.PostgreSQL";
    public const string Listen = "listen";
    public const string Publish = "publish";
    public const string InvalidMessage = "invalid_message";
    public const string UnsupportedVersion = "unsupported_version";

    private const string HubKey = "dotseal.signalr.hub";
    private const string OperationKey = "dotseal.signalr.postgresql.operation";
    private const string RoleKey = "dotseal.signalr.postgresql.connection.role";
    private const string SizeKey = "dotseal.signalr.postgresql.message.size";
    private const string DestinationsKey = "dotseal.signalr.postgresql.destination.count";
    private const string ErrorKey = "error.type";

    private static readonly ActivitySource Source = new(Name);

    private readonly PostgresMetrics _metrics;
    private readonly string _hubName;
    private readonly ILogger _logger;
    private long _queuedSends;
    private long _queuedDeliveries;
    private volatile bool _isListening;
    private int _failed;

    public PostgresTelemetry(PostgresMetrics metrics, string hubName, ILogger logger)
    {
        _metrics = metrics;
        _hubName = hubName;
        _logger = logger;
        HubTag = new(HubKey, hubName);
        metrics.Add(this);
    }

    public KeyValuePair<string, object?> HubTag { get; }

    public long QueuedSends => Interlocked.Read(ref _queuedSends);

    public long QueuedDeliveries => Interlocked.Read(ref _queuedDeliveries);

    public bool IsListening
    {
        get => _isListening;
        set => _isListening = value;
    }

    public void Dispose() => _metrics.Remove(this);

    // Never becomes the current activity of the caller. The loop that ends it is in another context.
    public PostgresSend StartSend(string operation, int size, int destinations)
    {
        if (!Source.HasListeners())
        {
            return new(operation, null);
        }

        var parent = Activity.Current?.Context ?? default;
        return new(operation, Start("Send", "send", ActivityKind.Producer, parent, link: null,
            [HubTag, new(OperationKey, operation), new(SizeKey, size), new(DestinationsKey, destinations)]));
    }

    // Everything that takes a place in the queue, also what isn't counted as sent.
    public void OnSendQueued() => Interlocked.Increment(ref _queuedSends);

    public void OnSendEnded(PostgresSend send, TimeSpan duration, Exception? exception)
    {
        Interlocked.Decrement(ref _queuedSends);
        if (send.Operation is null)
        {
            return;
        }

        var error = exception is null ? null : GetErrorType(exception);
        if (_metrics.SendDuration.Enabled)
        {
            Record(duration, error);
        }

        EndSend(send, error);
    }

    // It never entered the queue, as when the server is stopping, so it has no duration.
    public void OnSendRefused(PostgresSend send, Exception exception) => EndSend(send, GetErrorType(exception));

    // Null when nobody would see it.
    public PostgresReceive? StartReceive(string channel, in PostgresEnvelope envelope)
    {
        var operation = PostgresOperations.OfReceived(channel, envelope.Receipt is not null);
        Activity? activity = null;
        if (operation is not null && Source.HasListeners())
        {
            activity = Start("Receive", "receive", ActivityKind.Consumer, parent: default, PostgresTraceContext.Read(envelope.TraceContext),
                [HubTag, new(OperationKey, operation), new(SizeKey, envelope.Content.Length)]);
        }

        return activity is null && !_metrics.ReceivedMessages.Enabled ? null : new PostgresReceive(this, operation, activity);
    }

    // Also a message discarded before any channel accepted it, and then without an operation. An internal one only counts
    // when it fails.
    public void OnReceiveEnded(string? operation, Activity? activity, string? error)
    {
        if ((operation ?? error) is not null && _metrics.ReceivedMessages.Enabled)
        {
            Count(_metrics.ReceivedMessages, operation, error);
        }

        End(activity, error);
    }

    public void OnDeliveryQueued() => Interlocked.Increment(ref _queuedDeliveries);

    public void OnDeliveryEnded() => Interlocked.Decrement(ref _queuedDeliveries);

    public void OnConnectionFailed(string role, Exception exception)
    {
        if (_metrics.ConnectionFailures.Enabled)
        {
            try
            {
                _metrics.ConnectionFailures.Add(1, HubTag, new(RoleKey, role), new(ErrorKey, GetErrorType(exception)));
            }
            catch (Exception ex)
            {
                OnListenerFailed(ex);
            }
        }
    }

    // The rule of the spans of Npgsql. Never the text, which can have an address or a value.
    public static string GetErrorType(Exception exception) => exception switch
    {
        PostgresException postgres => postgres.SqlState,
        NpgsqlException { InnerException: { } inner } => inner.GetType().FullName!,
        _ => exception.GetType().FullName!,
    };

    private void EndSend(PostgresSend send, string? error)
    {
        if (_metrics.SentMessages.Enabled)
        {
            Count(_metrics.SentMessages, send.Operation, error);
        }

        End(send.Activity, error);
    }

    private void Record(TimeSpan duration, string? error)
    {
        try
        {
            if (error is null)
            {
                _metrics.SendDuration.Record(duration.TotalSeconds, HubTag);
            }
            else
            {
                _metrics.SendDuration.Record(duration.TotalSeconds, HubTag, new(ErrorKey, error));
            }
        }
        catch (Exception ex)
        {
            OnListenerFailed(ex);
        }
    }

    private void Count(System.Diagnostics.Metrics.Counter<long> counter, string? operation, string? error)
    {
        try
        {
            if (operation is null)
            {
                counter.Add(1, HubTag, new KeyValuePair<string, object?>(ErrorKey, error));
            }
            else if (error is null)
            {
                counter.Add(1, HubTag, new KeyValuePair<string, object?>(OperationKey, operation));
            }
            else
            {
                counter.Add(1, HubTag, new(OperationKey, operation), new(ErrorKey, error));
            }
        }
        catch (Exception ex)
        {
            OnListenerFailed(ex);
        }
    }

    private Activity? Start(string operationName, string displayName, ActivityKind kind, ActivityContext parent, ActivityContext? link,
        KeyValuePair<string, object?>[] tags)
    {
        Activity? activity = null;
        RunApart(() =>
        {
            // Only the parent given here counts: a notification can arrive in the middle of a command of Npgsql.
            Activity.Current = null;
            try
            {
                activity = Source.StartActivity(Name + "." + operationName, kind, parent, tags, link is { } context ? [new ActivityLink(context)] : null);
            }
            finally
            {
                // When a listener throws at the start, the activity is already the current one, and it goes on.
                activity ??= Activity.Current;
            }
        });
        if (activity is not null)
        {
            activity.DisplayName = displayName + " " + _hubName;
        }

        return activity;
    }

    private void End(Activity? activity, string? error)
    {
        if (activity is null)
        {
            return;
        }

        if (error is not null)
        {
            activity.SetTag(ErrorKey, error);
            activity.SetStatus(ActivityStatusCode.Error);
        }

        RunApart(activity.Stop);
    }

    // In a copy of the context, so that Activity.Current stays as it was. Setting it back isn't enough: .NET refuses an
    // activity that has stopped, which is the current one of what a hub method left running.
    private void RunApart(Action action)
    {
        // There is no copy to take while the caller suppresses the flow of the context.
        var suppressed = ExecutionContext.IsFlowSuppressed();
        if (suppressed)
        {
            ExecutionContext.RestoreFlow();
        }

        try
        {
            ExecutionContext.Run(ExecutionContext.Capture()!, static state => ((Action)state!)(), action);
        }
        catch (Exception ex)
        {
            OnListenerFailed(ex);
        }
        finally
        {
            if (suppressed)
            {
                ExecutionContext.SuppressFlow();
            }
        }
    }

    // It can fail at every message, so only the first one is a warning.
    private void OnListenerFailed(Exception exception)
        => PostgresLog.TelemetryFailed(_logger, Interlocked.Exchange(ref _failed, 1) == 0 ? LogLevel.Warning : LogLevel.Debug, exception);
}
