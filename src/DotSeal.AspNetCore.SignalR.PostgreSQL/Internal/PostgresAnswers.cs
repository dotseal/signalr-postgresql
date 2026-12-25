using Microsoft.AspNetCore.SignalR;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// What this server still owes to the others: a result for each client request it accepted, and an ack for each change it
// made to a group. Something is owed until its answer is in the publisher's queue, so that the queue isn't closed before.
internal sealed class PostgresAnswers
{
    // Nothing else is locked while it is held.
    private readonly Lock _lock = new();
    private readonly Dictionary<PostgresReceiptRequest, PostgresClientRequest> _requests = [];
    private int _owed;
    private TaskCompletionSource? _nothingOwed;

    public IReadOnlyList<PostgresClientRequest> Requests
    {
        get
        {
            lock (_lock)
            {
                return [.. _requests.Values];
            }
        }
    }

    // Returns false when the same server already has a request with this number here.
    public bool TryAdd(PostgresClientRequest request)
    {
        lock (_lock)
        {
            if (!_requests.TryAdd(request.Receipt, request))
            {
                return false;
            }

            _owed++;
            return true;
        }
    }

    public PostgresClientRequest? Find(PostgresReceiptRequest receipt)
    {
        lock (_lock)
        {
            return _requests.GetValueOrDefault(receipt);
        }
    }

    public void Remove(PostgresClientRequest request)
    {
        lock (_lock)
        {
            _requests.Remove(request.Receipt);
            EndCore();
        }
    }

    public void Begin()
    {
        lock (_lock)
        {
            _owed++;
        }
    }

    public void End()
    {
        lock (_lock)
        {
            EndCore();
        }
    }

    public Task WhenNothingOwedAsync()
    {
        lock (_lock)
        {
            return _owed == 0
                ? Task.CompletedTask
                : (_nothingOwed ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
        }
    }

    private void EndCore()
    {
        if (--_owed == 0)
        {
            _nothingOwed?.TrySetResult();
            _nothingOwed = null;
        }
    }
}

// A request from another server for the result of a client of this one. The content stays closed until its turn in the
// client's queue, or until the server stops.
internal sealed class PostgresClientRequest(PostgresReceiptRequest receipt, HubConnectionContext connection, ReadOnlyMemory<byte> content)
{
    private int _claimed;

    public PostgresReceiptRequest Receipt { get; } = receipt;

    public HubConnectionContext Connection { get; } = connection;

    public ReadOnlyMemory<byte> Content { get; } = content;

    public bool IsClaimed => Volatile.Read(ref _claimed) != 0;

    // The client, its disconnection and the stop can all answer. Only the first one does.
    public bool TryClaim() => Interlocked.Exchange(ref _claimed, 1) == 0;
}
