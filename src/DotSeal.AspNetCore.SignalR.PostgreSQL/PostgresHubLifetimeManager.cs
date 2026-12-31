// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Protocol;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL;

/// <summary>
/// The PostgreSQL scaleout provider for multi-server support.
/// </summary>
/// <typeparam name="THub">The type of <see cref="Hub"/> to manage connections for.</typeparam>
public class PostgresHubLifetimeManager<THub> : HubLifetimeManager<THub>, IDisposable where THub : Hub
{
    private const string ApplicationName = "DotSeal.SignalR";
    private static readonly TimeSpan GroupAckTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan ReceiptTimeout = TimeSpan.FromSeconds(10);

    private readonly HubConnectionStore _connections = new HubConnectionStore();
    private readonly PostgresSubscriptionManager _groups = new PostgresSubscriptionManager();
    private readonly PostgresSubscriptionManager _users = new PostgresSubscriptionManager();
    private readonly ClientResultsManager _clientResultsManager = new();
    private readonly PostgresAnswers _answers = new();
    private readonly CancellationTokenSource _stopped = new();
    private readonly ILogger _logger;
    private readonly IHubProtocolResolver _hubProtocolResolver;
    private readonly string _serverName = Guid.NewGuid().ToString("N");
    private readonly PostgresProtocol _protocol;
    private readonly NpgsqlDataSource? _ownedDataSource;
    private readonly PostgresBus _bus;
    private readonly AckHandler _ackHandler;
    private int _internalAckId;

    /// <summary>
    /// Constructs the <see cref="PostgresHubLifetimeManager{THub}"/> with types from Dependency Injection.
    /// </summary>
    /// <param name="logger">The logger to write information about what the class is doing.</param>
    /// <param name="options">The <see cref="PostgresOptions"/> that influence behavior of the PostgreSQL connection.</param>
    /// <param name="hubProtocolResolver">The <see cref="IHubProtocolResolver"/> to get an <see cref="IHubProtocol"/> instance when writing to connections.</param>
    /// <param name="globalHubOptions">The global <see cref="HubOptions"/>.</param>
    /// <param name="hubOptions">The <typeparamref name="THub"/> specific options.</param>
    /// <exception cref="OptionsValidationException">The options can't be used by the backplane.</exception>
    public PostgresHubLifetimeManager(ILogger<PostgresHubLifetimeManager<THub>> logger,
        IOptions<PostgresOptions> options,
        IHubProtocolResolver hubProtocolResolver,
        IOptions<HubOptions> globalHubOptions,
        IOptions<HubOptions<THub>> hubOptions)
        : this(logger, options, hubProtocolResolver, globalHubOptions, hubOptions, TimeProvider.System)
    {
    }

    internal PostgresHubLifetimeManager(ILogger logger,
        IOptions<PostgresOptions> options,
        IHubProtocolResolver hubProtocolResolver,
        IOptions<HubOptions> globalHubOptions,
        IOptions<HubOptions<THub>> hubOptions,
        TimeProvider timeProvider)
    {
        PostgresOptionsSetup.Validate(options.Value);

        _logger = logger;
        _hubProtocolResolver = hubProtocolResolver;
        _protocol = new PostgresProtocol(new DefaultHubMessageSerializer(hubProtocolResolver, globalHubOptions.Value.SupportedProtocols, hubOptions.Value.SupportedProtocols));

        // ToString instead of FullName, which has the assembly version in the name of a generic hub.
        var hubName = typeof(THub).ToString();
        var dataSource = options.Value.DataSource ?? (_ownedDataSource = CreateDataSource(options.Value.ConnectionString!, hubName));
        PostgresLog.ConnectingToEndpoints(_logger, GetEndpoints(dataSource), _serverName);

        _ackHandler = new AckHandler(timeProvider);
        _bus = new PostgresBus(dataSource, options.Value.ChannelPrefix, hubName, _serverName, options.Value.ChannelMode, _logger, timeProvider,
            metrics: options.Value.Metrics);
        _bus.Subscribe(PostgresChannels.All, OnAllAsync);
        _bus.Subscribe(PostgresChannels.Groups, OnGroupCommandAsync);
        _bus.Subscribe(PostgresChannels.Ack, OnAckAsync);
        _bus.Subscribe(PostgresChannels.Return, OnReturnAsync);
        _ = _bus.ConnectAsync();
    }

    internal PostgresBus Bus => _bus;

    /// <inheritdoc />
    public override async Task OnConnectedAsync(HubConnectionContext connection)
    {
        await _bus.ConnectAsync().ConfigureAwait(false);

        connection.Features.Set<IPostgresFeature>(new PostgresFeature());

        _connections.Add(connection);

        var connectionChannel = PostgresChannels.Connection(connection.ConnectionId);
        _bus.Subscribe(connectionChannel, message => OnConnectionAsync(connection, message), message => AcceptClientRequest(connection, message));
        var connectionTask = _bus.WhenListeningAsync(connectionChannel);

        var userTask = Task.CompletedTask;
        if (!string.IsNullOrEmpty(connection.UserIdentifier))
        {
            var userChannel = PostgresChannels.User(connection.UserIdentifier);
            _users.AddSubscription(userChannel, connection, SubscribeToConnections);
            userTask = _bus.WhenListeningAsync(userChannel);
        }

        await Task.WhenAll(connectionTask, userTask).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override Task OnDisconnectedAsync(HubConnectionContext connection)
    {
        _connections.Remove(connection);

        // Without the feature, connecting to PostgreSQL failed and none of the other connection setup ran
        if (connection.Features.Get<IPostgresFeature>() is null)
        {
            return Task.CompletedTask;
        }

        var groupNames = _groups.SetConnectionDisconnectedAndGetGroupNames(connection);

        _bus.Unsubscribe(PostgresChannels.Connection(connection.ConnectionId));

        foreach (var groupName in groupNames)
        {
            // Use RemoveGroupCore because the connection is local and we don't want to
            // accidentally go to other servers with our remove request.
            RemoveGroupCore(connection, groupName);
        }

        if (!string.IsNullOrEmpty(connection.UserIdentifier))
        {
            _users.RemoveSubscription(PostgresChannels.User(connection.UserIdentifier), connection, _bus.Unsubscribe);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public override Task SendAllAsync(string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([PostgresChannels.All], message, PostgresOperations.SendAll);
    }

    /// <inheritdoc />
    public override Task SendAllExceptAsync(string methodName, object?[] args, IReadOnlyList<string> excludedConnectionIds, CancellationToken cancellationToken = default)
    {
        var message = _protocol.WriteInvocation(methodName, args, excludedConnectionIds: excludedConnectionIds);
        return _bus.PublishAsync([PostgresChannels.All], message, PostgresOperations.SendAll);
    }

    /// <inheritdoc />
    public override Task SendConnectionAsync(string connectionId, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connectionId);

        // If the connection is local we can skip sending the message through the bus since we require sticky connections.
        // This also saves serializing and deserializing the message!
        var connection = _connections[connectionId];
        if (connection != null)
        {
            return connection.WriteAsync(new InvocationMessage(methodName, args), cancellationToken).AsTask();
        }

        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([PostgresChannels.Connection(connectionId)], message, PostgresOperations.SendConnection);
    }

    /// <inheritdoc />
    public override Task SendConnectionsAsync(IReadOnlyList<string> connectionIds, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connectionIds);

        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([.. connectionIds.Select(PostgresChannels.Connection)], message, PostgresOperations.SendConnections);
    }

    /// <inheritdoc />
    public override Task SendGroupAsync(string groupName, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(groupName);

        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([PostgresChannels.Group(groupName)], message, PostgresOperations.SendGroup);
    }

    /// <inheritdoc />
    public override Task SendGroupsAsync(IReadOnlyList<string> groupNames, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(groupNames);

        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([.. groupNames.Where(name => !string.IsNullOrEmpty(name)).Select(PostgresChannels.Group)], message, PostgresOperations.SendGroups);
    }

    /// <inheritdoc />
    public override Task SendGroupExceptAsync(string groupName, string methodName, object?[] args, IReadOnlyList<string> excludedConnectionIds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(groupName);

        var message = _protocol.WriteInvocation(methodName, args, excludedConnectionIds: excludedConnectionIds);
        return _bus.PublishAsync([PostgresChannels.Group(groupName)], message, PostgresOperations.SendGroup);
    }

    /// <inheritdoc />
    public override Task SendUserAsync(string userId, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([PostgresChannels.User(userId)], message, PostgresOperations.SendUser);
    }

    /// <inheritdoc />
    public override Task SendUsersAsync(IReadOnlyList<string> userIds, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        if (userIds.Count == 0)
        {
            return Task.CompletedTask;
        }

        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([.. userIds.Where(id => !string.IsNullOrEmpty(id)).Select(PostgresChannels.User)], message, PostgresOperations.SendUsers);
    }

    /// <inheritdoc />
    public override Task AddToGroupAsync(string connectionId, string groupName, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connectionId);
        ArgumentNullException.ThrowIfNull(groupName);

        var connection = _connections[connectionId];
        if (connection != null)
        {
            // short circuit if connection is on this server
            return AddGroupAsyncCore(connection, groupName);
        }

        return SendGroupActionAndWaitForAckAsync(connectionId, groupName, GroupAction.Add);
    }

    /// <inheritdoc />
    public override Task RemoveFromGroupAsync(string connectionId, string groupName, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connectionId);
        ArgumentNullException.ThrowIfNull(groupName);

        var connection = _connections[connectionId];
        if (connection != null)
        {
            // short circuit if connection is on this server
            RemoveGroupCore(connection, groupName);
            return Task.CompletedTask;
        }

        return SendGroupActionAndWaitForAckAsync(connectionId, groupName, GroupAction.Remove);
    }

    /// <inheritdoc />
    public override async Task<T> InvokeConnectionAsync<T>(string connectionId, string methodName, object?[] args, CancellationToken cancellationToken)
    {
        // send thing
        ArgumentNullException.ThrowIfNull(connectionId);

        var connection = _connections[connectionId];

        // ID needs to be unique for each invocation and across servers, we generate a GUID every time, that should provide enough uniqueness guarantees.
        var invocationId = GenerateInvocationId();

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, connection?.ConnectionAborted ?? default, _stopped.Token);
        var task = _clientResultsManager.AddInvocation<T>(connectionId, invocationId, linked.Token);

        try
        {
            if (connection == null)
            {
                // TODO: Need to handle other server going away while waiting for connection result
                var message = _protocol.WriteInvocation(methodName, args, invocationId, returnChannel: _serverName);
                await RequestClientResultAsync(connectionId, message, task).ConfigureAwait(false);
            }
            else
            {
                // We're sending to a single connection
                // Write message directly to connection without caching it in memory
                var message = new InvocationMessage(invocationId, methodName, args);

                await connection.WriteAsync(message, cancellationToken).ConfigureAwait(false);
            }
        }
        catch
        {
            _clientResultsManager.RemoveInvocation(invocationId);
            throw;
        }

        try
        {
            return await task.ConfigureAwait(false);
        }
        catch
        {
            // ConnectionAborted will trigger a generic "Canceled" exception from the task, let's convert it into a more specific message.
            if (connection?.ConnectionAborted.IsCancellationRequested == true)
            {
                throw new IOException($"Connection '{connectionId}' disconnected.");
            }

            // The same for the end of this server.
            ObjectDisposedException.ThrowIf(_stopped.IsCancellationRequested, this);
            throw;
        }
    }

    /// <inheritdoc />
    public override Task SetConnectionResultAsync(string connectionId, CompletionMessage result)
    {
        _clientResultsManager.TryCompleteResult(connectionId, result);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public override bool TryGetReturnType(string invocationId, [NotNullWhen(true)] out Type? type)
    {
        return _clientResultsManager.TryGetType(invocationId, out type);
    }

    /// <summary>
    /// Cleans up the PostgreSQL connections.
    /// </summary>
    public void Dispose()
    {
        // The container only knows IDisposable here, and nothing in the bus needs the caller's context.
        _bus.StopAsync(AnswerEveryoneAsync).GetAwaiter().GetResult();
        _stopped.Cancel();
        _ackHandler.Dispose();
        _ownedDataSource?.Dispose();
        GC.SuppressFinalize(this);
    }

    // Everyone who enters waits for the channel, not only the first one: until then, a message can be lost.
    private Task AddGroupAsyncCore(HubConnectionContext connection, string groupName)
    {
        var groupChannel = PostgresChannels.Group(groupName);
        _groups.AddGroupSubscription(groupChannel, groupName, connection, SubscribeToConnections);
        return _bus.WhenListeningAsync(groupChannel);
    }

    /// <summary>
    /// This takes <see cref="HubConnectionContext"/> because we want to remove the connection from the
    /// _connections list in OnDisconnectedAsync and still be able to remove groups with this method.
    /// </summary>
    private void RemoveGroupCore(HubConnectionContext connection, string groupName)
        => _groups.RemoveGroupSubscription(PostgresChannels.Group(groupName), groupName, connection, _bus.Unsubscribe);

    private async Task SendGroupActionAndWaitForAckAsync(string connectionId, string groupName, GroupAction action)
    {
        // The ack comes back through this server's channel.
        await _bus.WhenConnectedAsync().ConfigureAwait(false);

        // Before publishing, because the ack can arrive before the commit is seen here.
        var id = Interlocked.Increment(ref _internalAckId);
        var ack = _ackHandler.CreateAck(id);

        // Send Add/Remove Group to other servers and wait for an ack or timeout
        var message = PostgresProtocol.WriteGroupCommand(new PostgresGroupCommand(id, _serverName, action, groupName, connectionId));
        await WaitForAckAsync(id, ack, _bus.PublishAsync([PostgresChannels.Groups], message, PostgresOperations.ChangeGroup), GroupAckTimeout).ConfigureAwait(false);
    }

    // Ends when the other server has the message in the client's queue, or with the result, which can come first and is also
    // canceled by the caller's token at any point.
    private async Task RequestClientResultAsync(string connectionId, byte[] message, Task result)
    {
        // The receipt and the result come back through this server's channel.
        var connected = _bus.WhenConnectedAsync();
        if (await Task.WhenAny(result, connected).ConfigureAwait(false) == result)
        {
            Observe(connected);
            return;
        }

        await connected.ConfigureAwait(false);

        var id = Interlocked.Increment(ref _internalAckId);
        var ack = _ackHandler.CreateAck(id);
        var publish = _bus.PublishAsync([PostgresChannels.Connection(connectionId)], message, PostgresOperations.InvokeConnection,
            new PostgresReceiptRequest(_serverName, id));
        var receipt = WaitForAckAsync(id, ack, publish, ReceiptTimeout);

        if (await Task.WhenAny(result, receipt).ConfigureAwait(false) == result)
        {
            // Worth as much as the receipt, which nobody waits for anymore.
            _ackHandler.TriggerAck(id);
            Observe(receipt);
            return;
        }

        try
        {
            await receipt.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!_stopped.IsCancellationRequested)
        {
            throw new IOException($"Connection '{connectionId}' does not exist.");
        }
        catch (OperationCanceledException)
        {
            // The result was canceled too, and InvokeConnectionAsync gives its error.
        }
    }

    // The time starts at the commit: a slow database doesn't spend the time of whoever answers.
    private async Task WaitForAckAsync(int id, Task ack, Task publish, TimeSpan timeout)
    {
        // Both can be over by now and seen in either order, as when the server stops: the publisher is looked at anyway.
        // The ack proves the commit, whatever happens to the publishing connection after it.
        if (await Task.WhenAny(ack, publish).ConfigureAwait(false) == publish || publish.IsCompleted)
        {
            if (publish.IsCompletedSuccessfully)
            {
                _ackHandler.StartTimeout(id, timeout);
            }
            else
            {
                if (!_ackHandler.RemoveAck(id))
                {
                    await ack.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                }

                if (!ack.IsCompletedSuccessfully)
                {
                    await publish.ConfigureAwait(false);
                }
            }
        }

        Observe(publish);
        await ack.ConfigureAwait(false);
    }

    private static void Observe(Task task)
        => task.ContinueWith(static task => _ = task.Exception, CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

    // Runs while the server stops, after the listener stopped taking requests.
    private async Task AnswerEveryoneAsync()
    {
        foreach (var request in _answers.Requests)
        {
            if (!request.TryClaim())
            {
                continue;
            }

            try
            {
                var invocationId = ReadClientRequest(request).InvocationId!;
                _ = ForwardResultAsync(request, CompletionMessage.WithError(invocationId, "Invocation canceled by the server."));
            }
            catch (InvalidDataException ex)
            {
                _answers.Remove(request);
                PostgresLog.MessageDiscarded(_logger, ex.Message.TrimEnd('.'));
            }
        }

        // The commands that were already in the queue owe their acks too.
        await _bus.DrainAsync(PostgresChannels.Groups).ConfigureAwait(false);
        await _answers.WhenNothingOwedAsync().ConfigureAwait(false);
    }

    private async Task OnAllAsync(PostgresEnvelope envelope)
    {
        var invocation = PostgresProtocol.ReadInvocation(envelope.Content);
        await WriteToConnectionsAsync(_connections, invocation).ConfigureAwait(false);
    }

    // Changes the groups in order and acknowledges later, so that waiting for one channel doesn't delay the next command.
    private Task OnGroupCommandAsync(PostgresEnvelope envelope)
    {
        var command = PostgresProtocol.ReadGroupCommand(envelope.Content);
        if (!PostgresChannels.IsValidServerName(command.ServerName))
        {
            throw new InvalidDataException("Invalid server name.");
        }

        var connection = _connections[command.ConnectionId];
        if (connection == null)
        {
            // user not on this server
            return Task.CompletedTask;
        }

        var listening = Task.CompletedTask;
        if (command.Action == GroupAction.Remove)
        {
            RemoveGroupCore(connection, command.GroupName);
        }
        else
        {
            listening = AddGroupAsyncCore(connection, command.GroupName);
        }

        _answers.Begin();
        _ = SendGroupAckAsync(command, listening);
        return Task.CompletedTask;
    }

    private async Task SendGroupAckAsync(PostgresGroupCommand command, Task listening)
    {
        await listening.ConfigureAwait(false);

        // Send an ack to the server that sent the original command.
        var sent = SendAckAsync(command.Id, command.ServerName);
        _answers.End();
        await sent.ConfigureAwait(false);
    }

    private async Task SendAckAsync(int id, string serverName)
    {
        try
        {
            await _bus.AnswerAsync(PostgresChannels.Ack, PostgresProtocol.WriteAck(id), serverName).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            PostgresLog.InternalMessageFailed(_logger, ex);
        }
    }

    private Task OnAckAsync(PostgresEnvelope envelope)
    {
        _ackHandler.TriggerAck(PostgresProtocol.ReadAck(envelope.Content));
        return Task.CompletedTask;
    }

    // The receipt says that the message is in the client's queue, and doesn't wait for its turn.
    private void AcceptClientRequest(HubConnectionContext connection, PostgresEnvelope envelope)
    {
        if (envelope.Receipt is not { } receipt)
        {
            return;
        }

        if (!PostgresChannels.IsValidServerName(receipt.ServerName))
        {
            throw new InvalidDataException("Invalid server name.");
        }

        if (!_answers.TryAdd(new PostgresClientRequest(receipt, connection, envelope.Content)))
        {
            throw new InvalidDataException("Repeated receipt request.");
        }

        _ = SendAckAsync(receipt.Id, receipt.ServerName);
    }

    private Task OnConnectionAsync(HubConnectionContext connection, PostgresEnvelope envelope)
    {
        if (envelope.Receipt is not { } receipt)
        {
            return connection.WriteAsync(PostgresProtocol.ReadInvocation(envelope.Content).Message).AsTask();
        }

        // Without it, the server is stopping and already answered.
        return _answers.Find(receipt) is { IsClaimed: false } request ? OnClientRequestAsync(request) : Task.CompletedTask;
    }

    // This is a Client result we need to setup state for the completion and forward the message to the client
    private Task OnClientRequestAsync(PostgresClientRequest request)
    {
        PostgresInvocation invocation;
        try
        {
            invocation = ReadClientRequest(request);
        }
        catch (InvalidDataException) when (request.TryClaim())
        {
            _answers.Remove(request);
            throw;
        }

        var connection = request.Connection;
        var invocationId = invocation.InvocationId!;
        CancellationTokenRegistration? tokenRegistration = null;
        _clientResultsManager.AddInvocation(invocationId, (typeof(RawResult), connection.ConnectionId, null!, (_, completionMessage) =>
        {
            tokenRegistration?.Dispose();
            if (request.TryClaim())
            {
                _ = ForwardResultAsync(request, completionMessage);
            }
        }
        ));

        // TODO: this isn't great
        tokenRegistration = connection.ConnectionAborted.UnsafeRegister(_ =>
        {
            var invocationInfo = _clientResultsManager.RemoveInvocation(invocationId);
            invocationInfo?.Completion(null!, CompletionMessage.WithError(invocationId, "Connection disconnected."));
        }, null);

        // Forward message from other server to client
        // Normal client method invokes and client result invokes use the same message
        return connection.WriteAsync(invocation.Message).AsTask();
    }

    private static PostgresInvocation ReadClientRequest(PostgresClientRequest request)
    {
        var invocation = PostgresProtocol.ReadInvocation(request.Content);
        return string.IsNullOrEmpty(invocation.InvocationId) ? throw new InvalidDataException("The invocation ID is missing.") : invocation;
    }

    private async Task ForwardResultAsync(PostgresClientRequest request, CompletionMessage completionMessage)
    {
        try
        {
            Task published;
            try
            {
                var protocol = request.Connection.Protocol;
                var memoryBufferWriter = MemoryBufferWriter.Get();
                byte[] message;
                try
                {
                    protocol.WriteMessage(completionMessage, memoryBufferWriter);
                    message = PostgresProtocol.WriteCompletionMessage(memoryBufferWriter, protocol.Name);
                }
                finally
                {
                    memoryBufferWriter.Dispose();
                }

                published = _bus.AnswerAsync(PostgresChannels.Return, message, request.Receipt.ServerName);
            }
            finally
            {
                _answers.Remove(request);
            }

            await published.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            PostgresLog.ErrorForwardingResult(_logger, completionMessage.InvocationId!, ex);
        }
    }

    private Task OnReturnAsync(PostgresEnvelope envelope)
    {
        var completion = PostgresProtocol.ReadCompletion(envelope.Content);
        IHubProtocol? protocol = null;
        foreach (var hubProtocol in _hubProtocolResolver.AllProtocols)
        {
            if (hubProtocol.Name.Equals(completion.ProtocolName))
            {
                protocol = hubProtocol;
                break;
            }
        }

        // Should only happen if you have different versions of servers and don't have the same protocols registered on both
        if (protocol is null)
        {
            PostgresLog.MismatchedServers(_logger, completion.ProtocolName);
            return Task.CompletedTask;
        }

        var ros = completion.CompletionMessage;
        HubMessage? hubMessage = null;
        bool retryForError = false;
        try
        {
            var parseSuccess = protocol.TryParseMessage(ref ros, _clientResultsManager, out hubMessage);
            retryForError = !parseSuccess;
        }
        catch
        {
            // Client returned wrong type? Or just an error from the HubProtocol, let's try with RawResult as the type and see if that works
            retryForError = true;
        }

        if (retryForError)
        {
            try
            {
                ros = completion.CompletionMessage;
                // if this works then we know there was an error with the type the client returned, we'll replace the CompletionMessage below and provide an error to the application code
                if (!protocol.TryParseMessage(ref ros, FakeInvocationBinder.Instance, out hubMessage))
                {
                    PostgresLog.ErrorParsingResult(_logger, completion.ProtocolName, null);
                    return Task.CompletedTask;
                }
            }
            // Exceptions here would mean the HubProtocol implementation very likely has a bug, the other server has already deserialized the message (with RawResult) so it should be deserializable
            // We don't know the InvocationId, we should let the application developer know and potentially surface the issue to the HubProtocol implementor
            catch (Exception ex)
            {
                PostgresLog.ErrorParsingResult(_logger, completion.ProtocolName, ex);
                return Task.CompletedTask;
            }
        }

        // Anyone connected to the database can send something else here.
        if (hubMessage is not CompletionMessage { InvocationId: { } invocationId } completionMessage)
        {
            PostgresLog.ErrorParsingResult(_logger, completion.ProtocolName, null);
            return Task.CompletedTask;
        }

        var invocationInfo = _clientResultsManager.RemoveInvocation(invocationId);

        if (retryForError && invocationInfo is not null)
        {
            completionMessage = CompletionMessage.WithError(invocationId, $"Client result wasn't deserializable to {invocationInfo?.Type.Name}.");
        }

        invocationInfo?.Completion(invocationInfo?.Tcs!, completionMessage);
        return Task.CompletedTask;
    }

    // For a group or a user: one subscription for all its connections on this server.
    private void SubscribeToConnections(string channel, HubConnectionStore connections)
        => _bus.Subscribe(channel, envelope => WriteToConnectionsAsync(connections, PostgresProtocol.ReadInvocation(envelope.Content)));

    private async Task WriteToConnectionsAsync(HubConnectionStore connections, PostgresInvocation invocation)
    {
        try
        {
            var tasks = new List<Task>(connections.Count);
            foreach (var connection in connections)
            {
                if (invocation.ExcludedConnectionIds?.Contains(connection.ConnectionId) == true)
                {
                    continue;
                }

                tasks.Add(connection.WriteAsync(invocation.Message).AsTask());
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            PostgresLog.FailedWritingMessage(_logger, ex);
        }
    }

    internal static NpgsqlDataSource CreateDataSource(string connectionString, string hubName)
    {
        // The name identifies the pool in the metrics of Npgsql.
        var builder = new NpgsqlDataSourceBuilder(connectionString) { Name = $"{ApplicationName}:{hubName}" };
        builder.ConnectionStringBuilder.ApplicationName ??= ApplicationName;

        // The loops of the backplane have no current activity, so only the command of a traced message has one. The probe,
        // LISTEN and UNLISTEN would each be a trace of their own.
        builder.ConfigureTracing(static tracing => tracing.ConfigureCommandFilter(static _ => Activity.Current is not null));
        return builder.Build();
    }

    // Only hosts and ports, never the connection string.
    private static string? GetEndpoints(NpgsqlDataSource dataSource)
    {
        var settings = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
        return settings.Host is { } hosts
            ? string.Join(", ", hosts.Split(',').Select(host => host.Contains(':') ? host : $"{host}:{settings.Port}"))
            : null;
    }

    private static string GenerateInvocationId()
    {
        Span<byte> buffer = stackalloc byte[16];
        var success = Guid.NewGuid().TryWriteBytes(buffer);
        Debug.Assert(success);
        // 16 * 4/3 = 21.333 which means base64 encoding will use 22 characters of actual data and 2 characters of padding ('=')
        Span<char> base64 = stackalloc char[24];
        success = Convert.TryToBase64Chars(buffer, base64, out var written);
        Debug.Assert(success);
        Debug.Assert(written == 24);
        // Trim the two '=='
        Debug.Assert(base64.EndsWith("=="));
        return new string(base64[..^2]);
    }

    private sealed class FakeInvocationBinder : IInvocationBinder
    {
        public static readonly FakeInvocationBinder Instance = new FakeInvocationBinder();

        private FakeInvocationBinder() { }

        public IReadOnlyList<Type> GetParameterTypes(string methodName)
        {
            throw new NotImplementedException();
        }

        public Type GetReturnType(string invocationId)
        {
            return typeof(RawResult);
        }

        public Type GetStreamItemType(string streamId)
        {
            throw new NotImplementedException();
        }
    }

    private sealed class PostgresFeature : IPostgresFeature
    {
        public HashSet<string> Groups { get; } = new HashSet<string>(StringComparer.Ordinal);
        public bool IsDisconnected { get; set; }
    }
}
