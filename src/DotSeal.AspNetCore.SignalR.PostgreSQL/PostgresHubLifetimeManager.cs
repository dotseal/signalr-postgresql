// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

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

    private readonly HubConnectionStore _connections = new HubConnectionStore();
    private readonly PostgresSubscriptionManager _groups = new PostgresSubscriptionManager();
    private readonly PostgresSubscriptionManager _users = new PostgresSubscriptionManager();
    private readonly ILogger _logger;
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
        _protocol = new PostgresProtocol(new DefaultHubMessageSerializer(hubProtocolResolver, globalHubOptions.Value.SupportedProtocols, hubOptions.Value.SupportedProtocols));

        // ToString instead of FullName, which has the assembly version in the name of a generic hub.
        var hubName = typeof(THub).ToString();
        var dataSource = options.Value.DataSource ?? (_ownedDataSource = CreateDataSource(options.Value.ConnectionString!, hubName));
        PostgresLog.ConnectingToEndpoints(_logger, GetEndpoints(dataSource), _serverName);

        _ackHandler = new AckHandler(timeProvider);
        _bus = new PostgresBus(dataSource, options.Value.ChannelPrefix, hubName, _serverName, options.Value.ChannelMode, _logger, timeProvider);
        _bus.Subscribe(PostgresChannels.All, OnAllAsync);
        _bus.Subscribe(PostgresChannels.Groups, OnGroupCommandAsync);
        _bus.Subscribe(PostgresChannels.Ack, OnAckAsync);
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
        _bus.Subscribe(connectionChannel, message => OnConnectionAsync(connection, message));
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
        return _bus.PublishAsync([PostgresChannels.All], message);
    }

    /// <inheritdoc />
    public override Task SendAllExceptAsync(string methodName, object?[] args, IReadOnlyList<string> excludedConnectionIds, CancellationToken cancellationToken = default)
    {
        var message = _protocol.WriteInvocation(methodName, args, excludedConnectionIds: excludedConnectionIds);
        return _bus.PublishAsync([PostgresChannels.All], message);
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
        return _bus.PublishAsync([PostgresChannels.Connection(connectionId)], message);
    }

    /// <inheritdoc />
    public override Task SendConnectionsAsync(IReadOnlyList<string> connectionIds, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connectionIds);

        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([.. connectionIds.Select(PostgresChannels.Connection)], message);
    }

    /// <inheritdoc />
    public override Task SendGroupAsync(string groupName, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(groupName);

        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([PostgresChannels.Group(groupName)], message);
    }

    /// <inheritdoc />
    public override Task SendGroupsAsync(IReadOnlyList<string> groupNames, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(groupNames);

        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([.. groupNames.Where(name => !string.IsNullOrEmpty(name)).Select(PostgresChannels.Group)], message);
    }

    /// <inheritdoc />
    public override Task SendGroupExceptAsync(string groupName, string methodName, object?[] args, IReadOnlyList<string> excludedConnectionIds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(groupName);

        var message = _protocol.WriteInvocation(methodName, args, excludedConnectionIds: excludedConnectionIds);
        return _bus.PublishAsync([PostgresChannels.Group(groupName)], message);
    }

    /// <inheritdoc />
    public override Task SendUserAsync(string userId, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([PostgresChannels.User(userId)], message);
    }

    /// <inheritdoc />
    public override Task SendUsersAsync(IReadOnlyList<string> userIds, string methodName, object?[] args, CancellationToken cancellationToken = default)
    {
        if (userIds.Count == 0)
        {
            return Task.CompletedTask;
        }

        var message = _protocol.WriteInvocation(methodName, args);
        return _bus.PublishAsync([.. userIds.Where(id => !string.IsNullOrEmpty(id)).Select(PostgresChannels.User)], message);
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
    public override Task<T> InvokeConnectionAsync<T>(string connectionId, string methodName, object?[] args, CancellationToken cancellationToken)
        => throw new NotImplementedException();

    /// <inheritdoc />
    public override Task SetConnectionResultAsync(string connectionId, CompletionMessage result)
        => throw new NotImplementedException();

    /// <inheritdoc />
    public override bool TryGetReturnType(string invocationId, [NotNullWhen(true)] out Type? type)
        => throw new NotImplementedException();

    /// <summary>
    /// Cleans up the PostgreSQL connections.
    /// </summary>
    public void Dispose()
    {
        // The container only knows IDisposable here, and nothing in the bus needs the caller's context.
        _bus.DisposeAsync().AsTask().GetAwaiter().GetResult();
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
        var publish = _bus.PublishAsync([PostgresChannels.Groups], message);

        // The ack proves the commit, whatever happens to the publishing connection after it.
        if (await Task.WhenAny(ack, publish).ConfigureAwait(false) == publish)
        {
            if (publish.IsCompletedSuccessfully)
            {
                _ackHandler.StartTimeout(id, GroupAckTimeout);
            }
            else if (_ackHandler.RemoveAck(id))
            {
                await publish.ConfigureAwait(false);
            }
        }

        _ = publish.ContinueWith(static task => _ = task.Exception, CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        await ack.ConfigureAwait(false);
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

        _ = SendAckAsync(command, listening);
        return Task.CompletedTask;
    }

    private async Task SendAckAsync(PostgresGroupCommand command, Task listening)
    {
        try
        {
            await listening.ConfigureAwait(false);

            // Send an ack to the server that sent the original command.
            await _bus.PublishAsync([PostgresChannels.Ack], PostgresProtocol.WriteAck(command.Id), command.ServerName).ConfigureAwait(false);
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

    private static Task OnConnectionAsync(HubConnectionContext connection, PostgresEnvelope envelope)
    {
        var invocation = PostgresProtocol.ReadInvocation(envelope.Content);
        return connection.WriteAsync(invocation.Message).AsTask();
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

    private static NpgsqlDataSource CreateDataSource(string connectionString, string hubName)
    {
        // The name identifies the pool in the metrics of Npgsql.
        var builder = new NpgsqlDataSourceBuilder(connectionString) { Name = $"{ApplicationName}:{hubName}" };
        builder.ConnectionStringBuilder.ApplicationName ??= ApplicationName;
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

    private sealed class PostgresFeature : IPostgresFeature
    {
        public HashSet<string> Groups { get; } = new HashSet<string>(StringComparer.Ordinal);
        public bool IsDisconnected { get; set; }
    }
}
