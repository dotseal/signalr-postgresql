// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.SignalR;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

// Unlike in the Redis backplane, the lock covers only memory: subscribing never waits for PostgreSQL, so it can't fail
// halfway, and the callers wait for the channel outside the lock.
internal sealed class PostgresSubscriptionManager
{
    private readonly ConcurrentDictionary<string, HubConnectionStore> _subscriptions = new ConcurrentDictionary<string, HubConnectionStore>(StringComparer.Ordinal);
    private readonly Lock _lock = new();

    public void AddGroupSubscription(string channelName, string groupName, HubConnectionContext connection, Action<string, HubConnectionStore> subscribeMethod)
    {
        lock (_lock)
        {
            var feature = connection.Features.GetRequiredFeature<IPostgresFeature>();
            if (feature.IsDisconnected)
            {
                return;
            }

            var groupNames = feature.Groups;

            // Connection already in group
            if (!groupNames.Add(groupName))
            {
                return;
            }

            if (!AddSubscriptionCore(channelName, connection, subscribeMethod))
            {
                groupNames.Remove(groupName);
            }
        }
    }

    public void AddSubscription(string channelName, HubConnectionContext connection, Action<string, HubConnectionStore> subscribeMethod)
    {
        lock (_lock)
        {
            AddSubscriptionCore(channelName, connection, subscribeMethod);
        }
    }

    public void RemoveGroupSubscription(string channelName, string groupName, HubConnectionContext connection, Action<string> unsubscribeMethod)
    {
        lock (_lock)
        {
            var groupNames = connection.Features.GetRequiredFeature<IPostgresFeature>().Groups;

            if (!groupNames.Remove(groupName))
            {
                // Group not tracked by this connection, so no need to remove it from the subscription list
                return;
            }

            RemoveSubscriptionCore(channelName, connection, unsubscribeMethod);
        }
    }

    public string[] SetConnectionDisconnectedAndGetGroupNames(HubConnectionContext connection)
    {
        lock (_lock)
        {
            var feature = connection.Features.GetRequiredFeature<IPostgresFeature>();
            feature.IsDisconnected = true;
            return feature.Groups.ToArray();
        }
    }

    public void RemoveSubscription(string channelName, HubConnectionContext connection, Action<string> unsubscribeMethod)
    {
        lock (_lock)
        {
            RemoveSubscriptionCore(channelName, connection, unsubscribeMethod);
        }
    }

    private bool AddSubscriptionCore(string id, HubConnectionContext connection, Action<string, HubConnectionStore> subscribeMethod)
    {
        Debug.Assert(_lock.IsHeldByCurrentThread);

        // Avoid adding subscription if connection is closing/closed
        // We're in a lock and ConnectionAborted is triggered before OnDisconnectedAsync is called so this is guaranteed to be safe when adding while connection is closing and removing items
        if (connection.ConnectionAborted.IsCancellationRequested)
        {
            return false;
        }

        var subscription = _subscriptions.GetOrAdd(id, _ => new HubConnectionStore());

        subscription.Add(connection);

        // Subscribe once
        if (subscription.Count == 1)
        {
            subscribeMethod(id, subscription);
        }

        return true;
    }

    private void RemoveSubscriptionCore(string id, HubConnectionContext connection, Action<string> unsubscribeMethod)
    {
        Debug.Assert(_lock.IsHeldByCurrentThread);

        if (!_subscriptions.TryGetValue(id, out var subscription))
        {
            return;
        }

        subscription.Remove(connection);

        if (subscription.Count == 0)
        {
            _subscriptions.TryRemove(id, out _);
            unsubscribeMethod(id);
        }
    }
}
