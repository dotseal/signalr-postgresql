// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using Microsoft.AspNetCore.SignalR;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public class EchoHub : Hub
{
    // Added to the original, with StartAndEnterAsync.
    public Task Ready() => Task.CompletedTask;

    public string Echo(string message)
    {
        return message;
    }

    public Task EchoGroup(string groupName, string message)
    {
        return Clients.Group(groupName).SendAsync("Echo", message);
    }

    public Task EchoUser(string userName, string message)
    {
        return Clients.User(userName).SendAsync("Echo", message);
    }

    public Task AddSelfToGroup(string groupName)
    {
        return Groups.AddToGroupAsync(Context.ConnectionId, groupName);
    }
}
