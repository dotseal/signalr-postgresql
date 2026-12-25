// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using Microsoft.AspNetCore.SignalR;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public class StatefulHub : Hub
{
    // Added to the original, with StartAndEnterAsync.
    public Task Ready() => Task.CompletedTask;

    public Task SendToAll(string message)
    {
        return Clients.All.SendAsync("SendToAll", message);
    }
}
