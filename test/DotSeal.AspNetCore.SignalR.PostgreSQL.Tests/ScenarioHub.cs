using Microsoft.AspNetCore.SignalR;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// Every way a hub has of sending. The client gets everything in one method, in the order of arrival.
public class ScenarioHub : Hub
{
    private const string Method = "Message";

    public Task Ready() => Task.CompletedTask;

    public Task SendToAll(string message) => Clients.All.SendAsync(Method, message);

    public Task SendToCaller(string message) => Clients.Caller.SendAsync(Method, message);

    public Task SendToOthers(string message) => Clients.Others.SendAsync(Method, message);

    public Task SendToAllExcept(string message, string connectionId) => Clients.AllExcept(connectionId).SendAsync(Method, message);

    public Task SendToConnection(string connectionId, string message) => Clients.Client(connectionId).SendAsync(Method, message);

    public Task SendToConnections(string[] connectionIds, string message) => Clients.Clients(connectionIds).SendAsync(Method, message);

    public Task SendToUser(string userId, string message) => Clients.User(userId).SendAsync(Method, message);

    public Task SendToUsers(string[] userIds, string message) => Clients.Users(userIds).SendAsync(Method, message);

    public Task SendToGroup(string group, string message) => Clients.Group(group).SendAsync(Method, message);

    public Task SendToGroups(string[] groups, string message) => Clients.Groups(groups).SendAsync(Method, message);

    public Task SendToOthersInGroup(string group, string message) => Clients.OthersInGroup(group).SendAsync(Method, message);

    public Task SendToGroupExcept(string group, string connectionId, string message) => Clients.GroupExcept(group, connectionId).SendAsync(Method, message);

    public Task Join(string connectionId, string group) => Groups.AddToGroupAsync(connectionId, group);

    public Task<string> Ask(string connectionId, string message) => Clients.Client(connectionId).InvokeAsync<string>("Question", message, Context.ConnectionAborted);

    public Task Leave(string connectionId, string group) => Groups.RemoveFromGroupAsync(connectionId, group);
}

// The same methods and another name, so other channels.
public class OtherScenarioHub : ScenarioHub;
