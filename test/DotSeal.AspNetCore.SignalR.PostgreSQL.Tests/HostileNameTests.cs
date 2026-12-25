using System.Text.RegularExpressions;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public class DedicatedHostileNameTests(PostgresFixture postgres) : HostileNameTests(postgres, ChannelMode.Dedicated);

[Collection(PostgresCollection.Name)]
public class SharedHostileNameTests(PostgresFixture postgres) : HostileNameTests(postgres, ChannelMode.Shared);

// Applications take names of groups and users from outside. LISTEN has no parameters, so a name that reached it would run.
public abstract partial class HostileNameTests(PostgresFixture postgres, ChannelMode mode)
{
    private static readonly string[] Names =
    [
        "\"; DROP TABLE canary; --",
        "'; DROP TABLE canary; --",
        "$1, $2); DROP TABLE canary; --",
        "\\\"; DROP TABLE canary; /*",
        "\u0000\"; DROP TABLE canary; --",
        "line\r\n\"; DROP TABLE canary; --",
        "\u201D\uFF02; DROP TABLE canary; --",
        "\";" + new string('x', 10_000),
    ];

    [Fact]
    public async Task NamesNeverReachTheSql()
    {
        await postgres.ExecuteAsync("CREATE TABLE IF NOT EXISTS canary (id int)");
        foreach (var name in Names)
        {
            using var sender = new TestManager(postgres, name, mode);
            using var receiver = new TestManager(postgres, name, mode);
            using var client = new TestClient(userIdentifier: name, connectionId: name);
            await sender.ConnectAsync();
            await receiver.EnterAsync(client);

            await sender.Manager.AddToGroupAsync(name, name).WaitAsync(TestBus.Limit);
            await sender.Manager.SendGroupAsync(name, "Hello", ["group"]).WaitAsync(TestBus.Limit);
            Assert.Equal("group", await client.ReadTextAsync());
            await sender.Manager.SendUserAsync(name, "Hello", ["user"]).WaitAsync(TestBus.Limit);
            Assert.Equal("user", await client.ReadTextAsync());
            await sender.Manager.SendConnectionAsync(name, "Hello", ["connection"]).WaitAsync(TestBus.Limit);
            Assert.Equal("connection", await client.ReadTextAsync());
            await sender.Manager.RemoveFromGroupAsync(name, name).WaitAsync(TestBus.Limit);
            await receiver.Manager.OnDisconnectedAsync(client.HubConnection).WaitAsync(TestBus.Limit);

            // The listeners may still be sending commands, so no copy that reads the count before the items.
            foreach (var command in sender.Commands.Concat(receiver.Commands))
            {
                Assert.Matches(KnownCommand(), command.Text);
                Assert.All(command.Channels, channel => Assert.Matches(KnownChannel(), channel));
            }
        }

        // Fails if any of the names dropped it.
        await postgres.ExecuteAsync("DROP TABLE canary");
    }

    [GeneratedRegex("""\A(?:SELECT 1|SELECT count\(pg_notify\(c, p\)\) FROM unnest\(\$1, \$2\) AS t\(c, p\)|(?:(?:UN)?LISTEN "signalr:[0-9a-f]{16}(?:(?::t)?:[0-9a-f]{32})?";)+)\z""")]
    private static partial Regex KnownCommand();

    [GeneratedRegex("""\Asignalr:[0-9a-f]{16}(?:(?::t)?:[0-9a-f]{32})?\z""")]
    private static partial Regex KnownChannel();
}
