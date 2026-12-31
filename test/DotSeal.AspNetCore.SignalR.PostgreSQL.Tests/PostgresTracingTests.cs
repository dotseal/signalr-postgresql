using System.Diagnostics;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.AspNetCore.SignalR;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public sealed class DedicatedPostgresTracingTests(PostgresFixture postgres) : PostgresTracingTests(postgres, ChannelMode.Dedicated)
{
    // Both copies are already in the connection when it reads the first one, and each is delivered before the next wait.
    [Fact]
    public async Task ReceiveWaitsForTheCopiesThatAreAlreadyHere()
    {
        await using var bus = CreateBus();
        await using var sender = CreateBus();
        var delivered = 0;
        foreach (var group in (string[])["group:a", "group:b"])
        {
            bus.Bus.Subscribe(group, _ =>
            {
                Interlocked.Increment(ref delivered);
                return Task.CompletedTask;
            });
        }

        await bus.ConnectAsync();
        await sender.ConnectAsync();
        using var trace = new TraceRecorder();
        var waits = 0;
        bus.Bus.Listener.BeforeWait = async _ =>
        {
            if (++waits == 1)
            {
                await Task.Run(() =>
                {
                    Activity.Current = trace.Call;
                    return sender.Bus.PublishAsync(["group:a", "group:b"], new byte[] { 1 }, PostgresOperations.SendGroups);
                }).WaitAsync(TestBus.Limit);

                // Committed, and on the way to the connection.
                await Task.Delay(100);
            }

            await TestBus.WaitUntilAsync(() => bus.Metrics.Observe("queued_deliveries") == 0);
        };
        await sender.Bus.AnswerAsync(PostgresChannels.Ack, new byte[] { 0 }, bus.ServerName).WaitAsync(TestBus.Limit);

        await TestBus.WaitUntilAsync(() => Volatile.Read(ref delivered) == 2);

        // The queues and the listening loop hold the receives. Once they have all ended, no receive is still open.
        await Task.WhenAll(bus.Bus.DrainAsync("group:a"), bus.Bus.DrainAsync("group:b")).WaitAsync(TestBus.Limit);
        await bus.Bus.Listener.StopAsync(Task.Delay(TestBus.Limit));
        Assert.Equal(["operation=send_group: 1"], bus.Metrics.Read("received_messages"));
        Assert.InRange(waits, 3, int.MaxValue);
        Assert.Single(trace.Receives);
    }

    // Npgsql reads notifications in the middle of a command too, and its activity is the current one there.
    [Fact]
    public async Task ReceiveDuringAListenIsStillARoot()
    {
        await using var bus = CreateBus();
        await using var sender = CreateBus();
        var current = new TaskCompletionSource<Activity?>(TaskCreationOptions.RunContinuationsAsynchronously);
        bus.Bus.Subscribe("all", _ => Task.CompletedTask, _ => current.TrySetResult(Activity.Current));
        await bus.ConnectAsync();
        await sender.ConnectAsync();
        using var trace = new TraceRecorder();
        var sent = false;

        // The callback runs in the listening loop, which has nothing of this context.
        bus.Executing = command =>
        {
            if (command.IsListen && !sent)
            {
                sent = true;
                Task.Run(() =>
                {
                    Activity.Current = trace.Call;
                    return sender.Bus.PublishAsync(["all"], new byte[] { 1 });
                }).WaitAsync(TestBus.Limit).GetAwaiter().GetResult();
            }
        };
        bus.Bus.Subscribe("group:new", _ => Task.CompletedTask);

        Assert.Equal("Npgsql", (await current.Task.WaitAsync(TestBus.Limit))?.Source.Name);
        var receive = await trace.WaitForReceiveAsync();
        Assert.Equal(default, receive.ParentSpanId);
        Assert.Equal(Assert.Single(trace.Sends).SpanId, Assert.Single(receive.Links).Context.SpanId);
    }
}

[Collection(PostgresCollection.Name)]
public sealed class SharedPostgresTracingTests(PostgresFixture postgres) : PostgresTracingTests(postgres, ChannelMode.Shared);

public abstract class PostgresTracingTests(PostgresFixture postgres, ChannelMode mode)
{
    private readonly string _prefix = Guid.NewGuid().ToString("N");

    private protected TestBus CreateBus() => new(postgres, _prefix, mode);

    [Fact]
    public async Task SendBelongsToTheCallAndEachServerHasOneReceiveLinkedToIt()
    {
        using var server1 = new TestManager(postgres, _prefix, mode);
        using var server2 = new TestManager(postgres, _prefix, mode);
        await server1.ConnectAsync();
        await server2.ConnectAsync();
        using var client1 = new TestClient();
        using var client2 = new TestClient();
        await server1.EnterAsync(client1);
        await server2.EnterAsync(client2);
        await server1.Manager.AddToGroupAsync(client1.Id, "a");
        await server2.Manager.AddToGroupAsync(client2.Id, "a");
        await server2.Manager.AddToGroupAsync(client2.Id, "b");
        using var trace = new TraceRecorder();

        await server1.Manager.SendGroupsAsync(["a", "b"], "Hello", ["text"]).WaitAsync(TestBus.Limit);

        Assert.Same(trace.Call, Activity.Current);
        await client2.ReadTextAsync();
        await client2.ReadTextAsync();
        var receives = await trace.WaitForReceivesAsync(2);
        var send = Assert.Single(trace.Sends);
        Assert.Equal((trace.Call.TraceId, trace.Call.SpanId), (send.TraceId, send.ParentSpanId));
        Assert.Equal(TraceRecorder.Library + ".Send", send.OperationName);
        Assert.Equal("send " + typeof(Hub), send.DisplayName);
        Assert.Equal(ActivityStatusCode.Unset, send.Status);
        var size = (int)send.GetTagItem("dotseal.signalr.postgresql.message.size")!;
        Assert.InRange(size, 1, 1000);
        AssertTags(send, ("dotseal.signalr.hub", typeof(Hub).ToString()), ("dotseal.signalr.postgresql.operation", "send_groups"),
            ("dotseal.signalr.postgresql.message.size", size), ("dotseal.signalr.postgresql.destination.count", 2));

        // Two groups of the second server, and only one receive there.
        Assert.Equal(2, receives.Count);
        Assert.All(receives, receive =>
        {
            Assert.Equal(default, receive.ParentSpanId);
            Assert.NotEqual(send.TraceId, receive.TraceId);
            var link = Assert.Single(receive.Links).Context;
            Assert.Equal((send.TraceId, send.SpanId, true), (link.TraceId, link.SpanId, link.IsRemote));
            Assert.Equal(TraceRecorder.Library + ".Receive", receive.OperationName);
            Assert.Equal("receive " + typeof(Hub), receive.DisplayName);
            AssertTags(receive, ("dotseal.signalr.hub", typeof(Hub).ToString()), ("dotseal.signalr.postgresql.operation", "send_group"),
                ("dotseal.signalr.postgresql.message.size", size));
        });
        await server2.Metrics.WaitAsync("received_messages", "operation=send_group: 1");
    }

    // The call waits for the group command, so it has a send. Every server receives it, so it has no receive.
    [Fact]
    public async Task GroupCommandHasOnlyASendAndItsAnswerHasNothing()
    {
        using var server1 = new TestManager(postgres, _prefix, mode);
        using var server2 = new TestManager(postgres, _prefix, mode);
        await server1.ConnectAsync();
        await server2.ConnectAsync();
        using var client = new TestClient();
        await server2.EnterAsync(client);
        using var trace = new TraceRecorder();

        await server1.Manager.AddToGroupAsync(client.Id, "group").WaitAsync(TestBus.Limit);
        await server1.Manager.SendAllAsync("Hello", []).WaitAsync(TestBus.Limit);

        await trace.WaitForReceivesAsync(2);
        Assert.Equal(["change_group", "send_all"], trace.Sends.Select(Operation));
        Assert.All(trace.Receives, receive => Assert.Equal("send_all", Operation(receive)));
    }

    // Whoever has nothing to do with the message says nothing about it.
    [Fact]
    public async Task IgnoredMessageHasNoReceive()
    {
        await using var bus = CreateBus();
        var received = bus.Subscribe("all");
        await bus.ConnectAsync();
        using var trace = new TraceRecorder();

        await bus.Bus.PublishAsync(["group:nobody"], new byte[] { 1 }, PostgresOperations.SendGroup);
        await bus.Bus.PublishAsync(["all"], new byte[] { 1 });
        await received.ReadAsync().AsTask().WaitAsync(TestBus.Limit);

        Assert.Equal("send_all", Operation(await trace.WaitForReceiveAsync()));
        Assert.Single(trace.Receives);
    }

    // The span of the delivery is as long as its slowest client, and the logs of the delivery have its trace.
    [Fact]
    public async Task ReceiveIsCurrentDuringTheDeliveryAndEndsWithTheSlowestChannel()
    {
        await using var bus = CreateBus();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var current = new System.Collections.Concurrent.ConcurrentQueue<Activity?>();
        ActivityTraceId logged = default;
        bus.Logger.Logging = id => logged = id == 18 ? Activity.Current?.TraceId ?? default : logged;
        bus.Bus.Subscribe("group:slow", async _ =>
        {
            await release.Task;
            current.Enqueue(Activity.Current);
            throw new ArgumentException("secret");
        });
        bus.Bus.Subscribe("group:fast", _ =>
        {
            current.Enqueue(Activity.Current);
            return Task.CompletedTask;
        });
        await bus.ConnectAsync();
        using var trace = new TraceRecorder();

        await bus.Bus.PublishAsync(["group:fast", "group:slow"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        await TestBus.WaitUntilAsync(() => current.Count == 1);
        await bus.Bus.PublishAsync(["group:fast"], new byte[] { 2 }).WaitAsync(TestBus.Limit);
        await TestBus.WaitUntilAsync(() => current.Count == 2);
        await trace.WaitForReceiveAsync();
        Assert.NotEqual(current.First()!.TraceId, Assert.Single(trace.Receives).TraceId);
        release.SetResult();

        var slow = (await trace.WaitForReceivesAsync(2))[1];
        Assert.Equal(3, current.Count);
        Assert.Same(slow, current.First());
        Assert.Same(slow, current.Last());
        Assert.Equal(slow.TraceId, logged);
        Assert.Equal("System.ArgumentException", slow.GetTagItem("error.type"));
        Assert.Equal(ActivityStatusCode.Error, slow.Status);
        Assert.Null(slow.StatusDescription);
        Assert.Empty(slow.Events);
    }

    // One span for the batch, under its first send. The rest of the hub method isn't a child of any send.
    [Fact]
    public async Task CommandOfABatchBelongsToItsFirstTracedSend()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        using var release = new ManualResetEventSlim();
        bus.Executing = command =>
        {
            if (command.Carries("none"))
            {
                release.Wait(TestBus.Limit);
            }
        };
        Task first;
        using (ExecutionContext.SuppressFlow())
        {
            first = Task.Run(() => bus.Bus.PublishAsync(["none"], new byte[] { 0 }));
        }

        await TestBus.WaitUntilAsync(() => bus.Commands.Any(command => command.Carries("none")));
        using var trace = new TraceRecorder();
        var sent = Enumerable.Range(0, 3).Select(_ => bus.Bus.PublishAsync(["all"], new byte[] { 1 })).ToArray();
        release.Set();
        await Task.WhenAll([first, .. sent]).WaitAsync(TestBus.Limit);

        Assert.Same(trace.Call, Activity.Current);
        Assert.Equal(3, trace.Sends.Count);
        Assert.All(trace.Sends, send => Assert.Equal(trace.Call.SpanId, send.ParentSpanId));
        await TestBus.WaitUntilAsync(() => trace.Commands.Count > 0);
        Assert.Equal(trace.Sends.MinBy(send => send.StartTimeUtc)!.SpanId, Assert.Single(trace.Commands).ParentSpanId);
    }

    // What a hub method left running has a current activity that has already stopped, and .NET doesn't let it be set again.
    [Fact]
    public async Task CallerKeepsItsActivityEvenAfterItStopped()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        using var trace = new TraceRecorder();
        trace.Call.Stop();
        await Task.Yield();
        var before = Activity.Current;

        await Run();

        async Task Run()
        {
            using var stopped = new Activity("left running").SetParentId(trace.Call.TraceId, trace.Call.SpanId, ActivityTraceFlags.Recorded).Start();
            await StopElsewhereAsync(stopped);
            Assert.Same(stopped, Activity.Current);
            for (var i = 0; i < 2; i++)
            {
                await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
                Assert.Same(stopped, Activity.Current);
            }

            Assert.All(trace.Sends, send => Assert.Equal(stopped.SpanId, send.ParentSpanId));
            Assert.Equal(2, trace.Sends.Count);
        }

        Assert.Same(before, Activity.Current);

        static async Task StopElsewhereAsync(Activity activity)
        {
            await Task.Yield();
            activity.Stop();
        }
    }

    [Fact]
    public async Task CallerKeepsItsActivityWithTheFlowSuppressed()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        using var trace = new TraceRecorder();
        Task sent;
        using (ExecutionContext.SuppressFlow())
        {
            sent = bus.Bus.PublishAsync(["all"], new byte[] { 1 });
            Assert.Same(trace.Call, Activity.Current);
        }

        await sent.WaitAsync(TestBus.Limit);
        Assert.Equal(trace.Call.SpanId, Assert.Single(trace.Sends).ParentSpanId);
    }

    [Fact]
    public async Task CallerKeepsAStoppedActivityWithTheFlowSuppressed()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        using var trace = new TraceRecorder();
        await StopElsewhereAsync(trace.Call);
        Task sent;
        using (ExecutionContext.SuppressFlow())
        {
            sent = bus.Bus.PublishAsync(["all"], new byte[] { 1 });
            Assert.True(ExecutionContext.IsFlowSuppressed());
            Assert.Same(trace.Call, Activity.Current);
        }

        await sent.WaitAsync(TestBus.Limit);

        static async Task StopElsewhereAsync(Activity activity)
        {
            await Task.Yield();
            activity.Stop();
        }
    }

    // In the pool that the library creates: the probe, LISTEN and UNLISTEN have no span, and the batch of a traced message
    // has one. The same connections without the filter show that the test would see them.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task InternalCommandsAreTracedOnlyWithoutTheFilter(bool filtered)
    {
        var name = "filter_" + Guid.NewGuid().ToString("N")[..16];
        var settings = new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { ApplicationName = name };
        var pool = "DotSeal.SignalR:" + name;
        var commands = new System.Collections.Concurrent.ConcurrentQueue<string>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Npgsql",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (Equals(activity.GetTagItem("db.npgsql.data_source"), pool) && activity.GetTagItem("db.query.text") is string text)
                {
                    commands.Enqueue(text);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        var dataSource = filtered
            ? PostgresHubLifetimeManager<Hub>.CreateDataSource(settings.ConnectionString, name)
            : new NpgsqlDataSourceBuilder(settings.ConnectionString) { Name = pool }.Build();
        await using (var bus = new TestBus(postgres, _prefix, mode, idleTimeout: TimeSpan.FromMilliseconds(100), dataSource: dataSource))
        {
            await bus.ConnectAsync();
            await postgres.WaitForAsync($"SELECT count(*) = 2 FROM pg_stat_activity WHERE application_name = '{name}' AND query = 'SELECT 1'");
            if (filtered)
            {
                Assert.Empty(commands);
            }

            using var trace = new TraceRecorder();
            await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        }

        var kinds = commands.Select(text => text.Split(' ')[0] + (text == "SELECT 1" ? " 1" : "")).Distinct().Order(StringComparer.Ordinal);
        Assert.Equal(filtered ? ["SELECT"] : ["LISTEN", "SELECT", "SELECT 1", "UNLISTEN"], kinds);
    }

    // Marked names and content, sent in every way, with success and with failure.
    [Fact]
    public async Task NothingOfTheApplicationIsInTheTelemetry()
    {
        const string Mark = "private";
        using var server1 = new TestManager(postgres, _prefix, mode);
        using var server2 = new TestManager(postgres, _prefix, mode);
        await server1.ConnectAsync();
        await server2.ConnectAsync();
        using var client = new TestClient(Mark + "-user", connectionId: Mark + "-connection");
        await server2.EnterAsync(client);
        using var trace = new TraceRecorder();
        trace.Call.AddBaggage(Mark, Mark);
        var sender = server1.Manager;

        await sender.AddToGroupAsync(client.Id, Mark + "-group").WaitAsync(TestBus.Limit);
        await sender.SendAllExceptAsync(Mark + "Method", [Mark], [Mark]);
        await sender.SendGroupAsync(Mark + "-group", Mark, [Mark]);
        await sender.SendUserAsync(Mark + "-user", Mark, [Mark]);
        await sender.SendConnectionAsync(client.Id, Mark, [Mark]);
        await sender.Bus.PublishAsync([PostgresChannels.Group(Mark + "-group")], new byte[] { 0xC1 });
        await trace.WaitForReceivesAsync(6);
        await server1.StopAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => sender.SendUserAsync(Mark + "-user", Mark, [Mark]));

        var spans = trace.Sends.Concat(trace.Receives).ToArray();
        Assert.Equal(7 + 6, spans.Length);
        var texts = spans
            .SelectMany(span => span.TagObjects.Concat(span.Links.SelectMany(link => link.Tags ?? [])).Concat(span.Events.SelectMany(item => item.Tags))
                .SelectMany(tag => new[] { tag.Key, tag.Value?.ToString() })
                .Concat(span.Baggage.SelectMany(item => new[] { item.Key, item.Value }))
                .Concat([span.OperationName, span.DisplayName, span.StatusDescription, span.TraceStateString]))
            .Concat(server1.Metrics.All.Concat(server2.Metrics.All).SelectMany(measurement => measurement.Tags).SelectMany(tag => new[] { tag.Key, tag.Value?.ToString() }))
            .OfType<string>()
            .Distinct()
            .ToArray();
        Assert.Contains("invalid_message", texts);
        Assert.Contains("System.ObjectDisposedException", texts);
        Assert.All(texts, text =>
        {
            Assert.DoesNotContain(Mark, text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("signalr:", text, StringComparison.Ordinal);
            Assert.DoesNotContain("Host=", text, StringComparison.OrdinalIgnoreCase);
        });
    }

    private static string? Operation(Activity activity) => (string?)activity.GetTagItem("dotseal.signalr.postgresql.operation");

    private static void AssertTags(Activity activity, params (string Key, object? Value)[] expected)
        => Assert.Equal(expected, activity.TagObjects.Select(tag => (tag.Key, tag.Value)));
}
