using System.Diagnostics.Metrics;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

[Collection(PostgresCollection.Name)]
public sealed class DedicatedPostgresMetricsTests(PostgresFixture postgres) : PostgresMetricsTests(postgres, ChannelMode.Dedicated);

[Collection(PostgresCollection.Name)]
public sealed class SharedPostgresMetricsTests(PostgresFixture postgres) : PostgresMetricsTests(postgres, ChannelMode.Shared);

public abstract class PostgresMetricsTests(PostgresFixture postgres, ChannelMode mode)
{
    private static readonly TimeSpan CheckTimeout = TimeSpan.FromSeconds(30);

    private readonly string _prefix = Guid.NewGuid().ToString("N");

    private TestBus CreateBus(bool manualTime = false) => new(postgres, _prefix, mode, manualTime: manualTime);

    // The names, the units and the buckets are a contract with whoever has a dashboard.
    [Fact]
    public async Task InstrumentsOfOneHub()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        var instruments = new List<Instrument>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, _) =>
            {
                if (instrument.Meter == bus.Metrics.Metrics.Meter)
                {
                    instruments.Add(instrument);
                }
            },
        };
        listener.Start();

        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);

        Assert.All(instruments, instrument => Assert.False(string.IsNullOrEmpty(instrument.Description)));
        Assert.Equal(
        [
            "dotseal.signalr.postgresql.active_listeners ObservableUpDownCounter`1 {listener}",
            "dotseal.signalr.postgresql.connection_failures Counter`1 {failure}",
            "dotseal.signalr.postgresql.queued_deliveries ObservableUpDownCounter`1 {delivery}",
            "dotseal.signalr.postgresql.queued_sends ObservableUpDownCounter`1 {message}",
            "dotseal.signalr.postgresql.received_messages Counter`1 {message}",
            "dotseal.signalr.postgresql.send.duration Histogram`1 s",
            "dotseal.signalr.postgresql.sent_messages Counter`1 {message}",
        ], instruments.Select(instrument => $"{instrument.Name} {instrument.GetType().Name} {instrument.Unit}").Order(StringComparer.Ordinal));
        Assert.Equal([0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30],
            bus.Metrics.Metrics.SendDuration.Advice!.HistogramBucketBoundaries!);
        Assert.Equal(1, bus.Metrics.Observe("active_listeners"));
        Assert.All(bus.Metrics.All, measurement => Assert.Contains(new("dotseal.signalr.hub", "TestHub"), measurement.Tags));
    }

    // The value says which method the application called, and what each server received.
    [Fact]
    public async Task EveryWayOfSendingHasItsOperation()
    {
        using var server1 = new TestManager(postgres, _prefix, mode);
        using var server2 = new TestManager(postgres, _prefix, mode);
        await server1.ConnectAsync();
        await server2.ConnectAsync();
        using var client = new TestClient("user");
        await server2.EnterAsync(client);
        var sender = server1.Manager;

        await sender.AddToGroupAsync(client.Id, "group").WaitAsync(TestBus.Limit);
        await sender.SendAllAsync("Hello", []);
        await sender.SendAllExceptAsync("Hello", [], ["other"]);
        await sender.SendGroupAsync("group", "Hello", []);
        await sender.SendGroupExceptAsync("group", "Hello", [], ["other"]);
        await sender.SendGroupsAsync(["group", "nobody"], "Hello", []);
        await sender.SendUserAsync("user", "Hello", []);
        await sender.SendUsersAsync(["user", "nobody"], "Hello", []);
        await sender.SendConnectionAsync(client.Id, "Hello", []);
        await sender.SendConnectionsAsync([client.Id, "nobody"], "Hello", []);
        using var canceled = new CancellationTokenSource();
        var result = sender.InvokeConnectionAsync<string>(client.Id, "Hello", [], canceled.Token);

        await server2.Metrics.WaitAsync("received_messages",
            "operation=invoke_connection: 1", "operation=send_all: 2", "operation=send_connection: 2", "operation=send_group: 3", "operation=send_user: 2");
        await canceled.CancelAsync();
        await Assert.ThrowsAnyAsync<Exception>(() => result);

        // The request can arrive before its sender reads the reply of the commit.
        await server1.Metrics.WaitAsync("sent_messages",
            "operation=change_group: 1", "operation=invoke_connection: 1", "operation=send_all: 2", "operation=send_connection: 1",
            "operation=send_connections: 1", "operation=send_group: 2", "operation=send_groups: 1", "operation=send_user: 1", "operation=send_users: 1");
        await server1.Metrics.WaitAsync("send.duration", ": 11");

        // PostgreSQL delivers the messages to all to their sender too. The answers of the second server count nowhere.
        await server1.Metrics.WaitAsync("received_messages", "operation=send_all: 2");
        Assert.Empty(server2.Metrics.Read("sent_messages"));
    }

    [Fact]
    public async Task WhatDoesntGoThroughTheBackplaneIsntCounted()
    {
        using var server = new TestManager(postgres, _prefix, mode);
        await server.ConnectAsync();
        using var client = new TestClient();
        await server.EnterAsync(client);

        await server.Manager.SendUsersAsync([], "Hello", []);
        await server.Manager.SendGroupsAsync([], "Hello", []);
        await server.Manager.SendConnectionAsync(client.Id, "Hello", []);
        await server.Manager.SendGroupAsync("nobody", "Hello", []);

        Assert.Equal(["operation=send_group: 1"], server.Metrics.Read("sent_messages"));
        Assert.Empty(server.Metrics.Read("received_messages"));
    }

    // Everything that takes a place counts here, also the answers to the other servers.
    [Fact]
    public async Task QueuedSendsAreTheOnesNotCommitted()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        using var release = new ManualResetEventSlim();
        bus.Executing = command =>
        {
            if (command.Carries("all"))
            {
                release.Wait(TestBus.Limit);
            }
        };

        var sent = new[]
        {
            bus.Bus.PublishAsync(["all"], new byte[] { 1 }),
            bus.Bus.PublishAsync(["all"], new byte[] { 2 }),
            bus.Bus.AnswerAsync(PostgresChannels.Ack, new byte[] { 3 }, bus.ServerName),
        };

        Assert.Equal(3, bus.Metrics.Observe("queued_sends"));
        Assert.Empty(bus.Metrics.Read("sent_messages"));
        release.Set();
        await Task.WhenAll(sent).WaitAsync(TestBus.Limit);
        Assert.Equal(0, bus.Metrics.Observe("queued_sends"));
        Assert.Equal(["operation=send_all: 2"], bus.Metrics.Read("sent_messages"));
    }

    [Fact]
    public async Task QueuedDeliveriesWaitForTheClient()
    {
        await using var bus = CreateBus();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bus.Bus.Subscribe("group:a", _ => release.Task);
        await bus.ConnectAsync();

        for (var i = 0; i < 3; i++)
        {
            await bus.Bus.PublishAsync(["group:a"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        }

        await TestBus.WaitUntilAsync(() => bus.Metrics.Observe("queued_deliveries") == 3);
        Assert.Empty(bus.Metrics.Read("received_messages"));
        release.SetResult();
        await bus.Metrics.WaitAsync("received_messages", "operation=send_group: 3");
        await TestBus.WaitUntilAsync(() => bus.Metrics.Observe("queued_deliveries") == 0);
    }

    // One message for three groups, whatever the number of queues where it fails and of lines in the log.
    [Fact]
    public async Task UnreadableMessageForThreeGroupsIsOneFailure()
    {
        await using var bus = CreateBus();
        foreach (var group in (string[])["group:a", "group:b", "group:c"])
        {
            bus.Bus.Subscribe(group, message =>
            {
                PostgresProtocol.ReadInvocation(message.Content);
                return Task.CompletedTask;
            });
        }

        await bus.ConnectAsync();
        await bus.Bus.PublishAsync(["group:a", "group:b", "group:c"], new byte[] { 0xC1 }).WaitAsync(TestBus.Limit);

        await bus.Logger.WaitForAsync(16, count: 3);
        await bus.Metrics.WaitAsync("received_messages", "operation=send_group error.type=invalid_message: 1");
    }

    // Sent by hand to the channel of the hub. An internal message only counts when it fails, and without an operation.
    [Fact]
    public async Task DiscardedMessagesCountOnceWithTheirReason()
    {
        await using var bus = CreateBus();
        bus.Bus.Subscribe("all", _ => throw new ArgumentException("text"));
        bus.Bus.Subscribe("groups", _ => throw new InvalidDataException());
        await bus.ConnectAsync();
        var parts = NotificationFormat.Split(new byte[12_000], 7);
        var later = NotificationFormat.Split(new byte[12_000], 6);
        string[] payloads =
        [
            "",
            "1",
            "2" + later[0][1..], "2" + later[1][1..], // one message of a later format, in two parts
            parts[1], parts[2], // without the first part
            Whole(new byte[] { 0x91, 0x90 }, 8), Whole(new byte[] { 0x91, 0x90 }, 8), // two copies of an invalid envelope
            Whole(new PostgresEnvelope(["check"], new byte[] { 0x90 }).Write(), 9),
            Whole(new PostgresEnvelope(["wake"], new byte[] { 0x90 }).Write(), 10),
            Whole(new PostgresEnvelope(["groups"], new byte[] { 0x90 }).Write(), 11),
            Whole(new PostgresEnvelope(["all"], new byte[] { 0x90 }).Write(), 12),
        ];

        foreach (var payload in payloads)
        {
            await postgres.ExecuteAsync("SELECT pg_notify($1, $2)", bus.Channels.GetChannel("all"), payload);
        }

        await bus.Metrics.WaitAsync("received_messages",
            "error.type=invalid_message: 6", "error.type=unsupported_version: 1", "operation=send_all error.type=System.ArgumentException: 1");

        static string Whole(byte[] envelope, ulong id) => NotificationFormat.Split(envelope, id)[0];
    }

    [Theory]
    [InlineData(false)] // the bus is stopping
    [InlineData(true)] // the publisher stopped first, between the check of the bus and its own
    public async Task SendRefusedByTheStopIsAFailureWithoutDuration(bool inThePublisher)
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();
        using var trace = new TraceRecorder();
        await (inThePublisher ? bus.Bus.Publisher.StopAsync(Task.Delay(TestBus.Limit)) : bus.Bus.DisposeAsync().AsTask());

        Assert.Throws<ObjectDisposedException>(() => { _ = bus.Bus.PublishAsync(["all"], new byte[] { 1 }); });
        Assert.Throws<ObjectDisposedException>(() => { _ = bus.Bus.PublishAsync(["all"], new byte[] { 1 }, PostgresOperations.InvokeConnection); });

        // Nothing would be sent, so nothing was refused.
        Assert.Throws<ObjectDisposedException>(() => { _ = bus.Bus.PublishAsync([], new byte[] { 1 }); });

        Assert.Same(trace.Call, System.Diagnostics.Activity.Current);
        Assert.Equal(["operation=invoke_connection error.type=System.ObjectDisposedException: 1", "operation=send_all error.type=System.ObjectDisposedException: 1"],
            bus.Metrics.Read("sent_messages"));
        Assert.Empty(bus.Metrics.Read("send.duration"));
        Assert.Equal(2, trace.Sends.Count);
        Assert.All(trace.Sends, send => Assert.Equal("System.ObjectDisposedException", send.GetTagItem("error.type")));
    }

    // The connection opens and never worked, so nothing was lost.
    [Fact]
    public async Task DeniedPublishingIsAFailedSendAndNotALostConnection()
    {
        var name = "denied_metrics_" + _prefix;
        await postgres.ExecuteAsync($"CREATE DATABASE {name}");
        var secret = Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { Database = name };
        await using (var admin = NpgsqlDataSource.Create(settings.ConnectionString))
        await using (var command = admin.CreateCommand($"CREATE ROLE {name} LOGIN PASSWORD '{secret}'; REVOKE EXECUTE ON FUNCTION pg_notify(text, text) FROM PUBLIC"))
        {
            await command.ExecuteNonQueryAsync();
        }

        settings.Username = name;
        settings["Password"] = secret;
        await using var bus = new TestBus(postgres, _prefix, mode, connectionString: settings.ConnectionString);
        await bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit);
        using var trace = new TraceRecorder();

        await Assert.ThrowsAsync<PostgresException>(() => bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit));

        Assert.Equal(["operation=send_all error.type=42501: 1"], bus.Metrics.Read("sent_messages"));
        Assert.Equal(["error.type=42501: 1"], bus.Metrics.Read("send.duration"));
        Assert.Empty(bus.Metrics.Read("connection_failures"));

        // The type of the error and never its text.
        var send = Assert.Single(trace.Sends);
        Assert.Equal("42501", send.GetTagItem("error.type"));
        Assert.Equal(System.Diagnostics.ActivityStatusCode.Error, send.Status);
        Assert.Null(send.StatusDescription);
        Assert.Empty(send.Events);
    }

    [Fact]
    public async Task ConnectionFailuresCountOncePerLoss()
    {
        await using var bus = CreateBus();
        await bus.ConnectAsync();

        for (var i = 1; i <= 2; i++)
        {
            await postgres.TerminateAsync(bus.ListenerProcessId);
            await bus.Logger.WaitForAsync(8, i);
            await bus.Logger.WaitForAsync(20, i + 1);
        }

        var listener = Assert.Single(bus.Metrics.Read("connection_failures"));
        Assert.StartsWith("connection.role=listen error.type=", listener);
        Assert.EndsWith(": 2", listener);

        await postgres.TerminateAsync(bus.PublisherProcessId);
        await Assert.ThrowsAnyAsync<NpgsqlException>(() => bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit));
        await TestBus.WaitUntilAsync(() => bus.Metrics.Read("connection_failures").Length == 2);
        Assert.StartsWith("connection.role=publish error.type=", bus.Metrics.Read("connection_failures")[1]);
        Assert.EndsWith(": 1", bus.Metrics.Read("connection_failures")[1]);
        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);

        await bus.Bus.DisposeAsync();
        Assert.Equal(3, bus.Metrics.All.Count(measurement => measurement.Name.EndsWith("connection_failures", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task OnlyAConnectionThatWorkedCountsAsAFailure()
    {
        await using var proxy = postgres.CreateProxy();
        proxy.Cut();
        await using var bus = new TestBus(postgres, _prefix, mode, connectionString: postgres.Through(proxy));

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => bus.Bus.ConnectAsync().WaitAsync(TestBus.Limit));
        await bus.Logger.WaitForAsync(23);

        Assert.Empty(bus.Metrics.Read("connection_failures"));
        Assert.Equal(0, bus.Metrics.Observe("active_listeners"));
        proxy.Restore();
        await bus.Logger.WaitForAsync(20);
        Assert.Equal(1, bus.Metrics.Observe("active_listeners"));
        await bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit);
        proxy.Cut();
        await TestBus.WaitUntilAsync(() => bus.Metrics.Observe("active_listeners") == 0);

        // One loss for each connection, whatever the number of attempts that fail afterwards.
        for (var i = 0; i < 2; i++)
        {
            await Assert.ThrowsAnyAsync<NpgsqlException>(() => bus.Bus.PublishAsync(["all"], new byte[] { 1 }).WaitAsync(TestBus.Limit));
        }

        await TestBus.WaitUntilAsync(() => bus.Metrics.Read("connection_failures").Length == 2);
        Assert.All(bus.Metrics.Read("connection_failures"), line => Assert.EndsWith(": 1", line));
    }

    // Behind a pooler in transaction mode LISTEN works and nothing arrives. Here the two connections are in different
    // databases, and the check that arrives late is sent by hand.
    [Fact]
    public async Task ListenerThatDoesntHearIsntActiveUntilItHears()
    {
        var database = "other_metrics_" + _prefix;
        await postgres.ExecuteAsync($"CREATE DATABASE {database}");
        await using var here = NpgsqlDataSource.Create(postgres.ConnectionString);
        await using var there = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { Database = database }.ConnectionString);
        using var metrics = new MetricRecorder();
        var time = new ManualTimeProvider();
        var logger = new RecordingLogger();
        using var telemetry = new PostgresTelemetry(metrics.Metrics, "TestHub", logger);
        var server = Guid.NewGuid().ToString("N");
        var channels = new PostgresChannels(_prefix, "TestHub", server, mode);
        var publisher = new PostgresPublisher(there, channels, server, mode, telemetry, logger, time);
        var listener = new PostgresListener(here, publisher, channels, server, mode, (_, _, _) => { }, telemetry, logger, time);
        try
        {
            await listener.ConnectAsync().WaitAsync(TestBus.Limit);
            Assert.Equal(1, metrics.Observe("active_listeners"));
            publisher.Start();

            await time.FireUntilAsync(CheckTimeout, () => logger.Entries.Any(entry => entry.Id == 19));
            Assert.Equal(0, metrics.Observe("active_listeners"));

            var check = new PostgresEnvelope(["check"], PostgresEnvelope.WriteCheck(server, mode)).Write();
            await postgres.ExecuteAsync("SELECT pg_notify($1, $2)", channels.GetChannel("check"), NotificationFormat.Split(check, 1)[0]);
            await TestBus.WaitUntilAsync(() => metrics.Observe("active_listeners") == 1);
        }
        finally
        {
            var deadline = Task.Delay(TestBus.Limit);
            await listener.StopAsync(deadline);
            await publisher.StopAsync(deadline);
        }
    }
}

// Where the meter comes from.
public sealed class PostgresMeterTests
{
    private const string ConnectionString = "Host=db.invalid;Username=app";

    public sealed class FirstHub : Hub;

    public sealed class SecondHub : Hub;

    [Fact]
    public void AddPostgresUsesTheFactoryOfTheContainer()
    {
        using var first = Build();
        using var second = Build();

        var metrics = first.GetRequiredService<IOptions<PostgresOptions>>().Value.Metrics!;

        Assert.Equal("DotSeal.AspNetCore.SignalR.PostgreSQL", metrics.Meter.Name);
        Assert.Same(first.GetRequiredService<IMeterFactory>(), metrics.Meter.Scope);
        Assert.NotSame(metrics, second.GetRequiredService<IOptions<PostgresOptions>>().Value.Metrics);
    }

    // One instrument with a measurement for each hub, also for whoever starts to listen after them.
    [Fact]
    public void HubsOfAContainerShareTheInstrumentsUntilTheyStop()
    {
        using var services = Build();
        var metrics = services.GetRequiredService<IOptions<PostgresOptions>>().Value.Metrics!;
        services.GetRequiredService<HubLifetimeManager<FirstHub>>();
        services.GetRequiredService<HubLifetimeManager<SecondHub>>();

        Assert.Equal([typeof(FirstHub).ToString(), typeof(SecondHub).ToString()], ReadHubs(metrics.Meter));
        ((IDisposable)services.GetRequiredService<HubLifetimeManager<FirstHub>>()).Dispose();
        Assert.Equal([typeof(SecondHub).ToString()], ReadHubs(metrics.Meter));
    }

    // As in the README: the options have no metrics, and the hub uses the meter of the process.
    [Fact]
    public void HubRegisteredByHandUsesTheSharedMeter()
    {
        var builder = new ServiceCollection();
        builder.AddLogging().AddSignalR();
        builder.Configure<PostgresOptions>(options => options.ConnectionString = ConnectionString);
        builder.AddSingleton<HubLifetimeManager<FirstHub>, PostgresHubLifetimeManager<FirstHub>>();
        using var services = builder.BuildServiceProvider();
        services.GetRequiredService<HubLifetimeManager<FirstHub>>();

        Assert.Equal("DotSeal.AspNetCore.SignalR.PostgreSQL", PostgresMetrics.Shared.Meter.Name);
        Assert.Contains(typeof(FirstHub).ToString(), ReadHubs(PostgresMetrics.Shared.Meter));
    }

    private static ServiceProvider Build()
    {
        var services = new ServiceCollection();
        services.AddLogging().AddSignalR().AddPostgres(ConnectionString);
        return services.BuildServiceProvider();
    }

    private static List<string> ReadHubs(Meter meter)
    {
        var hubs = new List<string>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter == meter && instrument.Name.EndsWith("active_listeners", StringComparison.Ordinal))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) => hubs.Add((string)tags[0].Value!));
        listener.Start();
        listener.RecordObservableInstruments();
        return hubs;
    }
}
