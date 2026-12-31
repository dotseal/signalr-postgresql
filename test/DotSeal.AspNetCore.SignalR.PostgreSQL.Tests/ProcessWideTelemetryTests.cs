using System.Diagnostics;
using System.Diagnostics.Metrics;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

// The source of the activities and the propagator belong to the process, so nothing else can run at the same time.
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class ProcessWideTelemetryCollection
{
    public const string Name = "Telemetry of the process";
}

[Collection(ProcessWideTelemetryCollection.Name)]
public sealed class ProcessWideTelemetryTests
{
    // Everything that runs for each message, with nobody listening to the meter or to the source.
    [Fact]
    public void NothingIsAllocatedWithNobodyListening()
    {
        using var services = new ServiceCollection().AddMetrics().BuildServiceProvider();
        using var telemetry = new PostgresTelemetry(new PostgresMetrics(services.GetRequiredService<IMeterFactory>()), "TestHub", new RecordingLogger());
        var receives = new PostgresReceiveTracker(telemetry);
        var envelope = new PostgresEnvelope(["group:a"], new byte[] { 1 });
        var exception = new InvalidOperationException();
        string[] ids = ["1", "2"];
        Run(1000);

        var before = GC.GetAllocatedBytesForCurrentThread();
        Run(1000);

        Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);

        void Run(int count)
        {
            for (var i = 0; i < count; i++)
            {
                var send = telemetry.StartSend(PostgresOperations.SendGroup, 1, 1);
                Assert.Null(send.Activity);
                _ = PostgresTraceContext.Write(send.Activity);
                telemetry.OnSendQueued();
                telemetry.OnSendEnded(send, TimeSpan.Zero, exception: null);
                telemetry.OnSendRefused(send, exception);
                telemetry.OnConnectionFailed(PostgresTelemetry.Listen, exception);

                receives.ReleaseIfHeld(receives.BeginWait());
                receives.Start(ids[i % 2]);
                Assert.Null(receives.Accept("group:a", envelope));
                telemetry.OnDeliveryQueued();
                telemetry.OnDeliveryEnded();
                receives.EndNotification();
                receives.EndWait();
            }
        }
    }

    // With this propagator, the context that .NET gives to a message is the one of whoever called the application.
    [Fact]
    public void LinkIsToTheSendWhateverThePropagator()
    {
        var previous = DistributedContextPropagator.Current;
        DistributedContextPropagator.Current = DistributedContextPropagator.CreatePassThroughPropagator();
        try
        {
            using var metrics = new MetricRecorder();
            using var telemetry = new PostgresTelemetry(metrics.Metrics, "TestHub", new RecordingLogger());
            using var trace = new TraceRecorder();
            var send = telemetry.StartSend(PostgresOperations.SendAll, 1, 1);
            var sent = new PostgresEnvelope(["all"], new byte[] { 1 }, traceContext: PostgresTraceContext.Write(send.Activity)).Write();

            telemetry.StartReceive("all", PostgresEnvelope.Read(sent))!.Release();

            Assert.Equal(send.Activity!.SpanId, Assert.Single(Assert.Single(trace.Receives).Links).Context.SpanId);
        }
        finally
        {
            DistributedContextPropagator.Current = previous;
        }
    }
}
