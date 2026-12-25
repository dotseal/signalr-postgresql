using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Tests;

public sealed class PostgresOptionsTests
{
    private const string ValidString = "Host=db.invalid;Username=app";

    private const string NoSource = "Set PostgresOptions.ConnectionString or PostgresOptions.DataSource, or register an NpgsqlDataSource.";

    private const string Multiplexing = "Multiplexing is not supported by the SignalR backplane. Remove 'Multiplexing' from the connection string, or use a separate NpgsqlDataSource for SignalR.";

    private const string NoTimeout = "'Timeout=0' is not supported by the SignalR backplane. Set a connection timeout greater than zero, or use a separate NpgsqlDataSource for SignalR.";

    // Npgsql 11 removed multiplexing, so no data source can be built with it there.
    private static readonly bool NpgsqlHasMultiplexing = typeof(NpgsqlDataSource).Assembly.GetName().Version!.Major < 11;

    public sealed class TestHub : Hub;

    [Fact]
    public void WithoutArgumentsUsesTheRegisteredDataSource()
    {
        using var dataSource = NpgsqlDataSource.Create(ValidString);
        using var services = Build(builder => builder.AddPostgres(), dataSource);

        AssertManagerIsPostgres(services);
        Assert.Same(dataSource, Options(services).DataSource);
    }

    [Fact]
    public void WithAConnectionString()
    {
        using var services = Build(builder => builder.AddPostgres(ValidString));

        AssertManagerIsPostgres(services);
        Assert.Equal(ValidString, Options(services).ConnectionString);
        Assert.Equal(ChannelMode.Dedicated, Options(services).ChannelMode);
    }

    [Fact]
    public void WithACallback()
    {
        using var services = Build(builder => builder.AddPostgres(o =>
        {
            o.ConnectionString = ValidString;
            o.ChannelPrefix = "app1";
        }));

        AssertManagerIsPostgres(services);
        Assert.Equal("app1", Options(services).ChannelPrefix);
    }

    [Fact]
    public void WithAConnectionStringAndACallback()
    {
        using var services = Build(builder => builder.AddPostgres(ValidString, o => o.ChannelMode = ChannelMode.Shared));

        AssertManagerIsPostgres(services);
        Assert.Equal(ValidString, Options(services).ConnectionString);
        Assert.Equal(ChannelMode.Shared, Options(services).ChannelMode);
    }

    [Fact]
    public void CallingTwiceRegistersTheSetupOnce()
    {
        var services = new ServiceCollection();

        services.AddSignalR().AddPostgres(ValidString).AddPostgres(ValidString);

        Assert.Single(services, d => d.ServiceType == typeof(IPostConfigureOptions<PostgresOptions>));
    }

    [Fact]
    public void RejectsNullArguments()
    {
        ISignalRServerBuilder builder = new ServiceCollection().AddSignalR();

        Assert.Throws<ArgumentNullException>("signalrBuilder", () => default(ISignalRServerBuilder)!.AddPostgres());
        Assert.Throws<ArgumentNullException>("signalrBuilder", () => default(ISignalRServerBuilder)!.AddPostgres(ValidString));
        Assert.Throws<ArgumentNullException>("signalrBuilder", () => default(ISignalRServerBuilder)!.AddPostgres(o => { }));
        Assert.Throws<ArgumentNullException>("signalrBuilder", () => default(ISignalRServerBuilder)!.AddPostgres(ValidString, o => { }));
        Assert.Throws<ArgumentNullException>("connectionString", () => builder.AddPostgres(default(string)!));
        Assert.Throws<ArgumentNullException>("connectionString", () => builder.AddPostgres(default(string)!, o => { }));
        Assert.Throws<ArgumentNullException>("configure", () => builder.AddPostgres(default(Action<PostgresOptions>)!));
        Assert.Throws<ArgumentNullException>("configure", () => builder.AddPostgres(ValidString, default(Action<PostgresOptions>)!));
    }

    [Fact]
    public void DataSourceTakesPrecedenceOverConnectionStringAndService()
    {
        using var registered = NpgsqlDataSource.Create(ValidString);
        using var chosen = NpgsqlDataSource.Create(ValidString);
        using var services = Build(builder => builder.AddPostgres("Host=db.invalid;Timeout=0", o => o.DataSource = chosen), registered);

        AssertManagerIsPostgres(services);
        Assert.Same(chosen, Options(services).DataSource);
    }

    [Fact]
    public void ConnectionStringTakesPrecedenceOverService()
    {
        using var registered = NpgsqlDataSource.Create("Host=db.invalid;Timeout=0");
        using var services = Build(builder => builder.AddPostgres(ValidString), registered);

        AssertManagerIsPostgres(services);
        Assert.Null(Options(services).DataSource);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void RejectsMissingConnection(string? connectionString)
    {
        AssertRejected(NoSource, builder => builder.AddPostgres(o => o.ConnectionString = connectionString));
        AssertRejectedWhenRegisteredByHand(NoSource, o => o.ConnectionString = connectionString);
    }

    [Theory]
    [InlineData("Host=db.invalid;Multiplexing=true", Multiplexing)]
    [InlineData("Host=db.invalid;multiplexing=True", Multiplexing)]
    [InlineData("Host=db.invalid;Timeout=0", NoTimeout)]
    public void RejectsUnsupportedConnectionString(string connectionString, string message)
    {
        AssertRejected(message, builder => builder.AddPostgres(connectionString));
        AssertRejectedWhenRegisteredByHand(message, o => o.ConnectionString = connectionString);
    }

    // The keyword is only refused by Npgsql itself from version 11 on, and its message carries no other value.
    [Fact]
    public void MultiplexingOffIsLeftToNpgsql()
    {
        var secret = Guid.NewGuid().ToString("N");
        var connectionString = $"Host=db.invalid;Username=app;Password={secret};Multiplexing=false";
        using var services = Build(builder => builder.AddPostgres(connectionString));

        if (NpgsqlHasMultiplexing)
        {
            AssertManagerIsPostgres(services);
            return;
        }

        var exception = Assert.Throws<ArgumentException>(() => services.GetRequiredService<HubLifetimeManager<TestHub>>());
        Assert.DoesNotContain(secret, exception.ToString());
        Assert.DoesNotContain("db.invalid", exception.ToString());
    }

    [Theory]
    [InlineData("Host=db.invalid;Timeout=0", NoTimeout)]
    [InlineData("Host=db.invalid;Multiplexing=true", Multiplexing)]
    public void RejectsUnsupportedDataSource(string connectionString, string message)
    {
        if (message == Multiplexing && !NpgsqlHasMultiplexing)
        {
            return;
        }

        using var dataSource = NpgsqlDataSource.Create(connectionString);

        AssertRejected(message, builder => builder.AddPostgres(o => o.DataSource = dataSource));
        AssertRejected(message, builder => builder.AddPostgres(), dataSource);
        AssertRejectedWhenRegisteredByHand(message, o => o.DataSource = dataSource);
    }

    [Fact]
    public void RejectsUnknownChannelMode()
    {
        const string Message = "Unsupported value '7' for PostgresOptions.ChannelMode.";

        AssertRejected(Message, builder => builder.AddPostgres(ValidString, o => o.ChannelMode = (ChannelMode)7));
        AssertRejectedWhenRegisteredByHand(Message, o => o.ChannelMode = (ChannelMode)7);
        AssertRejected(Message, builder =>
        {
            builder.Services.Configure<PostgresOptions>(Configuration("7"));
            builder.AddPostgres(ValidString);
        });
    }

    [Fact]
    public void RejectsUnknownChannelModeTextInConfiguration()
    {
        using var services = Build(builder =>
        {
            builder.Services.Configure<PostgresOptions>(Configuration("Both"));
            builder.AddPostgres(ValidString);
        });

        Assert.Throws<InvalidOperationException>(() => services.GetRequiredService<HubLifetimeManager<TestHub>>());
    }

    [Fact]
    public void RejectionNeverCarriesTheConnectionString()
    {
        var secret = Guid.NewGuid().ToString("N");
        using var services = Build(builder => builder.AddPostgres($"Host=db.invalid;Password={secret};Timeout=0"));

        var exception = Assert.Throws<OptionsValidationException>(() => services.GetRequiredService<HubLifetimeManager<TestHub>>());

        Assert.DoesNotContain(secret, exception.ToString());
        Assert.DoesNotContain("db.invalid", exception.ToString());
    }

    private static IConfiguration Configuration(string channelMode)
        => new ConfigurationBuilder()
            .AddInMemoryCollection([new KeyValuePair<string, string?>("ChannelMode", channelMode)])
            .Build();

    private static ServiceProvider Build(Action<ISignalRServerBuilder> add, NpgsqlDataSource? registered = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        if (registered is not null)
        {
            services.AddSingleton(registered);
        }

        add(services.AddSignalR());
        return services.BuildServiceProvider();
    }

    private static PostgresOptions Options(IServiceProvider services)
        => services.GetRequiredService<IOptions<PostgresOptions>>().Value;

    private static void AssertManagerIsPostgres(IServiceProvider services)
        => Assert.IsType<PostgresHubLifetimeManager<TestHub>>(services.GetRequiredService<HubLifetimeManager<TestHub>>());

    private static void AssertRejected(string message, Action<ISignalRServerBuilder> add, NpgsqlDataSource? registered = null)
    {
        using var services = Build(add, registered);

        var exception = Assert.Throws<OptionsValidationException>(() => services.GetRequiredService<HubLifetimeManager<TestHub>>());

        Assert.Equal([message], exception.Failures);
    }

    // One hub only, without AddPostgres: the manager's constructor still checks the options.
    private static void AssertRejectedWhenRegisteredByHand(string message, Action<PostgresOptions> configure)
        => AssertRejected(message, builder =>
        {
            builder.Services.Configure(configure);
            builder.Services.AddSingleton<HubLifetimeManager<TestHub>, PostgresHubLifetimeManager<TestHub>>();
        });
}
