using System.Data.Common;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;

internal sealed class PostgresOptionsSetup(IServiceProvider services, PostgresMetrics metrics) : IPostConfigureOptions<PostgresOptions>
{
    private readonly IServiceProvider _services = services;

    // With no connection configured, uses the NpgsqlDataSource registered in the services.
    public void PostConfigure(string? name, PostgresOptions options)
    {
        if (options.DataSource is null && options.ConnectionString is null)
        {
            options.DataSource = _services.GetService<NpgsqlDataSource>();
        }

        options.Metrics = metrics;
    }

    // Called by the manager's constructor, so it also covers a manager registered by hand. No message may
    // carry the connection string.
    public static void Validate(PostgresOptions options)
    {
        if (!Enum.IsDefined(options.ChannelMode))
        {
            throw Invalid($"Unsupported value '{options.ChannelMode}' for PostgresOptions.ChannelMode.");
        }

        var connectionString = options.DataSource?.ConnectionString ?? options.ConnectionString;
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            throw Invalid("Set PostgresOptions.ConnectionString or PostgresOptions.DataSource, or register an NpgsqlDataSource.");
        }

        // Read before NpgsqlConnectionStringBuilder, which throws on this keyword from Npgsql 11 on.
        var keywords = new DbConnectionStringBuilder { ConnectionString = connectionString };
        if (keywords.TryGetValue("Multiplexing", out var value) && bool.TryParse(value.ToString(), out var multiplexing) && multiplexing)
        {
            throw Invalid("Multiplexing is not supported by the SignalR backplane. Remove 'Multiplexing' from the connection string, or use a separate NpgsqlDataSource for SignalR.");
        }

        if (new NpgsqlConnectionStringBuilder(connectionString).Timeout == 0)
        {
            throw Invalid("'Timeout=0' is not supported by the SignalR backplane. Set a connection timeout greater than zero, or use a separate NpgsqlDataSource for SignalR.");
        }
    }

    private static OptionsValidationException Invalid(string message)
        => new(Options.DefaultName, typeof(PostgresOptions), [message]);
}
