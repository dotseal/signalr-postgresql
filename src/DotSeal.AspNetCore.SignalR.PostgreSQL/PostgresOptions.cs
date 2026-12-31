using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Npgsql;

namespace DotSeal.AspNetCore.SignalR.PostgreSQL;

/// <summary>
/// Options used to configure <see cref="PostgresHubLifetimeManager{THub}"/>.
/// </summary>
public class PostgresOptions
{
    /// <summary>
    /// Gets or sets the connection string. Ignored when <see cref="DataSource"/> is set.
    /// </summary>
    /// <remarks>
    /// Each hub creates its own data source from it. If neither this nor <see cref="DataSource"/> is set, the
    /// <see cref="NpgsqlDataSource"/> registered in the services is used. <c>Timeout=0</c> and multiplexing aren't supported.
    /// </remarks>
    public string? ConnectionString { get; set; }

    /// <summary>
    /// Gets or sets the data source. The caller owns it: the backplane never disposes it.
    /// </summary>
    /// <remarks>
    /// The backplane closes the idle connections of the data source when its own connection fails, so prefer one that only
    /// SignalR uses. <c>Timeout=0</c> and multiplexing aren't supported.
    /// </remarks>
    public NpgsqlDataSource? DataSource { get; set; }

    /// <summary>
    /// Gets or sets a prefix that separates applications that share a database and a hub type name.
    /// </summary>
    public string? ChannelPrefix { get; set; }

    /// <summary>
    /// Gets or sets how messages sent to a connection, user, or group are distributed over PostgreSQL notification channels.
    /// </summary>
    /// <value>
    /// The default value is <see cref="ChannelMode.Dedicated"/>.
    /// </value>
    /// <remarks>
    /// This must be the same on all servers. While servers with different modes run at the same time, messages sent to a
    /// connection, user, or group by a server that uses <see cref="ChannelMode.Dedicated"/> don't reach servers that use
    /// <see cref="ChannelMode.Shared"/>, and a warning is logged.
    /// </remarks>
    public ChannelMode ChannelMode { get; set; } = ChannelMode.Dedicated;

    // Set by AddPostgres. The public constructor of the manager only receives these options.
    internal PostgresMetrics? Metrics { get; set; }
}
