// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using DotSeal.AspNetCore.SignalR.PostgreSQL;
using DotSeal.AspNetCore.SignalR.PostgreSQL.Internal;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Extension methods for configuring PostgreSQL-based scale-out for a SignalR Server in an <see cref="ISignalRServerBuilder" />.
/// </summary>
public static class PostgresDependencyInjectionExtensions
{
    /// <summary>
    /// Adds scale-out to a <see cref="ISignalRServerBuilder"/>, using a shared PostgreSQL server.
    /// </summary>
    /// <param name="signalrBuilder">The <see cref="ISignalRServerBuilder"/>.</param>
    /// <returns>The same instance of the <see cref="ISignalRServerBuilder"/> for chaining.</returns>
    /// <remarks>
    /// Uses the <see cref="Npgsql.NpgsqlDataSource"/> registered in the services, unless <see cref="PostgresOptions"/> has
    /// a connection string or a data source.
    /// </remarks>
    public static ISignalRServerBuilder AddPostgres(this ISignalRServerBuilder signalrBuilder)
    {
        ArgumentNullException.ThrowIfNull(signalrBuilder);

        return AddPostgres(signalrBuilder, o => { });
    }

    /// <summary>
    /// Adds scale-out to a <see cref="ISignalRServerBuilder"/>, using a shared PostgreSQL server.
    /// </summary>
    /// <param name="signalrBuilder">The <see cref="ISignalRServerBuilder"/>.</param>
    /// <param name="connectionString">The connection string used to connect to the PostgreSQL server.</param>
    /// <returns>The same instance of the <see cref="ISignalRServerBuilder"/> for chaining.</returns>
    public static ISignalRServerBuilder AddPostgres(this ISignalRServerBuilder signalrBuilder, string connectionString)
    {
        ArgumentNullException.ThrowIfNull(signalrBuilder);
        ArgumentNullException.ThrowIfNull(connectionString);

        return AddPostgres(signalrBuilder, o => o.ConnectionString = connectionString);
    }

    /// <summary>
    /// Adds scale-out to a <see cref="ISignalRServerBuilder"/>, using a shared PostgreSQL server.
    /// </summary>
    /// <param name="signalrBuilder">The <see cref="ISignalRServerBuilder"/>.</param>
    /// <param name="configure">A callback to configure the PostgreSQL options.</param>
    /// <returns>The same instance of the <see cref="ISignalRServerBuilder"/> for chaining.</returns>
    public static ISignalRServerBuilder AddPostgres(this ISignalRServerBuilder signalrBuilder, Action<PostgresOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(signalrBuilder);
        ArgumentNullException.ThrowIfNull(configure);

        signalrBuilder.Services.Configure(configure);
        signalrBuilder.Services.AddMetrics();
        signalrBuilder.Services.TryAddSingleton<PostgresMetrics>();
        signalrBuilder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IPostConfigureOptions<PostgresOptions>, PostgresOptionsSetup>());
        signalrBuilder.Services.AddSingleton(typeof(HubLifetimeManager<>), typeof(PostgresHubLifetimeManager<>));
        return signalrBuilder;
    }

    /// <summary>
    /// Adds scale-out to a <see cref="ISignalRServerBuilder"/>, using a shared PostgreSQL server.
    /// </summary>
    /// <param name="signalrBuilder">The <see cref="ISignalRServerBuilder"/>.</param>
    /// <param name="connectionString">The connection string used to connect to the PostgreSQL server.</param>
    /// <param name="configure">A callback to configure the PostgreSQL options.</param>
    /// <returns>The same instance of the <see cref="ISignalRServerBuilder"/> for chaining.</returns>
    public static ISignalRServerBuilder AddPostgres(this ISignalRServerBuilder signalrBuilder, string connectionString, Action<PostgresOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(signalrBuilder);
        ArgumentNullException.ThrowIfNull(connectionString);
        ArgumentNullException.ThrowIfNull(configure);

        return AddPostgres(signalrBuilder, o =>
        {
            o.ConnectionString = connectionString;
            configure(o);
        });
    }
}
