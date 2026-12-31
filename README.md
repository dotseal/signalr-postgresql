# DotSeal.AspNetCore.SignalR.PostgreSQL

[![CI](https://github.com/dotseal/signalr-postgresql/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/dotseal/signalr-postgresql/actions/workflows/ci.yml?query=branch%3Amain)
[![NuGet](https://img.shields.io/nuget/v/DotSeal.AspNetCore.SignalR.PostgreSQL)](https://www.nuget.org/packages/DotSeal.AspNetCore.SignalR.PostgreSQL)
[![License](https://img.shields.io/github/license/dotseal/signalr-postgresql)](https://github.com/dotseal/signalr-postgresql/blob/main/LICENSE.txt)
[![Quality gate](https://sonarcloud.io/api/project_badges/measure?project=dotseal_signalr-postgresql&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=dotseal_signalr-postgresql)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=dotseal_signalr-postgresql&metric=coverage)](https://sonarcloud.io/summary/new_code?id=dotseal_signalr-postgresql)

A PostgreSQL backplane for ASP.NET Core SignalR, built on `LISTEN`/`NOTIFY`. Several servers exchange SignalR messages through the PostgreSQL database that the application already has, without Redis.

It is a port of Microsoft's Redis backplane (`Microsoft.AspNetCore.SignalR.StackExchangeRedis`), with the same behavior wherever PostgreSQL allows it. It creates no tables or other objects in the database.

This is an independent project. It is not a Microsoft product, and Microsoft doesn't support it. PostgreSQL is a registered trademark of the PostgreSQL Community Association of Canada, which isn't affiliated with this project and doesn't endorse it.

One person maintains it in their spare time. Issues and pull requests are welcome, and the maintainer does their best to answer them in good time, but there is no guaranteed response time.

AI tools help develop this project, and the maintainer answers for every change. [CONTRIBUTING.md](https://github.com/dotseal/signalr-postgresql/blob/main/CONTRIBUTING.md) has the rules for contributing with AI, and [AGENTS.md](https://github.com/dotseal/signalr-postgresql/blob/main/AGENTS.md) has the guidance for coding agents.

## Get started

```
dotnet add package DotSeal.AspNetCore.SignalR.PostgreSQL
```

Pass a connection string:

```csharp
builder.Services.AddSignalR().AddPostgres(connectionString);
```

Or use the `NpgsqlDataSource` registered in the services, for example by .NET Aspire:

```csharp
builder.Services.AddNpgsqlDataSource(connectionString);
builder.Services.AddSignalR().AddPostgres();
```

With Npgsql 10, `AddNpgsqlDataSource` is in the `Npgsql.DependencyInjection` package. With Npgsql 11, it is in `Npgsql`.

| | Supported |
|---|---|
| .NET | 10 (10.0.15 or later) and 11 |
| Npgsql | 10.0.4 or later, and 11 |
| PostgreSQL | 15 or later. Use the latest minor release of your version |

## What to expect

- **A message published while a server is disconnected from the database is lost for that server.** `NOTIFY` keeps nothing for who isn't listening. When `SendAsync` completes, PostgreSQL has committed the message; that doesn't prove that a client received it. Treat SignalR as a hint: let clients read the current state again when they reconnect.
- **Send a reference instead of large content.** There is no size limit, but throughput drops from about 100 KB per message, and a large message delays the ones behind it in the same hub.
- **A slow client delays the others in its groups.** Each server delivers the messages of a group one at a time, so the next one waits until every client of the group on that server has taken the current one. The same happens with the messages to a user and to all clients. The ones that wait stay in memory, without a limit.
- **Configure sticky sessions.** SignalR needs them with more than one server, whatever the backplane, unless every client uses only WebSockets and sets `SkipNegotiation`.
- **Each hub keeps two connections open on each server.** Count them in `max_connections` and in `Maximum Pool Size`.

### Client results

`InvokeAsync` on a client that is connected to another server works. Two things differ from the Redis backplane:

- If the connection doesn't exist, the call fails with an `IOException` after 10 to 15 seconds instead of at once.
- An error doesn't prove that the client didn't run the method. Calling again can run it twice. In the same way, an error when adding a connection to a group, or removing it, doesn't prove that nothing changed.

Always pass a `CancellationToken`. If the server that has the connection goes down after it accepted the request, only that token ends the wait.

## Choose a channel mode

```csharp
using DotSeal.AspNetCore.SignalR.PostgreSQL;

builder.Services.AddSignalR().AddPostgres(connectionString, options => options.ChannelMode = ChannelMode.Shared);
```

`Dedicated`, the default, works like the Redis backplane: each server receives only the messages sent to its own connections, users, and groups. Before PostgreSQL 19, every `NOTIFY` in the database makes each listening connection check its channels one by one, so database CPU grows with the number of channels. A server uses one channel for each connected client, user, and group it has. Consider `Shared` if you run PostgreSQL 15 to 18 with thousands of channels per server, or if you often send to long lists of users or connections. Measure with your own traffic.

**Every server must use the same mode.** With different modes, part of the messages to connections, users, and groups is lost, and a warning is logged. To change the mode, stop all servers and start them in the new one.

With `Dedicated`, prefer a group to a long list of users or connections: the content is repeated for each destination.

## Configure the connection

| Situation | What to do |
|---|---|
| A connection pooler, such as PgBouncer | Use a direct connection or session mode for SignalR. In transaction or statement mode, `LISTEN` succeeds and nothing arrives; an error is logged. On Neon, use the host without `-pooler`; on Supabase, port 5432 |
| An `NpgsqlDataSource` shared with the rest of the application | Prefer the connection string, which gives each hub its own pool, or a data source only for SignalR, with its own `Application Name`. When a connection of the backplane fails, it closes the idle connections of the data source, and while an error such as a denied permission lasts, it does so on every attempt, up to about once per second for each hub |
| `Timeout=0` or multiplexing | Not supported: the application fails at startup. Give SignalR another data source |
| `NpgsqlSlimDataSourceBuilder` | Call `EnableArrays()` |
| A data source from `WithTargetSession` | Use `TargetSessionAttributes.Primary`. The backplane doesn't change it, and a standby can't listen or publish |
| Several hosts | Opening a connection spends one `Timeout` on each host that is down. Lower it in the connection string |
| A host name that moves to another server | Nothing in the application: the backplane reconnects until it reaches the new server. A low DNS TTL makes it faster |
| Two installations of the application in one database | Set a different `ChannelPrefix` in each |
| Kerberos | Npgsql 10 can wait for credentials without a limit ([npgsql#6467](https://github.com/npgsql/npgsql/issues/6467)). If you don't use Kerberos, set `GSS Encryption Mode=Disable` |

`AddPostgres` applies to every hub, including the one of Blazor Server. To use the backplane in a single hub, register it without `AddPostgres`:

```csharp
using DotSeal.AspNetCore.SignalR.PostgreSQL;
using Microsoft.AspNetCore.SignalR;

builder.Services.AddSignalR();
builder.Services.Configure<PostgresOptions>(options => options.ConnectionString = connectionString);
builder.Services.AddSingleton<HubLifetimeManager<ChatHub>, PostgresHubLifetimeManager<ChatHub>>();
```

## Security

- **Whoever can connect to the database can read the messages and forge them.** PostgreSQL has no permissions for notification channels. If others use the database, give SignalR its own.
- **The PostgreSQL log can record message content.** With `log_statement` or `log_min_duration_statement`, a logged statement includes its parameters. Set `log_parameter_max_length = 0` for the role that SignalR uses, which takes a superuser or the `SET` privilege, or use a separate database with that setting.
- **Npgsql can record it too.** Don't turn on `Log Parameters` or `EnableParameterLogging()` in production.
- Messages aren't encrypted or signed. Use TLS between the servers and the database.

The backplane never writes message content or the connection string to its own log. Its metrics and spans don't have them either, nor the name of a user, group, connection, or channel, and the baggage of a trace isn't sent to the other servers. The spans of Npgsql have the text of its errors, which can include an address or a value. To report a vulnerability, see [SECURITY.md](https://github.com/dotseal/signalr-postgresql/blob/main/SECURITY.md).

## Operate

Alert on these events of the category `DotSeal.AspNetCore.SignalR.PostgreSQL.PostgresHubLifetimeManager`:

| Event | Meaning |
|---|---|
| `ConnectionFailed`, `ErrorConnecting` | This server doesn't receive messages from the others. It tries again until it succeeds, and then logs `ConnectionRestored` |
| `PublishFailed` | Messages from this server don't reach the others. It carries the SQLSTATE, and `PublishRestored` follows when it recovers |
| `CheckNotReceived` | Notifications don't arrive, usually because of a pooler |
| `ChannelModeMismatch` | Another server uses a different `ChannelMode` |

With metrics, alert also when `dotseal.signalr.postgresql.active_listeners` stays at 0 for more than a minute. A shorter time isn't enough: behind a pooler that drops notifications, it goes back to 1 for 30 seconds on each new connection.

- **A connection that dies without notice** takes about 35 seconds to be noticed. Clients stay connected and receive nothing from other servers meanwhile.
- **PostgreSQL has a single lock for `NOTIFY` in the whole instance.** A transaction that calls `NOTIFY` holds it until its commit ends, synchronous replication included, and everyone else waits, for up to about 30 seconds when a client connects or joins a group with `Dedicated`. Take `NOTIFY` out of long transactions, or use another instance. Look for `wait_event_type = 'Lock'` and `wait_event = 'object'` in `pg_stat_activity`.
- **The queue of `NOTIFY` holds 8 GB by default, and every send fails when it is full.** A session that ran `LISTEN` and left a transaction open, or stopped reading, holds the queue. Watch `pg_notification_queue_usage()`, and end the session with the old `xact_start`, or the one with `wait_event = 'ClientWrite'`.
- **Shutdown** takes up to 5 seconds for each hub, one after the other, plus up to 5 seconds of SignalR itself. Allow for both in the orchestrator. With the database down and no free threads in the thread pool, it can take a few seconds more.

The backplane wasn't tested with managed PostgreSQL services, with RDS Proxy, or with Kerberos while the credentials server is down.

### Logs, metrics and traces

The backplane writes to the logs of the application. Its metrics and traces have the name of the package, and Npgsql and SignalR have their own. With the `OpenTelemetry.Extensions.Hosting` package:

```csharp
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics.AddMeter("DotSeal.AspNetCore.SignalR.PostgreSQL", "Npgsql", "Microsoft.AspNetCore.Http.Connections"))
    .WithTracing(tracing => tracing.AddSource("DotSeal.AspNetCore.SignalR.PostgreSQL", "Npgsql", "Microsoft.AspNetCore.SignalR.Server"));
```

Add an exporter to each of them.

#### Metrics

The names start with `dotseal.signalr.postgresql.`, and every metric has the hub in `dotseal.signalr.hub`.

| Metric | Type | What it says | Other attributes |
|---|---|---|---|
| `sent_messages` | Counter | Messages that PostgreSQL committed or that failed | `dotseal.signalr.postgresql.operation`, `error.type` |
| `received_messages` | Counter | Messages that this server delivered or discarded | `dotseal.signalr.postgresql.operation`, `error.type` |
| `send.duration` | Histogram, in seconds | Time from the call to the commit or the failure, with the wait in the queue | `error.type` |
| `queued_sends` | UpDownCounter | Messages waiting for the commit | |
| `queued_deliveries` | UpDownCounter | Deliveries waiting for the clients of this server. It grows with a slow client | |
| `active_listeners` | UpDownCounter | 1 while this server receives notifications, and 0 while it doesn't | |
| `connection_failures` | Counter | Connections that worked and were lost | `dotseal.signalr.postgresql.connection.role` (`listen` or `publish`), `error.type` |

- **The operation** is the kind of send, and never its destination:

  | Operation | In | What the application did |
  |---|---|---|
  | `send_all`, `send_group`, `send_user`, `send_connection` | sent and received | Sent to all, or to one group, user or connection. The variants with `Except` are included |
  | `send_groups`, `send_users`, `send_connections` | sent | Sent to a list. Each server receives it as `send_group`, `send_user` or `send_connection` |
  | `invoke_connection` | sent and received | Asked a client for a result |
  | `change_group` | sent | Added a connection of another server to a group, or removed it. It isn't a message to clients, so leave it out when you add up what was sent |

- **`error.type` is only on failures.** It is the SQLSTATE when PostgreSQL answered with an error, and otherwise the type of the exception. A received message that was discarded has `invalid_message`, when it can't be read, or `unsupported_version`, when a server with another message format sent it. One discarded before it was read has no operation.
- **PostgreSQL also delivers a message to the server that sent it,** so `received_messages` includes the server's own messages.
- **A received message doesn't prove that a client got it.** A failure to write to a client is only logged.
- With a connection string, the pool of each hub is named `DotSeal.SignalR:<hub>`, such as `DotSeal.SignalR:ChatHub`, in `db.client.connection.pool.name`.

#### Traces

Each message has a `send` span inside the hub method that sent it, and a `receive` span on each server that delivers it.

- **The receive is in another trace, with a link to the send.** With sampling, one of the two can be missing.
- **The receive ends when the slowest client has taken the message.** With `Dedicated`, a message to several destinations on one server can reach some of them after the receive has ended. It is delivered, but the span doesn't show it.
- **The commands of the backplane appear inside the send,** and only with the source of the backplane added. The command of a batch is in the first traced message of the batch. The commands that the backplane runs by itself, such as the check of an idle connection, don't appear.
- **Opening a connection always has a span.** While the database is down, there is one for each attempt.
- **With your own `NpgsqlDataSource`, its tracing options apply,** so the commands that the backplane runs by itself appear too.

## Native AOT

The package works with Native AOT and trimming, and every change is tested as a native executable. SignalR itself has [limitations with Native AOT](https://learn.microsoft.com/aspnet/core/release-notes/aspnetcore-9.0#signalr-supports-trimming-and-native-aot): only the JSON protocol, with source generation, so neither MessagePack nor Newtonsoft.Json, and no strongly typed hubs.

## Versions

Versions follow [Semantic Versioning](https://semver.org). While the major version is 0, a new minor version can break the public API, the message format, or the channels, and the [release notes](https://github.com/dotseal/signalr-postgresql/releases) say how to upgrade. A patch version doesn't: servers with different patch versions work together, so a rolling deployment is safe.

## More

- [Architecture](https://github.com/dotseal/signalr-postgresql/blob/main/docs/architecture.md): how it works, and why
- [Contributing](https://github.com/dotseal/signalr-postgresql/blob/main/CONTRIBUTING.md)

Licensed under the [MIT license](https://github.com/dotseal/signalr-postgresql/blob/main/LICENSE.txt). Parts of the code come from ASP.NET Core; see [THIRD-PARTY-NOTICES.txt](https://github.com/dotseal/signalr-postgresql/blob/main/THIRD-PARTY-NOTICES.txt).
