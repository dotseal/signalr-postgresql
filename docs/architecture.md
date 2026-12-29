# Architecture

**Status:** accepted on 2026-12-24, for the 0.1 versions.

The backplane makes several ASP.NET Core servers with SignalR exchange messages through PostgreSQL. It is a port of Microsoft's Redis backplane: its `HubLifetimeManager` stays almost whole, and a new part takes the place of Redis. That part subscribes to channels, publishes, and delivers in order.

## Decisions

| Subject | Decision |
|---|---|
| Channels | Two modes, in the `ChannelMode` option. `Dedicated`, the default, has one channel for each connection, user, and group. `Shared` has two fixed channels, one for the hub and one for the server, and each server ignores what isn't for it. A single function chooses the channel; the rest of the code is the same |
| Message format | ASCII text of up to 7,999 bytes: a header of 33 characters, with the version in the first, and a body in base64. Inside is the MessagePack format of the Redis backplane. A message that doesn't fit is sent in parts, in one transaction, without a size limit |
| MessagePack | Internal code, without the package, in a folder that knows neither SignalR nor PostgreSQL |
| Listening | One connection for each hub on each server. It keeps the channels it wants and the ones PostgreSQL confirmed, and one pass takes the second set to the first. It reconnects forever, up to 5 seconds apart, probes an idle connection every 30 seconds, and checks on each connection that notifications do arrive |
| Publishing | Another connection for each hub on each server. One batch at a time, in one transaction, in order of arrival. While the connection is down, what wasn't sent waits up to 5 seconds, plus the attempt in progress |
| Shutdown | `Dispose` answers what it owes, publishes the queue and stops listening, within 5 seconds for each hub |
| Client results | The server that has the connection sends a receipt when the client's queue accepts the request. Without a receipt 10 to 15 seconds after the commit, the caller gets an `IOException` |
| Public API | `AddPostgres`, with the four forms of `AddStackExchangeRedis`; `PostgresOptions`; `ChannelMode`; `PostgresHubLifetimeManager<THub>`. `Timeout=0`, multiplexing and an invalid `ChannelMode` are rejected at startup |

### Channels

| Physical channel | Who listens | Carries |
|---|---|---|
| `signalr:<hub>` | every server of the hub | messages to all, group commands, the check; with `Shared`, also messages to connections, users, and groups |
| `signalr:<hub>:<server>` | one server | acknowledgments, receipts, client results |
| `signalr:<hub>:t:<hash>` | the servers that have that connection, user, or group; only with `Dedicated` | messages to it |

`<hub>` and `<hash>` come from SHA-256, in hexadecimal, and `<server>` is a random identifier. No name chosen by the application or by a user is ever part of a SQL command. The original name travels inside the message, and the receiver ignores a message for a name it doesn't have, so two names with the same hash don't mix.

## Why

- **A port, instead of new code.** Microsoft's manager already handles the race between joining a group and disconnecting, and isolates the hubs from each other.
- **`Dedicated` as the default.** It is how the Redis backplane works: each server receives only what is for it. Its cost before PostgreSQL 19 is documented.
- **`Shared` as an option.** Up to PostgreSQL 18, every listening connection wakes up on each `NOTIFY` in the database and walks its list of channels. On PostgreSQL 15, ignoring one notification took 4.8 µs of CPU with 2 channels and 123.3 µs with 10,000.
- **Own MessagePack code.** Version 4 of the package breaks at run time what was compiled against 2.5, which the Redis backplane uses. The internal code produced the same bytes in 60,000 of 60,000 messages.
- **Batches on a fixed connection.** With 128 callers, 7,516 to 9,732 messages per second, against 1,023 to 2,461 with one pooled connection for each message, and in order.
- **Receipts.** Redis says how many subscribers received a message, and `NOTIFY` doesn't. Without a receipt, a call to a connection that doesn't exist would never end.

The measurements are from prototypes, on a busy machine: read the times as orders of magnitude.

## Rejected

| Alternative | Reason |
|---|---|
| Canceling the wait for notifications to change channels | It sometimes closes the connection: 9 times in 79 |
| Choosing the mode by the version of PostgreSQL | While a database is upgraded, two servers would choose different modes |
| Preventing mixed modes with separate channel names | Messages to all would be lost too, without anyone noticing |
| Large messages in a table | It creates an object in the database and needs cleaning. It can come later, as an option |
| JSON, or one format for whole messages and another for parts | A whole message is the case of one part; two formats would be two code paths |
| One listening connection for all hubs | It needs a shared part that the public constructor, modeled on the Redis one, doesn't receive. The channels allow it later |
| Repeating a batch that failed | The commit may have happened, and the messages would be sent twice |
| A limit on the queues | It would block or lose messages |
| Encrypting or signing messages | The Redis backplane doesn't either. The trust boundary is the database |

## Consequences

- No new service, nothing created in the database, an API that users of the Redis backplane know, and one dependency, Npgsql.
- Two connections for each hub on each server, open all the time.
- Joining is slower with `Dedicated`, because it waits for `LISTEN`.
- A large message delays the ones behind it, and the queues in memory have no limit.
- A pooler in transaction or statement mode doesn't work.
- Whoever connects to the database can read and forge messages.
- This project maintains a MessagePack reader, which reads untrusted data.

The [README](../README.md) says what each of these means for an application.

## When to change this

Changing the message format, the channels, the public API, or what one server expects from another needs a new decision, recorded here with its date and reason, and a new minor version while the major version is 0. The message format has one exception: a patch version can add items to it, by the rules below.

### Adding to the message format

Servers with different patch versions work together, so a server has to read what a later version writes. Inside a message, each MessagePack array with a fixed layout, such as the envelope or a group command, can grow:

- **New items go at the end.** The reader ignores the items it doesn't know. The ones that exist keep their place, type and meaning.
- **A new item can be missing or nil.** A server that has no value for it leaves it out, or writes nil when another item comes after it. The reader takes both as no value.
- **A message still has to work for a server that ignores the new item.**

Anything else is a new version of the format, the first character of the header. A server discards a message with a version it doesn't know, and logs a warning. So one version of the library has to read the new format before a later one writes it, and every server has to be on the first before any moves to the second.
