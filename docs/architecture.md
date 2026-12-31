# Architecture

**Status:** accepted on 2026-12-24, for the 0.1 versions. [Metrics and traces](#metrics-and-traces) were added on 2026-12-31, for 0.2.

The backplane makes several ASP.NET Core servers with SignalR exchange messages through PostgreSQL. It is a port of Microsoft's Redis backplane: its `HubLifetimeManager` stays almost whole, and a new part takes the place of Redis. That part subscribes to channels, publishes, and delivers in order.

## Decisions

| Subject | Decision |
|---|---|
| Channels | Two modes, in the `ChannelMode` option. `Dedicated`, the default, has one channel for each connection, user, and group. `Shared` has two fixed channels, one for the hub and one for the server, and each server ignores what isn't for it. A single function chooses the channel; the rest of the code is the same |
| Message format | ASCII text of up to 7,999 bytes: a header of 33 characters, with the version in the first, and a body in base64. Inside is the MessagePack format of the Redis backplane. A message that doesn't fit is sent in parts, in one transaction, without a size limit. Every copy of a message carries the same identifier |
| MessagePack | Internal code, without the package, in a folder that knows neither SignalR nor PostgreSQL |
| Listening | One connection for each hub on each server. It keeps the channels it wants and the ones PostgreSQL confirmed, and one pass takes the second set to the first. It reconnects forever, up to 5 seconds apart, probes an idle connection every 30 seconds, and checks on each connection that notifications do arrive |
| Publishing | Another connection for each hub on each server. One batch at a time, in one transaction, in order of arrival. While the connection is down, what wasn't sent waits up to 5 seconds, plus the attempt in progress |
| Shutdown | `Dispose` answers what it owes, publishes the queue and stops listening, within 5 seconds for each hub |
| Client results | The server that has the connection sends a receipt when the client's queue accepts the request. Without a receipt 10 to 15 seconds after the commit, the caller gets an `IOException` |
| Public API | `AddPostgres`, with the four forms of `AddStackExchangeRedis`; `PostgresOptions`; `ChannelMode`; `PostgresHubLifetimeManager<THub>`. `Timeout=0`, multiplexing and an invalid `ChannelMode` are rejected at startup |
| Metrics and traces | One `Meter` and one `ActivitySource`, named after the package. One span for each message sent and one for each server that receives it, linked and not parent and child. The trace context travels in the fourth item of the envelope |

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

## Metrics and traces

Decided on 2026-12-31, for 0.2.

The `Meter` and the `ActivitySource` are named `DotSeal.AspNetCore.SignalR.PostgreSQL`. The application turns them on with `AddMeter` and `AddSource`, and the library has no option for them. With nobody listening, the telemetry calls of a send allocate no memory, and a queued message takes 16 bytes more.

No metric or span of the library has message content, a connection string, or the name of a user, group, connection, or channel. Baggage never travels between servers, because the application can put personal data in it.

A listener of the application runs inside the calls of the library, and .NET lets what it throws come back. The library catches it and logs `TelemetryFailed`, the first time as a warning and then at the debug level, so a listener that fails doesn't stop the messages or the loops that send and receive them. This doesn't cover the spans of Npgsql: when a listener throws at the start of the command that publishes, the send fails, and when it throws at the end, the caller gets the exception although the message was sent.

### Metrics

The [README](../README.md#logs-metrics-and-traces) lists them.

- **The names are the library's own,** in the style of ASP.NET Core.
- **Every metric has the hub, and only the message counters have the operation,** such as a send to a group. It shows which kind of send dominates or fails, and never to whom. The README has its values. A received message has the kind of its destination, because a copy doesn't say whether it came from a list. The duration doesn't have it, because a batch mixes all kinds and they take the same time.
- **The queues and the listening state are read when metrics are collected.** They are right even when the collection starts after the application.
- **With `AddPostgres`, the `Meter` comes from the `IMeterFactory` of the services,** as in SignalR. A hub registered without `AddPostgres` uses a `Meter` shared by the process, because the public constructor doesn't receive a factory.

### Spans

| | Send | Receive |
|---|---|---|
| Operation name | `DotSeal.AspNetCore.SignalR.PostgreSQL.Send` | `DotSeal.AspNetCore.SignalR.PostgreSQL.Receive` |
| Display name | `send` and the type of the hub | `receive` and the type of the hub |
| Kind | `Producer` | `Consumer` |
| Parent | the activity of the caller, if there is one | none |
| Link | none | the send, when its trace context arrived and is valid |
| Starts | before the envelope is written | when the last part has arrived and the first channel of this server has accepted the message |
| Ends | at the commit or the failure | when the last channel that accepted the message has finished delivering it, and the listening loop has released it |
| Attributes | `dotseal.signalr.hub`, `dotseal.signalr.postgresql.operation`, `dotseal.signalr.postgresql.message.size` in bytes, `dotseal.signalr.postgresql.destination.count` | the same, without the count |

- **A link instead of a parent.** It is what OpenTelemetry recommends for messaging. The send and the receive are separate traces, so with sampling one of them can be missing. Whoever can write to the database can forge a link, as they can forge a message, but a link doesn't join anyone's trace or decide what is sampled.
- **The send never becomes the current activity of the caller.** The rest of the hub method would become its child. The send starts with no current activity and with its parent given explicitly, so ending it doesn't leave the caller's activity in the publishing loop either.
- **The receive starts with no current activity.** A notification can arrive during a `LISTEN`, and the receive would become a child of that command. During the delivery, the receive is the current activity, so the logs of the delivery have its trace.
- **One receive for each message on each server.** With `Dedicated`, a message to several channels arrives as one copy for each. The copies have the same identifier and leave one after the other in a transaction, so the listening loop only compares each one with the message before it. It holds the receive open until another identifier arrives, there is nothing left to read, it is about to send `LISTEN` or `UNLISTEN`, or it ends. It doesn't hold a receive that starts during a command, which can take 30 seconds. A copy that arrives after the receive ended is delivered, without a new span or count. Version 0.1 gives each copy its own identifier, so each of its copies counts as a receive.
- **The receive lasts as long as its slowest client.** A long span shows a delivery that is stuck, but only after it ends; until then, the queue metric shows it. For a client result, the receive ends when the client's queue accepts the request.
- **A successful receive doesn't prove that a client got the message.** A failure to write to a client is only logged, as in the Redis backplane.
- **An error has a type and no text.** `error.type` is the SQLSTATE, the type of the exception (the inner one, for an `NpgsqlException` that has it), or the reason for discarding the message. The text of an exception can contain an address or a value, and the log already has it. The spans of Npgsql do include it.
- **A group command has a send and no receive.** Every server receives it and only one acts on it. Acknowledgments, receipts, the results that clients return, checks and probes have no span, and neither does a message that the server ignores.

### Trace context in the envelope

The fourth item of the envelope is an array, `[traceparent]` or `[traceparent, tracestate]`, with text in the W3C format. Without a receipt, the third item is nil. It follows the rules in [Adding to the message format](#adding-to-the-message-format), so servers on 0.1 and 0.2 understand each other.

- **It is written only when the send has a recorded span.** Otherwise the envelope is the same, byte for byte, as in 0.1.
- **It never costs the message.** The reader skips the whole item first and interprets it afterwards. A `traceparent` that isn't valid means no link. A `tracestate` of more than 512 characters isn't written, and is ignored when read.
- **It doesn't go through the `DistributedContextPropagator` of the application.** With a propagator that only passes on what the application received, the link would point to whoever called the application instead of to the send. So turning propagation off in the application doesn't turn this off; leaving out `AddSource` does.

### Commands of Npgsql

- **The command of a batch runs under the first traced send in it.** Its span shows how much of the delay was the database. The other sends of the batch don't show the command, but their duration is right.
- **In the pool that the library creates, Npgsql traces a command only when there is a current activity.** The loops of the library run without one, so its internal commands don't appear: the probe, `LISTEN`, `UNLISTEN`, and a batch with no traced send. Filtering by the text of the probe would miss any command added later. The cost is that a slow `LISTEN` isn't in the traces, only in the metrics of Npgsql. An application that adds the source of Npgsql and not the one of the library sees no commands of the backplane.
- **Opening a connection is still traced.** It shows an outage and its reason, and repeats on every attempt while the database is down.
- **A data source that comes from the application keeps its own tracing options,** so the internal commands appear.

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
| Parent and child across servers | A trace would grow with the number of servers |
| The metric names of OpenTelemetry messaging | They are still in development |
| A span for each copy of a message | With `Dedicated`, one message would show as several on the same server |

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
