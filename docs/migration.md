# Migrate from Microsoft's Service Bus emulator

`servicebus-lite` replaces the Microsoft emulator’s Docker Compose stack and SQL
Server dependency with a headless local native broker (also available as a .NET
tool and managed debug build). It keeps the familiar AMQP port `5672`, HTTP
administration port `5300`, and `Config.json` shape while adding in-memory or
SQLite storage, runtime entity administration, and a separate offline Explorer
host.

Use the emulator on trusted local machines with synthetic data only;
see [SECURITY.md](../SECURITY.md) and [browser safety](browser-safety.md).

Stop any existing Microsoft emulator stack you own before reusing its ports:

```bash
docker compose ls
# In your old emulator directory:
docker compose down
```

## Endpoints

| Purpose | Default | Connection string or URL |
|---|---|---|
| AMQP messaging | `127.0.0.1:5672` | `Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;` |
| HTTP administration | `127.0.0.1:5300` | `Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;` |
| Readiness | `http://127.0.0.1:5300/health` | HTTP 200 `{"ready":true}` once AMQP is listening (HTTP 503 before) |
| Explorer / JSON API | `http://127.0.0.1:5301/$explorer/` | Separate managed host from the portable Explorer ZIP or `dotnet run --project src/ServiceBusLite.Explorer.Host` (or the bundled Explorer container image); broker must run as the same OS user with `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`; not served on `5300` and cannot cross container boundaries |

Keep AMQP and HTTP endpoints separate: messaging clients use the AMQP port and
`ServiceBusAdministrationClient` uses the HTTP port. Both require
`UseDevelopmentEmulator=true` in the default plaintext setup. The headless
broker always returns `404` for `/$explorer` and rejects
`SERVICEBUSLITE_UI_ENABLED=true`.

## Ways to run

The examples use [0.2.0](release-notes/0.2.0.md). For a standalone broker on
Windows, Linux or Apple Silicon macOS, see [native downloads](native-binaries.md).
The optional [Explorer](management-ui.md) runs separately as a portable ZIP or
bundled container image.

To run alongside Microsoft’s emulator during migration, override host ports with
`SERVICEBUSLITE_AMQP_PORT=15672` and `SERVICEBUSLITE_ADMIN_PORT=15300` (or
Docker port mappings) and wait for `/health` before connecting clients:

- **.NET tool:** run the headless broker directly from NuGet.org with
  `dnx ServiceBusLite@0.2.0` or install globally via
  [docs/dotnet-tool.md](dotnet-tool.md).
- **Docker:** pull the headless Native AOT broker image
  `ghcr.io/tombiddulph/servicebus-lite:0.2.0` (or
  `tombiddulph/servicebus-lite:0.2.0` on Docker Hub) via
  [docs/docker.md](docker.md). Explorer is not in the image.
- **Aspire 17:** use the `ServiceBusLite.Aspire.Hosting` package
  ([Aspire hosting](../src/ServiceBusLite.Aspire.Hosting/README.md)),
  Docker-free [Aspire tool launcher](aspire-tool.md), or
  [orders sample](../samples/Aspire/README.md). The container broker is
  headless; see [Aspire hosting](aspire.md) for the separate Explorer channel.
- **From source / managed debug:** run `dotnet run --project src/ServiceBusLite.Native`
  and, for Explorer, `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` plus
  `dotnet run --project src/ServiceBusLite.Explorer.Host`; see the
  [README quick start](../README.md#quick-start).

## Config.json compatibility

`SERVICEBUSLITE_CONFIG_PATH` accepts Microsoft’s `Config.json` structure (see
[samples/Config.json](../samples/Config.json)). Comments and trailing commas are
allowed; duplicate or unknown keys fail startup with the offending JSON path.

| Location | Supported properties |
|---|---|
| `UserConfig` | `Namespaces` (exactly one), optional `Logging.Type` (parsed only; does not configure broker logging) |
| Namespace | `Name`, `Queues`, `Topics` |
| Queue `Properties` | `Status`, `DeadLetteringOnMessageExpiration`, `DefaultMessageTimeToLive`, `DuplicateDetectionHistoryTimeWindow`, `EnablePartitioning` (compatibility metadata, not simulated), `LockDuration`, `MaxDeliveryCount`, `RequiresDuplicateDetection`, `RequiresSession`, local `ForwardTo`, `ForwardDeadLetteredMessagesTo` |
| Topic `Properties` | `Status`, `DefaultMessageTimeToLive`, `DuplicateDetectionHistoryTimeWindow`, `EnablePartitioning` (compatibility metadata, not simulated), `RequiresDuplicateDetection` |
| Subscription `Properties` | `Status`, `DeadLetteringOnMessageExpiration`, `DefaultMessageTimeToLive`, `LockDuration`, `MaxDeliveryCount`, `RequiresSession`, local `ForwardTo`, `ForwardDeadLetteredMessagesTo`, `Rules` |
| Rule `Properties` | `FilterType: "Sql"` (`SqlFilter.SqlExpression`, optional `Action.SqlExpression`) or `FilterType: "Correlation"` (`CorrelationFilter` scalar properties; no SQL actions) |

Entity names are unique case-insensitively within their scope. TTL and lock
durations must be positive ISO-8601 values; `MaxDeliveryCount` must be a
positive integer.

### Read-only configured topology

- **Topics, subscriptions, and rules** loaded from `Config.json` are
  configuration-owned and read-only for administration, Explorer, and the JSON
  API (messaging and Explorer routing previews still work). They reload on every
  startup; keep the same file when recovering configured subscription messages
  from SQLite.
- **Seeded queues** remain editable and deletable. Startup adds missing queues
  in one transaction, while existing stored SQLite queues take precedence over
  `Config.json` (logging a warning). Deleting a seeded queue is allowed, but
  restarting with the same `Config.json` recreates it empty.
- To test runtime rule or subscription mutations, create a topic and
  subscription via administration rather than `Config.json`.

### Feature differences and integration notes

- **Sessions, transactions, and auto-forwarding:** see
  [compatibility.md](compatibility.md) for supported semantics, staging bounds,
  and limits.
- **Filters and duplicate detection:** see [filters.md](filters.md) and
  [duplicate-detection.md](duplicate-detection.md).
- **Optional AMQP TLS and SAS:** see [tls-and-sas.md](tls-and-sas.md).
- **MassTransit 8.5.13:** requires local-only overrides (separate AMQP/HTTP
  clients, non-`/` separator and stable bus queue name). Service Bus Lite supports
  the default finite subscription `AutoDeleteOnIdle`; see
  [tests/masstransit/README.md](../tests/masstransit/README.md).
- **Partitioning compatibility:** partitioned entities are not simulated, but
  `EnablePartitioning` on queues and topics, plus message `PartitionKey` and
  `ViaPartitionKey`, are accepted and round-tripped as compatibility metadata.
  `PartitionKey` is limited to 128 characters and must match `SessionId` when
  both are set on partitioned or session-enabled entities. A startup or
  entity-creation warning notes that partitioning is not simulated.
- **Unsupported features:** JMS, AMQP over WebSockets, global transactions,
  remote forwarding, Entra/RBAC, and ARM management; see
  [scope.md](scope.md).

## Runtime administration and storage

Point administration clients at the HTTP listener (`5300`), never the AMQP port:

```csharp
var admin = new ServiceBusAdministrationClient(
    "Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
await admin.CreateQueueAsync("receipts");
```

You can also manage entities in the separate [Explorer host](management-ui.md)
or via its [local JSON API](management-api.md) on port `5301`; the API is not
mounted on the broker administration port (`5300`).

| Mode | Configuration | Survives restart | Notes |
|---|---|---|---|
| In-memory (default) | Unset `SERVICEBUSLITE_METADATA_PATH` | No | Fresh isolated state per process |
| SQLite | `SERVICEBUSLITE_METADATA_PATH=/path/to/broker.db` | Yes | Persists dynamic topology, rules, messages, schedules, sessions, duplicate history, and dead letters |

In SQLite mode, the parent directory must exist and be writable, and only one
broker may open a database file at a time. The broker takes an exclusive file
lock on `SERVICEBUSLITE_METADATA_PATH` at startup and refuses a second writer.
Keep the database and its `-wal`/`-shm` sidecars together; never edit SQLite
tables directly.

SQLite uses WAL mode with `synchronous=NORMAL` by default. `NORMAL` keeps the
database consistent across process crashes and skips a WAL flush on every
commit; after an OS crash or power loss, commits since the last checkpoint may
be rolled back. Set `SERVICEBUSLITE_SQLITE_SYNCHRONOUS=FULL` to flush every
commit at the cost of lower write throughput. Existing databases migrate
message and session timestamps from ISO-8601 text to UTC `INTEGER` ticks on
open; back up the database and WAL sidecars before upgrading.

For test isolation, prefer a fresh in-memory broker or a dedicated SQLite
directory/volume per run rather than sharing or draining existing queues. Stop
the broker cleanly (Ctrl+C or `SIGTERM`) before removing temporary directories
or containers.

## Troubleshooting

### Python connection refused

Use the official `azure-servicebus` client (tested at 7.15.0) pointed at
`127.0.0.1` and the mapped AMQP port:

```python
from azure.servicebus import ServiceBusClient

client = ServiceBusClient.from_connection_string(
    "Endpoint=sb://127.0.0.1:15672;SharedAccessKeyName=RootManageSharedAccessKey;"
    "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
)
```

`ConnectionRefusedError` usually means the broker is not ready (`/health`), the
port mapping is wrong, or `localhost` resolved to IPv6 while the listener binds
IPv4 `127.0.0.1`. From another Docker container, use the shared network alias
(`sb://messaging:5672`). Generic AMQP libraries without Azure CBS are
unsupported. Python `ServiceBusAdministrationClient` 7.15.0 hardcodes
`https://` even when `UseDevelopmentEmulator=true`; [tests/python/smoke_test.py](../tests/python/smoke_test.py)
exercises the official serializer with a custom transport that rewrites the
local administration URL to plain HTTP. For raw HTTP, use Atom requests over
the mapped administration port.

### JavaScript administration

Use `@azure/service-bus` (tested at 7.10.0) with separate AMQP and HTTP
connection strings, both containing `UseDevelopmentEmulator=true`. Administration
calls use `ServiceBusAdministrationClient` over HTTP, not AMQP, and cover
namespaces, queues, topics, subscriptions, SQL/correlation rules, pagination and
runtime properties. See [tests/javascript/smoke.js](../tests/javascript/smoke.js).

### HTTPS defaults and transport selection

- `ServiceBusAdministrationClient` defaults to HTTPS port `443` unless
  `UseDevelopmentEmulator=true` is present. A refused connection to `:443` means
  the flag is missing or the port is wrong; administration defaults to plaintext
  HTTP unless [HTTPS administration](https.md) (`SERVICEBUSLITE_ADMIN_HTTPS_PEM`)
  is explicitly enabled.
- Keep `ServiceBusTransportType.AmqpTcp`; `AmqpWebSockets` fails because
  WebSocket upgrades are unsupported.
- When enabling [local AMQP TLS and SAS](tls-and-sas.md), omit
  `UseDevelopmentEmulator=true` from the messaging connection string, and keep
  it on the administration string unless [HTTPS administration](https.md) is
  also enabled.

### Azure Functions binding paths

- The trigger’s `Connection` property is the **app setting name** (e.g.
  `ServiceBusConnection`), not a literal connection string. Use a
  namespace-level messaging string with `UseDevelopmentEmulator=true` and no
  `EntityPath`.
- Entity names match case-insensitively. Topic triggers take separate
  `topicName` and `subscriptionName` parameters.
- In a Docker bridge container, use the broker alias (`sb://messaging:5672`, and
  `sb://messaging:5300` with `SERVICEBUSLITE_ADMIN_ALIAS=messaging` if creating
  entities at startup). `AzureWebJobsStorage` must still point to a storage
  emulator such as Azurite. See [docs/functions.md](functions.md).

### Logs without a container shell

The native container image has no shell, package manager, or `dotnet`. Inspect
logs directly via `docker logs servicebus-lite`, Aspire’s dashboard/CLI
(`aspire17 logs messaging`), or the separate [Explorer host](management-ui.md)
**Activity** and **Metrics** views. For redacted JSON per-operation logs on
stdout, set `SERVICEBUSLITE_OPERATION_LOGS=true` (see
[telemetry](telemetry.md#operation-logs)).

### Explorer cannot connect or will not start

Explorer is a separate host at `http://127.0.0.1:5301/$explorer/` and does not
exist on the broker administration port (`5300`). Start the broker with
`SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`, run both processes as the same
OS user in the same OS namespace, and match
`SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` (either unset on both for the default
channel, or set on both to the same 1–24 character ASCII letter/digit/internal-hyphen
ID alongside distinct `SERVICEBUSLITE_AMQP_PORT`, `SERVICEBUSLITE_ADMIN_PORT`,
and `SERVICEBUSLITE_EXPLORER_PORT` ports when running multiple broker/Explorer
pairs concurrently). Each channel instance allows one active broker per OS user.
A broker in Docker, another container, or a remote/WSL namespace cannot share
the named-pipe channel with a host Explorer; run a host-process broker for local
Explorer work. Remove `SERVICEBUSLITE_UI_ENABLED=true` from old container or
broker setups, since the headless broker rejects it.

### Common runtime errors

- **Empty receive or timeout:** another consumer or Explorer **Receive
  messages** panel may hold the lock, or messages may be scheduled, deferred,
  expired, or in the DLQ. Peek or check `/counts`.
- **Message lock lost:** renew locks for long handlers and watch prefetch
  counts. Leaving Explorer’s receive panel lets its locks expire; repeated
  abandon/expiry dead-letters at `MaxDeliveryCount`.
- **Settings changes not applying:** stored SQLite queue metadata overrides
  `Config.json`; update via administration or use a fresh database. Existing
  messages and locks retain their original deadlines.
- **`ServiceBusy` or startup storage error:** run only one broker per SQLite
  file (the broker holds an exclusive file lock), retry transient lock
  contention, and confirm the storage directory or Docker mount is writable by
  the broker user (UID `1654` in the container).
- **Port or bind failure:** stop the old emulator or choose distinct ports with
  `SERVICEBUSLITE_AMQP_PORT` and `SERVICEBUSLITE_ADMIN_PORT`.
- **Missing entity or oversized message:** create the entity first (names are
  case-insensitive); encoded messages above 256 KiB are rejected.
