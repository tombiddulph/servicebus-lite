# Migrate from Microsoft's Service Bus emulator

`servicebus-lite` replaces the Microsoft emulator's Docker Compose stack and SQL
Server dependency with one local process. It keeps the familiar AMQP port
`5672`, HTTP administration port `5300` and `Config.json` shape, while adding
in-memory or SQLite storage, runtime entity administration and an optional
offline Explorer.

**This is a development preview.** Listeners are plaintext and loopback-only by
default, and development credentials are accepted without validation. Use
synthetic data only; never copy production payloads, connection strings or
secrets into a local broker. See the [SDK compatibility table](compatibility.md)
for tested SDKs and scenarios and [scope](scope.md) for explicit non-goals. For
browser trust boundaries, read [browser safety](browser-safety.md).

Stop each old emulator container you own before using its ports:

```bash
docker compose ls
# In the old Microsoft emulator project directory, only if you own the stack:
docker compose down
```

Do not remove volumes or prune unrelated containers unless you intend to discard
that data.

## Endpoints and safety

| Purpose | Default | Connection string or URL |
|---|---|---|
| AMQP messaging | `127.0.0.1:5672` | `Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;` |
| HTTP administration | `127.0.0.1:5300` | `Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;` |
| Readiness | `http://127.0.0.1:5300/health` | HTTP 200 `{"ready":true}` only after AMQP is ready; HTTP 503 before that |
| Explorer / JSON API | `http://127.0.0.1:5300/$explorer/` | Off on wildcard binds; loopback defaults on and `SERVICEBUSLITE_UI_ENABLED=false` disables it |

Keep AMQP and HTTP endpoints separate: messaging clients use the AMQP port and
`ServiceBusAdministrationClient` uses the HTTP port. In the default setup both connection strings
need `UseDevelopmentEmulator=true`, which enables the documented local plaintext
handshake. `SharedAccessKeyName` and `SharedAccessKey` are placeholders and are
not checked. Publish container ports on loopback only; do not expose them on a
public or shared interface.

## Clean-start examples

All examples use isolated host ports `15672` (AMQP) and `15300` (HTTP) so they
can run beside the Microsoft emulator, or use `5672`/`5300` after the old stack
is stopped. Pick one runtime. Keep `/health` free of clients until it returns
`{"ready":true}`.

### From source (Bash and PowerShell)

With the .NET 11 SDK and dependencies restored, from the repository root:

Bash:

```bash
SERVICEBUSLITE_AMQP_PORT=15672 SERVICEBUSLITE_ADMIN_PORT=15300 \
SERVICEBUSLITE_CONFIG_PATH="$PWD/samples/Config.json" \
  dotnet run --project src/ServiceBusLite -c Release
```

PowerShell:

```powershell
$env:SERVICEBUSLITE_AMQP_PORT = "15672"
$env:SERVICEBUSLITE_ADMIN_PORT = "15300"
$env:SERVICEBUSLITE_CONFIG_PATH = "$PWD/samples/Config.json"
dotnet run --project src/ServiceBusLite -c Release
```

Explorer is on for loopback binds at `http://127.0.0.1:15300/$explorer/`.
Readiness is `curl -fsS http://127.0.0.1:15300/health` in Bash or
`Invoke-RestMethod http://127.0.0.1:15300/health` in PowerShell. Omit
`SERVICEBUSLITE_CONFIG_PATH` to create only the default `orders` queue. Remove
unrelated `SERVICEBUSLITE_METADATA_PATH` values before comparing fresh runs.

### Docker Desktop or Docker Engine (Bash and PowerShell)

Build the local image from the repository root. There is no public image yet.

Bash:

```bash
image=${SERVICEBUSLITE_IMAGE:-servicebus-lite:local}
docker build -t "$image" .
```

PowerShell (Docker running Linux containers):

```powershell
$image = if ($env:SERVICEBUSLITE_IMAGE) { $env:SERVICEBUSLITE_IMAGE } else { "servicebus-lite:local" }
docker build -t $image .
```

Create a private network and start the broker. The mappings publish host
`15672` to container AMQP `5672` and host `15300` to container HTTP `5300` on
host loopback only. Host clients use those mapped ports; container clients use
the broker's container DNS alias and container ports instead. Explorer is
opt-in on container binds, and the optional origin pins its exact browser
address:

Bash:

```bash
docker network create servicebus-lite-dev
docker run --rm --pull=never --name servicebus-lite \
  --network servicebus-lite-dev --network-alias messaging \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_ADMIN_ALIAS=messaging \
  -e SERVICEBUSLITE_UI_ENABLED=true \
  -e SERVICEBUSLITE_UI_ORIGIN=http://127.0.0.1:15300 \
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 \
  "$image"
```

PowerShell:

```powershell
docker network create servicebus-lite-dev
docker run --rm --pull=never --name servicebus-lite `
  --network servicebus-lite-dev --network-alias messaging `
  -e SERVICEBUSLITE_CONTAINER_BIND=true `
  -e SERVICEBUSLITE_ADMIN_ALIAS=messaging `
  -e SERVICEBUSLITE_UI_ENABLED=true `
  -e SERVICEBUSLITE_UI_ORIGIN=http://127.0.0.1:15300 `
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 `
  $image
```

Readiness in another terminal is
`curl -fsS http://127.0.0.1:15300/health` (Bash) or
`Invoke-RestMethod http://127.0.0.1:15300/health` (PowerShell). Open
`http://127.0.0.1:15300/$explorer/` in a browser with WebSockets enabled. Omit
`SERVICEBUSLITE_UI_ENABLED` for an SDK-only broker; on container binds Explorer
defaults off. `SERVICEBUSLITE_UI_ORIGIN` accepts only an exact
`http://localhost:<port>` or `http://127.0.0.1:<port>` value. The alias cannot
open Explorer.

From another container on `servicebus-lite-dev`, use the container ports:

```text
Endpoint=sb://messaging:5672;...;UseDevelopmentEmulator=true;   # messaging
Endpoint=sb://messaging:5300;...;UseDevelopmentEmulator=true;   # administration
```

`SERVICEBUSLITE_ADMIN_ALIAS` must be the broker's exact container DNS name and
requires `SERVICEBUSLITE_CONTAINER_BIND=true`. Host clients still use the mapped
loopback ports `15672` and `15300`. On Docker Desktop/WSL, run Docker commands
from PowerShell/Windows or enable Docker Desktop's WSL 2 integration for your
distribution; do not invoke Docker from the internal `docker-desktop` distro.
Use Linux paths such as `"$PWD/samples/Config.json"` in WSL Bash and
`"${PWD}/samples/Config.json"` or an absolute Windows path in PowerShell.

To keep state, use a named volume and mount the sample topology read-only:

```bash
docker volume create servicebus-lite-data
docker run --rm --pull=never --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_CONFIG_PATH=/app/Config.json \
  -e SERVICEBUSLITE_METADATA_PATH=/data/broker.db \
  -v "$PWD/samples/Config.json:/app/Config.json:ro" \
  -v servicebus-lite-data:/data \
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 \
  "$image"
```

The image runs as UID `1654` (`app`). Docker initializes an empty named volume
with that owner; an existing mount must be writable by that user. A read-only
`/data` fails startup with a SQLite error. Keep the database and its `-wal` and
`-shm` sidecars together, and run only one broker per database.

### .NET tool (Bash and PowerShell)

Pack the tool from a clean checkout and install it into a private tool path.
Replace `0.1.0-preview.1` with the `PackageVersion` in
`src/ServiceBusLite/ServiceBusLite.csproj`; only install packages you built or
trust.

Bash:

```bash
tool_dir="${TMPDIR:-/tmp}/servicebus-lite-tool"
data_dir="${TMPDIR:-/tmp}/servicebus-lite-data"
mkdir -p "$data_dir"
dotnet pack src/ServiceBusLite/ServiceBusLite.csproj -c Release -o "$tool_dir/feed"
dotnet tool install ServiceBusLite --version 0.1.0-preview.1 \
  --source "$tool_dir/feed" --tool-path "$tool_dir/bin"
SERVICEBUSLITE_AMQP_PORT=15672 SERVICEBUSLITE_ADMIN_PORT=15300 \
SERVICEBUSLITE_CONFIG_PATH="$PWD/samples/Config.json" \
SERVICEBUSLITE_METADATA_PATH="$data_dir/broker.db" \
  "$tool_dir/bin/servicebus-lite"
```

PowerShell:

```powershell
$toolDir = Join-Path ([IO.Path]::GetTempPath()) "servicebus-lite-tool"
$dataDir = Join-Path ([IO.Path]::GetTempPath()) "servicebus-lite-data"
New-Item -ItemType Directory -Force $dataDir | Out-Null
dotnet pack src/ServiceBusLite/ServiceBusLite.csproj -c Release -o "$toolDir/feed"
dotnet tool install ServiceBusLite --version 0.1.0-preview.1 `
  --source "$toolDir/feed" --tool-path "$toolDir/bin"
$env:SERVICEBUSLITE_AMQP_PORT = "15672"
$env:SERVICEBUSLITE_ADMIN_PORT = "15300"
$env:SERVICEBUSLITE_CONFIG_PATH = "$PWD/samples/Config.json"
$env:SERVICEBUSLITE_METADATA_PATH = "$dataDir/broker.db"
& "$toolDir/bin/servicebus-lite.exe"
```

The tool binds both listeners to loopback and enables Explorer at
`http://127.0.0.1:15300/$explorer/`; set `SERVICEBUSLITE_UI_ENABLED=false` to
disable Explorer and the JSON API. Port overrides keep loopback binding. Stop
with Ctrl+C or SIGTERM and wait for exit before reusing ports or the SQLite
file. Relative `SERVICEBUSLITE_METADATA_PATH` values resolve from the working
directory. See the [tool guide](dotnet-tool.md) for packaging constraints.

### Aspire

Use the [Aspire hosting integration](../src/ServiceBusLite.Aspire.Hosting/README.md)
from a .NET 11 AppHost with Aspire 17.0.2. The container variant assigns host
ports dynamically, injects separate messaging and administration connection
strings, and configures the container alias automatically:

```csharp
var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLite("messaging").WithManagementUi();
bus.AddQueue("orders").WithExplorerLink();
builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

From the repository root, the [orders sample](../samples/Aspire/README.md) can
be started with the local image:

```bash
dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -o samples/Aspire/obj/feed
docker build -t servicebus-lite:local .
cd samples/Aspire
aspire17() { dotnet tool exec --yes Aspire.Cli@17.0.2 -- "$@"; }
ServiceBusLite__ImageTag=local aspire17 run --isolated --detach
aspire17 describe
```

PowerShell:

```powershell
$env:ServiceBusLite__ImageTag = "local"
dotnet tool exec --yes Aspire.Cli@17.0.2 -- run --isolated --detach
dotnet tool exec --yes Aspire.Cli@17.0.2 -- describe
```

`WaitFor` waits for HTTP 200 from `/health`, which means AMQP is ready.
`WithManagementUi()` opts Explorer on and pins its origin to the current
`http://localhost:<port>`; omit it for an SDK-only broker. Consumers receive
`ConnectionStrings__messaging`, `MESSAGING_CONNECTION_STRING` and
`MESSAGING_ADMIN_CONNECTION_STRING`; do not use the admin string with
`ServiceBusClient`. `WithConfigFile("Config.json")` uses an existing topology
instead of fluent declarations, while `WithDataVolume()` stores SQLite data in
a named volume. Cleanup discards in-memory state:

```bash
aspire17 stop
docker ps -a --filter "ancestor=servicebus-lite:local"
docker image rm servicebus-lite:local
```

For a Docker-free host launcher, use
`builder.AddServiceBusLiteTool("messaging", "../local feed")` from the
[Aspire tool guide](aspire-tool.md). Host processes only are supported for that
variant; container clients need the container integration. See
[topology](aspire-topology.md) and [dashboard links](aspire-dashboard.md).

## Config.json compatibility and ownership

`SERVICEBUSLITE_CONFIG_PATH` accepts the Microsoft emulator's shape. Validate by
restarting; an unsupported property or expression fails startup and names its
JSON path. Comments and trailing commas are accepted; duplicate JSON properties
are rejected. [samples/Config.json](../samples/Config.json) is the working
reference.

| Location | Supported |
|---|---|
| `UserConfig` | `Namespaces` (exactly one) and optional `Logging.Type` |
| Namespace | `Name`, `Queues`, `Topics` |
| Queue `Properties` | `Status`, `DeadLetteringOnMessageExpiration`, `DefaultMessageTimeToLive`, `DuplicateDetectionHistoryTimeWindow`, `LockDuration`, `MaxDeliveryCount`, `RequiresDuplicateDetection`, `RequiresSession`, local `ForwardTo` and `ForwardDeadLetteredMessagesTo` |
| Topic `Properties` | `Status`, `DefaultMessageTimeToLive`, `DuplicateDetectionHistoryTimeWindow`, `RequiresDuplicateDetection` |
| Subscription `Properties` | `Status`, `DeadLetteringOnMessageExpiration`, `DefaultMessageTimeToLive`, `LockDuration`, `MaxDeliveryCount`, `RequiresSession`, local `ForwardTo` and `ForwardDeadLetteredMessagesTo`, and `Rules` |
| Rule `Properties` | `FilterType: "Sql"` with `SqlFilter.SqlExpression` and optional `Action.SqlExpression`, or `FilterType: "Correlation"` with `CorrelationFilter` scalar properties |

Names are unique case-insensitively within their scope. TTL and lock durations
are positive ISO-8601 values; `MaxDeliveryCount` is a positive integer. Unknown
keys are rejected rather than ignored. `Logging` is parsed for file
compatibility but does not control process logging.

With [duplicate detection](duplicate-detection.md) enabled, a repeated `MessageId`
within the window succeeds without creating another delivery. SQLite keeps the
history across restarts. Use a fresh ID to test a distinct delivery.

Explicitly unsupported in configuration and at runtime:

- remote/cross-namespace forwarding, forwarding to subscriptions, forwarding
  cycles or missing targets, and scheduling messages on a forwarding queue;
  `ForwardTo` and `ForwardDeadLetteredMessagesTo` accept local queue or topic
  names (or loopback SDK URIs normalized to the local entity)
- multiple namespaces, unknown properties, unsupported filter types, SQL
  actions on correlation rules, and SQL outside the documented
  [filter/action subset](filters.md)
- partitions, global AMQP transaction identifiers, JMS, AMQP over WebSockets,
  Entra/RBAC, ARM management and geo-disaster recovery; see [scope](scope.md)

Forwarded deliveries participate in duplicate checks and count toward
[transaction staging limits](compatibility.md#transactions). Use one SDK
client for sends and settlements in the same `TransactionScope`.

Local sessions (`RequiresSession: true` on queues or subscriptions) support
ordered exclusive delivery, session locks and renewal, session state, deferred
retrieval, session listing and SQLite persistence of session messages and state.
Duplicate detection is entity-wide across session IDs. Session IDs are preserved
through transactional sends and local forwarding, including dead-letter
forwarding; forwarding a message without a `SessionId` to a session-enabled
queue is rejected. Non-exclusive session locking and transactional settlements on
session receivers are not supported and are rejected. Local management/Explorer
send does not expose a `SessionId`, and management session operations must come
from the active owning connection and link. See
[session compatibility and limits](compatibility.md#sessions).

### MassTransit integration results

The reproducible MassTransit 8.5.13 probe (`tests/masstransit`) runs against a
fresh loopback broker on AMQP `15671` and HTTP administration `15301`.
Queue/topic/subscription provisioning, default queue consume topology with
`ForwardTo`, fault/error routing to the `_error` queue, queue send/consume,
SQL-filtered publish/consume, request/response, retries and restart idempotence
pass. MassTransit still requires local-only overrides: separate
`ServiceBusClient` and `ServiceBusAdministrationClient` endpoints, a namespace
separator other than `/`, `AutoDeleteOnIdle = TimeSpan.MaxValue` on receive
endpoints, and a stable bus endpoint queue name because finite queue
`AutoDeleteOnIdle` is accepted but not enforced. See
[tests/masstransit/README.md](../tests/masstransit/README.md) and
[compatibility](compatibility.md#masstransit-local-only-overrides).

### Configured topology is read-only in places

Topics, subscriptions and rules loaded from `Config.json` are
configuration-owned: administration clients, Explorer and the local JSON API
reject edits and deletions, while messaging and routing continue to work.
Explorer can simulate a configured rule without saving it. Seeded **queues**
remain editable, including their settings and deletion.

Startup validates the file and adds missing queues in one transaction. Existing
stored queue definitions take precedence over the file; a difference logs a
warning and leaves the stored queue unchanged. Topics and subscriptions are
loaded from the file on every startup, so changes require a restart. Deleting a
seeded queue at runtime is allowed, but restarting with the same `Config.json`
recreates it empty. Keep the same file when recovering configured subscription
messages from SQLite. To experiment with rules or subscriptions, create your own
topic and subscription at runtime instead of editing a configuration-owned one.

### Create and change entities at runtime

Point `ServiceBusAdministrationClient` (or the equivalent administration
client) at the HTTP listener, never the AMQP port:

```csharp
var admin = new ServiceBusAdministrationClient(
    "Endpoint=sb://127.0.0.1:15300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
await admin.CreateQueueAsync("receipts");
```

Alternatively use Explorer's **Entities** view or the
[local JSON API](management-api.md). Runtime-created queues, topics,
subscriptions and rules persist only in SQLite mode. The Python SDK has no
administration client; use a `Config.json` or the raw Atom HTTP endpoint shown
in the [Python smoke test](../tests/python/smoke_test.py). The JavaScript
administration client is covered below and in the
[compatibility table](compatibility.md).

### In-memory versus SQLite retention

| Mode | Setting | Survives restart | Notes |
|---|---|---|---|
| In-memory (default) | Unset `SERVICEBUSLITE_METADATA_PATH` | No | Fresh topology/messages per process; each broker instance is isolated |
| SQLite | `SERVICEBUSLITE_METADATA_PATH=/path/to/broker.db` | Yes | Persists SDK-created entities, rules, messages, schedules and dead letters; use one broker per file |

In memory mode, startup seeds the default queue or configured topology fresh.
In SQLite mode, the directory must already exist and be writable; relative paths
resolve from the working directory. Keep `broker.db`, `broker.db-wal` and
`broker.db-shm` together. Copying or deleting only some sidecars can lose state.
Lock contention returns a transient `ServiceBusBusy` error. Never edit SQLite
tables (or the old Microsoft emulator's SQL Server tables) to inspect or clear
state; use the administration API, Explorer or a fresh fixture.

### Fresh fixtures and safe cleanup

Prefer a fresh broker for each test run instead of resetting shared state. Use
unique loopback ports and unique queue/topic names, and use in-memory storage
unless the test needs restart recovery. For SQLite, give each fixture its own
directory or named volume. There is no supported in-place broker reset yet;
restarting without SQLite discards state, and restarting with a new SQLite file
starts clean. Do not truncate tables or drain pre-existing shared queues.

Stop the process with Ctrl+C or SIGTERM and wait for exit. For containers, stop
only the container you started, then remove only your network, volume, fixture
directory or local image:

```bash
docker stop servicebus-lite
docker volume rm servicebus-lite-data
docker network rm servicebus-lite-dev
docker image rm servicebus-lite:local
```

In PowerShell use `docker stop servicebus-lite` and remove only the temp fixture
directory you created with `Remove-Item -Recurse -Force "$dataDir"` after the
broker has exited. Never run broad Docker prune commands. Removing a directory
after exit removes the database and sidecars together.

## Troubleshooting

### Python connection refused

Use the official `azure-servicebus` client (tested at 7.15.0), not generic
`amqp`/Celery clients. Point at `127.0.0.1` and the **mapped AMQP port**:

```python
from azure.servicebus import ServiceBusClient

connection_string = (
    "Endpoint=sb://127.0.0.1:15672;SharedAccessKeyName=RootManageSharedAccessKey;"
    "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
)
client = ServiceBusClient.from_connection_string(connection_string)
```

`ConnectionRefusedError` usually means the broker is not ready yet, the host
port mapping is wrong (`5672` in Docker uses host `15672` in these examples), or
`localhost` resolved to IPv6 while listeners bind IPv4 `127.0.0.1` (use
`127.0.0.1`). Another container cannot reach the host's `127.0.0.1`; attach it
to the broker network and use `sb://messaging:5672`. A generic AMQP library
without the Azure CBS handshake is not a supported substitute. For Python
administration, use an Atom HTTP request to port `5300` or create entities in
`Config.json`; see the [Python smoke test](../tests/python/smoke_test.py).

### JavaScript administration

Use `@azure/service-bus` (tested at 7.10.0) and two connection strings: messaging
on AMQP `15672`/`5672` and administration on HTTP `15300`/`5300`. Both need
`UseDevelopmentEmulator=true`. Administration calls use
`ServiceBusAdministrationClient`; they do not travel over AMQP. Current builds
return the Atom entry and page shape expected by the JavaScript client. If a
mutation appears to fail on an older build, do not blindly retry it: get or list
the entity first, because the write may have committed. Queue lookups are
case-insensitive and listings return every item exactly once. See the
[JavaScript smoke test](../tests/javascript/smoke.js) for CRUD and pagination.

### HTTPS defaults and transport selection

`ServiceBusAdministrationClient` defaults to HTTPS port `443` unless the
connection string contains `UseDevelopmentEmulator=true`. A refused connection
to `127.0.0.1:443` means the emulator flag is missing or the admin connection
string has the wrong port. Administration has no TLS endpoint; never set `https://` or add
certificate workarounds. Use the separate HTTP admin connection string.

Messaging defaults to AMQP 1.0 over plaintext TCP. Keep the SDK's default `AmqpTcp`
transport; selecting `AmqpWebSockets` fails because the listener does not accept
WebSocket upgrades.

For [optional AMQP TLS and SAS checks](compatibility.md#local-tls-and-sas-validation),
configure a local certificate and omit `UseDevelopmentEmulator=true` from the
messaging connection string only. Keep the flag on the separate administration
connection. AMQP security settings do not protect HTTP or Explorer.

### Azure Functions binding paths

The Functions Service Bus extension resolves the trigger's `Connection` property
as the **name of an app setting**, not a literal connection string. Put the
connection string in `local.settings.json` `Values` or the Functions host
environment under the name the trigger uses (for example
`ServiceBusConnection` or `AzureWebJobsServiceBus`, depending on worker and
extension version). Use a namespace-level messaging string with
`UseDevelopmentEmulator=true` and no `EntityPath`.

Binding path names must match configured or runtime-created entities
case-insensitively. A queue trigger takes `queueName`; a topic trigger takes
both `topicName` and `subscriptionName` (not a `topic/Subscriptions/sub` queue
path). Configuration-owned entities are read-only for administration but can be
used by triggers. If the function host runs in a bridge network container, use
`sb://messaging:5672` with the shared Docker network alias described above;
`localhost` inside that container is the Functions host itself. If the function
app creates entities on startup, configure an administration connection to
`sb://messaging:5300` and set `SERVICEBUSLITE_ADMIN_ALIAS=messaging`. Wait for
`/health` before expecting the trigger to connect. `AzureWebJobsStorage` is
still required by the Functions host and must point to a storage emulator, not
to `servicebus-lite`. See the [bridged Functions probe](functions.md) (private issue `#182`).

### Logs without a container shell

Do not rely on `docker exec ... /bin/sh`; container images may omit a shell and
the broker needs none for diagnosis. Read process output directly:

```bash
docker logs -f servicebus-lite
docker logs --tail 200 servicebus-lite
docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' servicebus-lite
docker port servicebus-lite
```

The native executable and .NET tool print the bind addresses, storage mode,
Explorer link and credentials warning to stdout/stderr. In Aspire, use the
dashboard's **Resources → messaging → Logs** and **Console**, or
`aspire17 logs messaging`. With Explorer enabled, **Activity** and **Metrics**
show recent metadata and rates; OpenTelemetry export is separately opt-in (see
[telemetry](telemetry.md)). Per-request structured console logging is not yet
available. Keep payloads and credentials out of copied logs; redact before
sharing.

### Reader, lock and storage failures

- **Receive is empty or times out:** check that no other worker or Explorer
  **Receive messages** panel holds a competing lock; peeking does not lock or
  consume. Messages may be scheduled for later, deferred (retrieve by sequence),
  expired or in the dead-letter queue (select **Dead-letter (DLQ)**). Confirm
  `/counts` or peek in Explorer and check readiness.
- **Message lock lost:** the default lock duration in the sample is one minute.
  Long handlers must renew the lock or finish sooner; prefetch can lock messages
  while waiting. Abandoning or letting a lock expire increments the delivery
  count and can dead-letter at `MaxDeliveryCount` (`3` in the sample). Re-receive
  a new delivery instead of settling with an expired token. An open Explorer
  receive panel renews while open; leaving the page lets its locks expire.
- **Settings changes do not apply:** existing SQLite queue metadata takes
  precedence over `Config.json` and logs a warning. Update the queue through
  administration or use a fresh fixture. Changing TTL, lock duration or delivery
  count does not rewrite existing message deadlines or locks.
- **`ServiceBusBusy` / startup storage error:** use one broker per SQLite file,
  wait and retry transient lock contention, and verify the directory exists and
  is writable by the broker user. A read-only `/data` mount fails startup.
- **Port or bind failure:** stop your old emulator or choose two distinct unused
  ports with `SERVICEBUSLITE_AMQP_PORT` and `SERVICEBUSLITE_ADMIN_PORT`.
- **Missing entity or oversized message:** create the entity in `Config.json` or
  through administration; names are case-insensitive. Encoded messages over
  256 KiB are rejected. Configured topics and subscriptions cannot be edited.

## Verify the workspace

From a clean checkout with the .NET 11 SDK (and Docker for the image check):

```bash
dotnet build -c Release -warnaserror
dotnet test tests/ServiceBusLite.Conformance -c Release \
  --filter FullyQualifiedName~PackagedToolTests
dotnet run --file tests/docker/smoke.cs
```

The last command builds a disposable local image, checks readiness, Explorer
opt-in, container aliases, SQLite recovery, memory isolation and read-only
storage failure, then removes its containers and image. To exercise the Python
and JavaScript SDK smokes against an isolated tool, follow the commands in the
[compatibility table](compatibility.md) and the test files above. Use only
synthetic fixtures and isolated ports.
