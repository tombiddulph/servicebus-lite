# Migration and troubleshooting

Service Bus Lite replaces Microsoft's Docker Compose + SQL Server emulator stack with a single headless broker while keeping the same AMQP (`5672`), HTTP admin (`5300`), and `Config.json` conventions.

## Switching from Microsoft's emulator

Stop any existing Microsoft emulator stack before reusing its ports (or override ports with `SERVICEBUSLITE_AMQP_PORT=15672` and `SERVICEBUSLITE_ADMIN_PORT=15300` to run side by side):

**Bash**

```bash
docker compose ls
# In your old emulator directory:
docker compose down
```

**PowerShell**

```pwsh
docker compose ls
# In your old emulator directory:
docker compose down
```

| Endpoint | Default | Connection string / URL |
| --- | --- | --- |
| AMQP messaging | `127.0.0.1:5672` | `Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;` |
| HTTP administration | `127.0.0.1:5300` | `Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;` |
| Readiness | `http://127.0.0.1:5300/health` | HTTP 200 `{"ready":true}` once AMQP is ready (`503` before) |
| Explorer / JSON API | `http://127.0.0.1:5301/$explorer/` | Separate [Explorer host](management-ui.md) or [bundled Explorer image](docker.md#run-the-bundled-explorer-image) |

Keep AMQP and HTTP administration connection strings separate — messaging clients use port `5672` and `ServiceBusAdministrationClient` uses port `5300`.

### Upgrading from 0.2.0

Stop the broker and back up the SQLite database with its `-wal` and `-shm` sidecars.
On first startup, 0.3.0 moves message bodies into a separate table that 0.2.0 cannot read.
To roll back, restore the backup before starting the older broker.
Upgrade the broker, Explorer, tools, packages and image tags together.
See the [0.3.0 release notes](release-notes/0.3.0.md) for details.

### Additional steps for 0.1.x and 0.2.0 previews

1. Stop clients and the broker, and back up your SQLite file together with its `-wal`/`-shm` sidecars.
2. Upgrade the broker, Explorer, MCP tool, and NuGet packages together to `0.3.0`.
3. Remove `SERVICEBUSLITE_UI_ENABLED=true` (rejected by the headless broker) and move Explorer/JSON API clients from port `5300` to `5301`.
4. For Aspire MCP setups, switch saved instance names to `--apphost "/absolute/path/to/AppHost" --resource <name>` (see [MCP](mcp.md#discover-an-aspire-host-process-broker)).

## `Config.json` compatibility

`SERVICEBUSLITE_CONFIG_PATH` accepts Microsoft's `Config.json` schema (see [samples/Config.json](../samples/Config.json)). Comments and trailing commas are allowed; duplicate or unknown keys fail startup.

| Location | Supported properties |
| --- | --- |
| `UserConfig` | `Namespaces` (exactly one), optional `Logging.Type` (parsed only) |
| Namespace | `Name`, `Queues`, `Topics` |
| Queue `Properties` | `Status`, `DeadLetteringOnMessageExpiration`, `DefaultMessageTimeToLive`, `DuplicateDetectionHistoryTimeWindow`, `EnablePartitioning` (metadata only), `LockDuration`, `MaxDeliveryCount`, `RequiresDuplicateDetection`, `RequiresSession`, local `ForwardTo`, `ForwardDeadLetteredMessagesTo` |
| Topic `Properties` | `Status`, `DefaultMessageTimeToLive`, `DuplicateDetectionHistoryTimeWindow`, `EnablePartitioning` (metadata only), `RequiresDuplicateDetection` |
| Subscription `Properties` | `Status`, `DeadLetteringOnMessageExpiration`, `DefaultMessageTimeToLive`, `LockDuration`, `MaxDeliveryCount`, `RequiresSession`, local `ForwardTo`, `ForwardDeadLetteredMessagesTo`, `Rules` |
| Rule `Properties` | `FilterType: "Sql"` (`SqlFilter.SqlExpression`, optional `Action.SqlExpression`) or `FilterType: "Correlation"` (`CorrelationFilter` scalar properties) |

- **Configured topics, subscriptions, and rules** are read-only by default; set `SERVICEBUSLITE_CONFIG_EDITABLE=true` to allow runtime edits (tracked in SQLite).
- **Seeded queues** remain editable and deletable; existing SQLite queues take precedence over `Config.json` on restart.
- Validate files offline with `servicebus-lite validate Config.json` ([Offline config validation](config-validation.md)).

## Storage and SQLite

| Mode | Setting | Survives restart |
| --- | --- | --- |
| In-memory (default) | Unset `SERVICEBUSLITE_METADATA_PATH` | No |
| SQLite | `SERVICEBUSLITE_METADATA_PATH=/path/to/broker.db` | Yes |

- The parent directory must exist and be writable; only one broker can open a database at a time (exclusive file lock).
- Keep `.db`, `-wal`, and `-shm` files together and never edit tables directly.
- SQLite runs in WAL mode with `SERVICEBUSLITE_SQLITE_SYNCHRONOUS=NORMAL` by default (`FULL` flushes every commit). Existing databases migrate timestamps from ISO-8601 text to UTC integer ticks automatically on open.

## Troubleshooting

### Python connection refused or HTTPS admin error

- Point `ServiceBusClient` at `127.0.0.1:<amqp-port>` rather than `localhost` if IPv6 resolution causes `ConnectionRefusedError`. From another Docker container, use the shared network alias (`sb://messaging:5672`).
- `azure-servicebus` 7.15.0 `ServiceBusAdministrationClient` hardcodes `https://` even with `UseDevelopmentEmulator=true`. Either enable [HTTPS administration](https.md) or rewrite the local scheme as in [tests/python/smoke_test.py](../tests/python/smoke_test.py).

### HTTPS and transport defaults

- `ServiceBusAdministrationClient` defaults to HTTPS port `443` unless `UseDevelopmentEmulator=true` is present (or [HTTPS administration](https.md) is enabled).
- For `ServiceBusTransportType.AmqpWebSockets`, set `SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED=true` on the broker ([details](compatibility.md#amqp-over-websockets)).
- When [local AMQP TLS and SAS](tls-and-sas.md) are enabled, omit `UseDevelopmentEmulator=true` on the AMQP connection string while keeping it on plaintext HTTP administration.

### Azure Functions binding paths

- The trigger's `Connection` attribute is an **app setting name**, not a literal connection string. Use a namespace-level AMQP string without `EntityPath`.
- In Docker bridge networks, use the broker alias (`sb://messaging:5672`, plus `sb://messaging:5300` with `SERVICEBUSLITE_ADMIN_ALIAS=messaging` for startup provisioning) and keep `AzureWebJobsStorage` pointed at Azurite ([Azure Functions](functions.md)).

### Inspecting container logs without a shell

The native Docker image contains no shell or `dotnet`. Read logs with `docker logs servicebus-lite`, Aspire's dashboard, or Explorer's **Activity** and **Metrics** views. Enable `SERVICEBUSLITE_OPERATION_LOGS=true` for JSON operation logs on stdout.

### Explorer will not start or cannot connect

- Confirm the broker was started with `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` as the **same OS user** in the **same OS namespace** (a host Explorer cannot connect across a Docker or WSL boundary — use the [bundled Explorer image](docker.md#run-the-bundled-explorer-image) or a host broker).
- Ensure `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` matches on both sides (or is unset on both).
- Remove any legacy `SERVICEBUSLITE_UI_ENABLED=true`.

### Common runtime errors

- **Empty receive / timeout:** Another consumer or Explorer's **Receive messages** panel may hold the lock, or messages may be scheduled, deferred, expired, or in the DLQ.
- **Message lock lost:** Renew locks for long handlers and check prefetch counts. Repeated abandon/expiry dead-letters at `MaxDeliveryCount`.
- **Settings edits not applying:** Stored SQLite metadata overrides `Config.json`, and runtime setting edits apply to new messages/locks only.
- **`ServiceBusy` or storage startup failure:** Ensure only one broker opens the SQLite file and the directory/mount is writable (UID `1654` in Docker).
- **Oversized message:** Encoded AMQP messages above `256 KiB` are rejected.
