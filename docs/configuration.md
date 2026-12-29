# Configuration

Service Bus Lite is configured through environment variables. All listeners bind to loopback (`127.0.0.1`) by default and accept unvalidated development credentials — use synthetic data on a trusted local machine (see [SECURITY.md](../SECURITY.md)).

## Broker settings

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `SERVICEBUSLITE_AMQP_PORT` | `5672` | AMQP 1.0 listener port. |
| `SERVICEBUSLITE_ADMIN_PORT` | `5300` | HTTP administration port (`/health`, SDK Atom API, optional `/metrics`). Never serves Explorer. |
| `SERVICEBUSLITE_METADATA_PATH` | *(in-memory)* | SQLite file path in an existing writable directory to persist entities, rules, messages, schedules, dead letters, and locks. One broker per file (exclusive lock). |
| `SERVICEBUSLITE_SQLITE_SYNCHRONOUS` | `NORMAL` | SQLite WAL sync mode for both metadata and messages. Both modes preserve committed changes across broker process crashes. `NORMAL` syncs at checkpoints and can lose recent commits on power loss or OS failure. `FULL` also syncs the WAL at every commit. |
| `SERVICEBUSLITE_CONFIG_PATH` | *(none)* | Startup topology file (see [samples/Config.json](../samples/Config.json) and [offline validation](config-validation.md)). Seeds missing queues; loads topics, subscriptions, and [rules](filters.md) on startup. |
| `SERVICEBUSLITE_CONFIG_EDITABLE` | `false` | Allow runtime edits to configured topics, subscriptions, and rules via SDK administration and Explorer. Runtime edits are recorded in SQLite and override `Config.json` on reload or restart. |
| `SERVICEBUSLITE_CONFIG_WATCH` | `false` | Hot-reload `SERVICEBUSLITE_CONFIG_PATH` on file changes. Invalid files log a warning and keep the running topology; non-empty or referenced entities are retained rather than deleted. |
| `SERVICEBUSLITE_CONTAINER_BIND` | `false` | Bind listeners to `0.0.0.0` inside containers. Publish ports to host loopback only; see [Docker](docker.md). |
| `SERVICEBUSLITE_ADMIN_ALIAS` | *(off)* | With `SERVICEBUSLITE_CONTAINER_BIND=true`, allow container-to-container SDK Atom requests matching this exact DNS name. |
| `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED` | `false` | Opt in to the [local management channel](#local-management-channel) for Explorer and [MCP](mcp.md). |
| `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` | *(default)* | Named instance ID (`1–24` ASCII letters, digits, or internal hyphens) to run multiple host brokers and management clients side by side. |
| `SERVICEBUSLITE_ADMIN_HTTPS_PEM` | *(off)* | PEM file (certificate and private key) to serve broker HTTP administration over HTTPS; see [HTTPS administration](https.md). |
| `SERVICEBUSLITE_TLS_CERT_PATH` | *(off)* | PEM certificate path to enable `amqps` (with optional `SERVICEBUSLITE_TLS_KEY_PATH` and `SERVICEBUSLITE_TLS_KEY_PASSWORD`). |
| `SERVICEBUSLITE_SAS_POLICIES_PATH` | *(off)* | JSON policy file for AMQP HMAC-SHA256 SAS validation (requires TLS and `SERVICEBUSLITE_SAS_NAMESPACE_HOST`); see [Local TLS and SAS](tls-and-sas.md). |
| `SERVICEBUSLITE_IDENTITY_PORT` / `SERVICEBUSLITE_IDENTITY_HEADER` | *(off)* | Experimental [synthetic managed identity](managed-identity.md) for local .NET messaging (requires loopback AMQPS; mutually exclusive with SAS policies). |
| `SERVICEBUSLITE_OTEL_ENABLED` | `false` | Export traces and metrics over OTLP (`OTEL_EXPORTER_OTLP_ENDPOINT`); see [Telemetry](telemetry.md). |
| `SERVICEBUSLITE_OPERATION_LOGS` | `false` | Emit redacted JSON operation logs to stdout; see [Operation logs](telemetry.md#operation-logs). |
| `SERVICEBUSLITE_PROMETHEUS_ENABLED` | `false` | Expose Prometheus scraping at `/metrics` independently of OTLP. |
| `SERVICEBUSLITE_FAULT_INJECTION_ENABLED` | `false` | Enable opt-in fault injection rules in Explorer and the management API. |
| `SERVICEBUSLITE_MANUAL_CLOCK_ENABLED` | `false` | Start in [manual broker clock](manual-clock.md) test mode (in-memory only; also available via `--manual-clock`). |
| `SERVICEBUSLITE_MANUAL_CLOCK_INITIAL_TIME` | *(startup UTC)* | Initial ISO 8601 UTC timestamp for manual clock mode (also `--manual-clock-initial-time`). |

Runtime entity setting changes (default TTL, lock duration, max delivery count, dead-lettering on expiry) apply to new messages and locks; existing deadlines stay unchanged.

> [!NOTE]
> `SERVICEBUSLITE_UI_ENABLED=true` is rejected at startup. The broker is headless — start the separate [Explorer host](management-ui.md) or bundled Explorer container instead.

## Explorer host settings

The separate [Explorer host](management-ui.md) reads its own environment variables:

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `SERVICEBUSLITE_EXPLORER_PORT` | `5301` | Loopback HTTP/HTTPS port for Explorer, its [JSON API](management-api.md), and `/health`. |
| `SERVICEBUSLITE_EXPLORER_ORIGIN` | *(off)* | Pin the browser origin (`http(s)://localhost:<port>` or `http(s)://127.0.0.1:<port>`). Falls back to `SERVICEBUSLITE_UI_ORIGIN` when unset. |
| `SERVICEBUSLITE_EXPLORER_HTTPS_PEM` | *(off)* | PEM certificate and key for Explorer HTTPS. Falls back to `SERVICEBUSLITE_ADMIN_HTTPS_PEM` when unset. |
| `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` | *(default)* | Must match the target broker's instance ID. |

## Local management channel

[Explorer](management-ui.md) and [MCP](mcp.md) talk to the broker over a private per-user named pipe rather than HTTP:

- **Opt-in:** Disabled by default. Set `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` on the broker.
- **Timeouts and cancellation:** A running handler counts against its connection’s concurrency limit until it finishes. New requests can return `Busy` in the meantime. If a write times out with an [uncertain outcome](management-api.md), inspect broker state before retrying.
- **Same OS user and namespace:** Uses `ServiceBusLite.Broker.Management.v1` (`PipeOptions.CurrentUserOnly`) and a per-user descriptor at `ServiceBusLite/local/management-v1.json` under the OS local application-data directory (or a user-specific temp fallback).
- **Multiple instances:** Set a matching `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` on the broker and its clients, plus distinct AMQP, admin, and Explorer ports. That scopes the pipe to `sbl.mgmt.v1.<instance>` and the descriptor to `management-v1.<instance>.json`. Each instance holds an exclusive lock so only one broker can claim it at a time.
- **Containers:** Named pipes cannot cross container boundaries — a host-side Explorer or MCP process cannot connect to a broker inside Docker via published ports. For containerised Explorer or MCP, use the [bundled Explorer image](docker.md#run-the-bundled-explorer-image) or run the broker as a host process.
