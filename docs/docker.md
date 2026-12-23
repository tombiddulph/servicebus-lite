# Docker

To run without Docker, see the [.NET tool guide](dotnet-tool.md). Migrating from
Microsoft's SQL-backed emulator? See [migration and troubleshooting](migration.md).

## Run the published image

Multi-architecture Linux images (`linux/amd64` and `linux/arm64`) are published
to both GitHub Container Registry and Docker Hub:

- GHCR: `ghcr.io/tombiddulph/servicebus-lite:0.1.0-preview.2`
- Docker Hub: `tombiddulph/servicebus-lite:0.1.0-preview.2`

Listeners bind to loopback by default. Set `SERVICEBUSLITE_CONTAINER_BIND=true`
inside a container to bind AMQP (`5672`) and HTTP (`5300`) to `0.0.0.0`, and
publish both ports to host loopback only:

```sh
docker run --rm --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
  ghcr.io/tombiddulph/servicebus-lite:0.1.0-preview.2
```

To run alongside another broker on ports `5672`/`5300`, map different host ports
such as `-p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300`.

For local development and testing only; see [SECURITY.md](../SECURITY.md).

Check readiness with `curl http://127.0.0.1:5300/health` — it returns
`{"ready":true}` (HTTP 200) once AMQP is ready, or HTTP 503 beforehand.

For SDK administration from another container, set `SERVICEBUSLITE_ADMIN_ALIAS`
to the broker's container DNS name (for example `messaging` permits
`messaging:5300` on an internal network). This alias cannot be used to open
Explorer.

## Explorer (opt-in)

Explorer is off by default when `SERVICEBUSLITE_CONTAINER_BIND=true`. Add
`-e SERVICEBUSLITE_UI_ENABLED=true` before the image argument and open
`http://127.0.0.1:5300/$explorer/` (or your mapped admin port) in a browser with
WebSockets enabled:

```sh
docker run --rm --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_UI_ENABLED=true \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
  ghcr.io/tombiddulph/servicebus-lite:0.1.0-preview.2
```

For a fixed host port, `-e SERVICEBUSLITE_UI_ORIGIN=http://127.0.0.1:5300`
pins the allowed browser origin. See [browser safety](browser-safety.md) and
the [Explorer guide](management-ui.md).

## Persist messages with SQLite

Containers start with fresh in-memory storage by default. Mount a `Config.json`
and a named volume to persist entities, rules and messages in SQLite:

```sh
docker run --rm \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_CONFIG_PATH=/app/Config.json \
  -e SERVICEBUSLITE_METADATA_PATH=/data/broker.db \
  -v "$PWD/samples/Config.json:/app/Config.json:ro" \
  -v servicebus-lite-data:/data \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
  ghcr.io/tombiddulph/servicebus-lite:0.1.0-preview.2
```

Stop and re-run with the same volume and configuration to recover messages. Run
only one emulator per database.

The container runs as the non-root .NET `app` user (UID 1654). Docker
initialises an empty named volume from `/data` with that ownership; existing
bind mounts must be writable by UID 1654, and a read-only `/data` prevents
SQLite startup.

## Build from source

To build the image locally from a repository clone instead of pulling from GHCR
or Docker Hub:

```sh
docker build -t servicebus-lite:local .
docker run --rm --pull=never --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 \
  servicebus-lite:local
```

## Telemetry

OTLP export (`SERVICEBUSLITE_OTEL_ENABLED=true` with
`OTEL_EXPORTER_OTLP_ENDPOINT`, e.g. `http://host.docker.internal:4317`),
Prometheus scraping (`SERVICEBUSLITE_PROMETHEUS_ENABLED=true`), and console
operation logs (`SERVICEBUSLITE_OPERATION_LOGS=true`) are all off by default.
See [telemetry](telemetry.md) and [diagnostic workflows](diagnostic-workflows.md).
