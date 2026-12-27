# Docker

The default image is a **headless Native AOT broker** for Linux AMD64 and ARM64. It contains only the native executable and SQLite library — no Explorer, shell, or `.NET` runtime.

- GHCR: `ghcr.io/tombiddulph/servicebus-lite:0.2.0`
- Docker Hub: `tombiddulph/servicebus-lite:0.2.0`

## Run the headless broker

Set `SERVICEBUSLITE_CONTAINER_BIND=true` to bind AMQP (`5672`) and HTTP administration (`5300`) inside the container, and publish both ports to host loopback only:

**Bash**

```bash
docker run --rm --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
  ghcr.io/tombiddulph/servicebus-lite:0.2.0
```

**PowerShell**

```pwsh
docker run --rm --name servicebus-lite `
  -e SERVICEBUSLITE_CONTAINER_BIND=true `
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 `
  ghcr.io/tombiddulph/servicebus-lite:0.2.0
```

Map different host ports (such as `-p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300`) to run alongside another broker. Check readiness:

**Bash**

```bash
curl -fsS http://127.0.0.1:5300/health
```

**PowerShell**

```pwsh
Invoke-RestMethod http://127.0.0.1:5300/health
```

For container-to-container SDK administration, set `SERVICEBUSLITE_ADMIN_ALIAS` to the broker's container DNS name (for example `messaging` permits `messaging:5300` on an internal network). Browser-origin requests remain rejected.

## Run the bundled Explorer image

Because the [local management channel](configuration.md#local-management-channel) uses a per-user named pipe, a host-side Explorer cannot connect to a containerised broker. Use the optional bundled image (`linux/amd64` and `linux/arm64`) to run both processes in one container:

**Bash**

```bash
docker run --rm --name sbl-explorer \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 -p 127.0.0.1:5301:5301 \
  ghcr.io/tombiddulph/servicebus-lite-explorer:0.2.0
```

**PowerShell**

```pwsh
docker run --rm --name sbl-explorer `
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 -p 127.0.0.1:5301:5301 `
  ghcr.io/tombiddulph/servicebus-lite-explorer:0.2.0
```

Open `http://127.0.0.1:5301/$explorer/`. Only use trusted Docker networks — other containers on the same network can reach container listeners directly. See [Explorer](management-ui.md#bundled-docker-image) for MCP access via `docker exec`.

## Persist messages with SQLite

Mount a `Config.json` and a named volume to persist entities, rules, and messages:

**Bash**

```bash
docker run --rm \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_CONFIG_PATH=/app/Config.json \
  -e SERVICEBUSLITE_METADATA_PATH=/data/broker.db \
  -v "$PWD/samples/Config.json:/app/Config.json:ro" \
  -v servicebus-lite-data:/data \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
  ghcr.io/tombiddulph/servicebus-lite:0.2.0
```

**PowerShell**

```pwsh
docker run --rm `
  -e SERVICEBUSLITE_CONTAINER_BIND=true `
  -e SERVICEBUSLITE_CONFIG_PATH=/app/Config.json `
  -e SERVICEBUSLITE_METADATA_PATH=/data/broker.db `
  -v "${PWD}/samples/Config.json:/app/Config.json:ro" `
  -v servicebus-lite-data:/data `
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 `
  ghcr.io/tombiddulph/servicebus-lite:0.2.0
```

Run one broker per database file (the broker holds an exclusive file lock). The container runs as the non-root `app` user (UID `1654`); Docker initialises empty named volumes with that ownership, while bind mounts must be writable by UID `1654`.

## Build from source

**Bash**

```bash
# Headless broker
docker build -t servicebus-lite:local .
docker run --rm --pull=never --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 \
  servicebus-lite:local

# Bundled Explorer image
docker build -f Dockerfile.explorer -t servicebus-lite-explorer:local .
```

**PowerShell**

```pwsh
# Headless broker
docker build -t servicebus-lite:local .
docker run --rm --pull=never --name servicebus-lite `
  -e SERVICEBUSLITE_CONTAINER_BIND=true `
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 `
  servicebus-lite:local

# Bundled Explorer image
docker build -f Dockerfile.explorer -t servicebus-lite-explorer:local .
```

The chiseled image uses invariant globalisation and UTC (no ICU or IANA time-zone database; use explicit UTC timestamps). In [Aspire](aspire.md), chain `.WithLocalImage()` to use `servicebus-lite:local` instead of pulling from GHCR.

## Telemetry

OTLP export (`SERVICEBUSLITE_OTEL_ENABLED=true`, e.g. `OTEL_EXPORTER_OTLP_ENDPOINT=http://host.docker.internal:4317`), Prometheus `/metrics` (`SERVICEBUSLITE_PROMETHEUS_ENABLED=true`), and stdout operation logs (`SERVICEBUSLITE_OPERATION_LOGS=true`) are all off by default. See [Telemetry](telemetry.md).
