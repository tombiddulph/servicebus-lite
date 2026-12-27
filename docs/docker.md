# Docker

To run without Docker, see the [.NET tool guide](dotnet-tool.md). Migrating from
Microsoft's SQL-backed emulator? See [migration and troubleshooting](migration.md).

The default image is a **headless Native AOT broker** for Linux AMD64 and
ARM64. It contains the native executable and SQLite library, with no Explorer,
Blazor, shell, package manager, or `dotnet`. The administration port serves
`/health`, SDK Atom administration, and optional Prometheus `/metrics` only;
`/$explorer` and `/$explorer/api/v1` always return `404`.

## Run the image

Pull the published image for `linux/amd64` and `linux/arm64`:

- GHCR: `ghcr.io/tombiddulph/servicebus-lite:0.2.0`
- Docker Hub: `tombiddulph/servicebus-lite:0.2.0`

To build `servicebus-lite:local` from source and substitute it in the examples
below instead, see [Build from source](#build-from-source).

Listeners bind to loopback by default. Set `SERVICEBUSLITE_CONTAINER_BIND=true`
inside a container to bind AMQP (`5672`) and HTTP administration (`5300`) to
`0.0.0.0`, and publish both ports to host loopback only:

```sh
docker run --rm --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
  ghcr.io/tombiddulph/servicebus-lite:0.2.0
```

To run alongside another broker on ports `5672`/`5300`, map different host ports
such as `-p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300`.

For local development and testing only; see [SECURITY.md](../SECURITY.md).

Check readiness with `curl http://127.0.0.1:5300/health` — it returns
`{"ready":true}` (HTTP 200) once AMQP is ready, or HTTP 503 beforehand.

For SDK administration from another container, set `SERVICEBUSLITE_ADMIN_ALIAS`
to the broker's container DNS name (for example `messaging` permits
`messaging:5300` on an internal network). Browser-origin requests are rejected,
and this alias cannot be used to open Explorer. Explorer is a separate managed
application, described below.

## Run the bundled Explorer image

Pull the published optional image for `linux/amd64` and `linux/arm64`:

```sh
docker run --rm --name sbl-explorer \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 -p 127.0.0.1:5301:5301 \
  ghcr.io/tombiddulph/servicebus-lite-explorer:0.2.0
```

To build the optional image from the repository root instead:

```sh
docker build -f Dockerfile.explorer -t servicebus-lite-explorer:local .
docker run --rm --name sbl-explorer \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 -p 127.0.0.1:5301:5301 \
  servicebus-lite-explorer:local
```

Open `http://127.0.0.1:5301/$explorer/`. The broker and Explorer share a
private management channel inside the container. Only use trusted Docker
networks: peers on the network can reach the listeners directly even with
loopback port mappings. See [Explorer](management-ui.md) for MCP and
[Aspire](aspire.md) for container orchestration.

## Explorer is separate from the container

Explorer is not included in the default image and cannot be enabled with
`SERVICEBUSLITE_UI_ENABLED=true` (the headless broker rejects that setting at
startup). The optional bundled Explorer image above runs both processes in one
container. A host-process Explorer can instead run from the portable Explorer
ZIP (`dotnet ServiceBusLite.Explorer.Host.dll`, requiring the ASP.NET Core 11
runtime) or from the repository root with
`dotnet run --project src/ServiceBusLite.Explorer.Host`; it watches the broker's
private per-user named-pipe management channel. Start the broker with
`SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` to opt in.

The channel uses a per-user named pipe and descriptor in the current OS user's
local application data (or a user-specific temporary fallback), optionally
isolated per broker pair via `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`. Both
processes must run as the **same OS user in the same OS namespace**. A broker
container has its own filesystem, pipe namespace, and user home, so an Explorer
host on the host machine, in another container, or in a sidecar cannot connect
across that boundary; publishing loopback ports does not bridge the private
channel. The bundled image enables this flag automatically. For host Explorer
work, run a host-process broker (the [.NET tool](dotnet-tool.md) or
`dotnet run --project src/ServiceBusLite.Native`) and the
[Explorer host](management-ui.md) on the same machine. See the
[Aspire guide](aspire.md#explorer-and-the-private-management-channel) for the
available Aspire configurations.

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
  ghcr.io/tombiddulph/servicebus-lite:0.2.0
```

Stop and re-run with the same volume and configuration to recover messages. Run
only one emulator per database: the broker takes an exclusive file lock on the
configured SQLite metadata path at startup and refuses a second writer. The
native image has no `flock` or `dotnet`, so no wrapper process is involved.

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

The Dockerfile compiles the broker with strict Native AOT for the target
platform (`TARGETARCH` `amd64` or `arm64`) and copies only the native executable,
`libe_sqlite3.so`, licence, and notices into the chiseled runtime-dependencies
stage. The image has no shell or shared .NET runtime. It uses invariant
globalization and UTC, without ICU or the IANA time-zone database. Use
explicit UTC timestamps; setting `TZ` to a regional zone is unsupported.
In [Aspire](aspire.md), `AddServiceBusLite` defaults to
`ghcr.io/tombiddulph/servicebus-lite:0.2.0`; chain `.WithLocalImage()` to use
this `servicebus-lite:local` build instead.

## Telemetry

OTLP export (`SERVICEBUSLITE_OTEL_ENABLED=true` with
`OTEL_EXPORTER_OTLP_ENDPOINT`, e.g. `http://host.docker.internal:4317`),
Prometheus scraping (`SERVICEBUSLITE_PROMETHEUS_ENABLED=true`), and console
operation logs (`SERVICEBUSLITE_OPERATION_LOGS=true`) are all off by default.
See [telemetry](telemetry.md) and [diagnostic workflows](diagnostic-workflows.md).
