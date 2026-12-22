# Docker

To run without Docker, [build and install the .NET tool](dotnet-tool.md). To
migrate from Microsoft's SQL-backed emulator, see the
[migration and troubleshooting guide](migration.md).

## Build and run

Build the preview from the repository root. There is no public image yet.
The local image name is `servicebus-lite:<PackageVersion>`. The Dockerfile pins
both .NET base images by digest and sets `org.opencontainers.image.source` to the
repository URL and `org.opencontainers.image.version` to the package version.
The project licence and bundled notices are readable at `/app/LICENSE` and
`/app/THIRD-PARTY-NOTICES.md`. The runtime's own licence and notices remain
under `/usr/share/dotnet/`.

```sh
image=${SERVICEBUSLITE_IMAGE:-servicebus-lite:0.1.0-preview.1}
docker build -t "$image" .
```

For a development build, set `SERVICEBUSLITE_IMAGE=servicebus-lite:local` before
the snippet. This shell override matches the Aspire AppHost's local default.
To use the versioned build in Aspire, call
`builder.AddServiceBusLite("messaging").WithImage("servicebus-lite", "0.1.0-preview.1")`.

Listeners remain loopback-only by default, including in the native executable. Set
`SERVICEBUSLITE_CONTAINER_BIND=true` explicitly in a container to bind AMQP and HTTP to
`0.0.0.0` inside its network namespace. Publish both ports to host loopback only:

```sh
docker run --rm --pull=never --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 \
  "$image"
```

Do not publish these unauthenticated development listeners on a public interface. Credentials
are accepted without validation and traffic is plaintext; use synthetic data only.

Check readiness with `curl http://127.0.0.1:15300/health`. It returns
`{"ready":true}` with HTTP 200 after AMQP is ready, or HTTP 503 before then.

Explorer defaults to off on this bind. To manage the broker and inspect messages, add
`-e SERVICEBUSLITE_UI_ENABLED=true` before the image argument and open
`http://127.0.0.1:15300/$explorer/` in a browser with WebSockets enabled.
Keep the network private. Host and Origin checks do not authenticate callers. For a fixed mapping,
`-e SERVICEBUSLITE_UI_ORIGIN=http://127.0.0.1:15300` pins the browser-facing address.
Use the same options with the SQLite example below for the [routing walkthrough](management-ui.md#available-now).

For SDK administration from another container, set `SERVICEBUSLITE_ADMIN_ALIAS`
to the broker's exact container DNS name. For example, `messaging` allows
SDK requests addressed to `messaging:5300` on the internal network. The Aspire
resource sets this automatically. This alias cannot be used to open Explorer.

## Persist messages across replacements

By default, each process starts with fresh in-memory storage. Stop the first
example and run this one to load the read-only sample configuration and store
SDK-created entities, rules and messages in SQLite:

```sh
docker run --rm --pull=never \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_CONFIG_PATH=/app/Config.json \
  -e SERVICEBUSLITE_METADATA_PATH=/data/broker.db \
  -v "$PWD/samples/Config.json:/app/Config.json:ro" \
  -v servicebus-lite-data:/data \
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 \
  "$image"
```

The sample seeds `orders` with `MaxDeliveryCount` set to 3. Stop and repeat the
command to recover messages. Reuse the same configuration for configured
subscriptions and keep the database and WAL files together on the named volume.
Run only one emulator per database.

The process runs as the .NET `app` user (UID 1654). Docker initializes an empty
named volume from `/data` with that user's ownership. Existing mounts must allow
this user to create and update files. A read-only `/data` prevents SQLite startup.

## Verify the image

With Docker running Linux containers and the .NET 11 SDK installed, run from
the repository root:

```sh
dotnet run --file tests/docker/smoke.cs
```

The smoke test builds a disposable local image, maps dynamic host loopback ports
and checks health, SDK administration, AMQP, file permissions, SQLite recovery,
memory isolation and read-only storage failure. It also checks scheduled and dead-lettered
messages across SQLite container replacement. It removes its containers, volume and image
without pushing anything. Tested on native `linux/amd64` and `linux/arm64`.
The architecture guard in the smoke test refuses emulated
or cross-architecture results. See [native ARM64 verification](arm64.md) for the guard
and manual checklist.

## Telemetry

OTLP export is off by default. To enable it, set
`SERVICEBUSLITE_OTEL_ENABLED=true` and configure the standard
`OTEL_EXPORTER_OTLP_ENDPOINT` (for example `http://host.docker.internal:4317` when the
collector runs on the Docker host). See [telemetry](telemetry.md) for other exporter settings.

Prometheus scraping is a separate opt-in: add `-e SERVICEBUSLITE_PROMETHEUS_ENABLED=true`
and scrape the mapped administration port. The endpoint uses the same request checks;
publish it on host loopback or a trusted network only.

For collector-free troubleshooting, add `-e SERVICEBUSLITE_OPERATION_LOGS=true` to the
`docker run` command and read compact, redacted JSON operation lines with
`docker logs -f servicebus-lite`. This works with OTLP disabled and is off by default.
See [operation logs](telemetry.md#operation-logs) for fields and limits, or the
[synthetic retry walkthrough](diagnostic-workflows.md#follow-a-retry-in-operation-logs).
