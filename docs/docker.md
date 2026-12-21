# Docker

To run without Docker, [build and install the .NET tool](dotnet-tool.md).

Build from the repository root:

```sh
docker build -t servicebus-lite:local .
```

Listeners remain loopback-only by default, including in the native executable. Set
`SERVICEBUSLITE_CONTAINER_BIND=true` explicitly in a container to bind AMQP and HTTP to
`0.0.0.0` inside its network namespace. Publish both ports to host loopback only:

```sh
docker run --rm --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 \
  servicebus-lite:local
```

Do not publish these unauthenticated development listeners on a public interface. Credentials
are accepted without validation and traffic is plaintext; use synthetic data only.

Check readiness with `curl http://127.0.0.1:15300/health`. It returns
`{"ready":true}` with HTTP 200 after AMQP is ready, or HTTP 503 before then.

The sample queue config can be mounted read-only and loaded by setting
`SERVICEBUSLITE_CONFIG_PATH` to its container path:

```sh
docker run --rm \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_CONFIG_PATH=/app/Config.json \
  -v "$PWD/samples/Config.json:/app/Config.json:ro" \
  -p 127.0.0.1:15672:5672 -p 127.0.0.1:15300:5300 \
  servicebus-lite:local
```

The sample config seeds the `orders` queue with `MaxDeliveryCount` set to 3. SDK-created entities,
rules, and messages are in memory unless `SERVICEBUSLITE_METADATA_PATH` points to a SQLite file.
Persist it on a writable volume, e.g.
`-v servicebus-lite-data:/data -e SERVICEBUSLITE_METADATA_PATH=/data/broker.db`.
Use one running emulator per database, and mount the same configuration on restart to
recover configured subscription messages.

OTLP export is off by default. To enable it, set
`SERVICEBUSLITE_OTEL_ENABLED=true` and configure the standard
`OTEL_EXPORTER_OTLP_ENDPOINT` (for example `http://host.docker.internal:4317` when the
collector runs on the Docker host). See [telemetry](telemetry.md) for other exporter settings.
