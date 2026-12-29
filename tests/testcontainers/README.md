# ServiceBusLite.Testcontainers live integration tests

Live Docker integration tests (`ServiceBusLite.Testcontainers.IntegrationTests.csproj`) exercising the real `ServiceBusLite.Testcontainers` module (`ServiceBusLiteBuilder` and `ServiceBusLiteContainer`). For user documentation, installation, and xUnit / NUnit / MSTest examples, see [docs/testcontainers.md](../../docs/testcontainers.md).

## Build and run tests

From the repository root with Docker and the .NET 11 SDK:

```bash
docker build -t servicebus-lite:local .
dotnet test tests/testcontainers/ServiceBusLite.Testcontainers.IntegrationTests.csproj -c Release -warnaserror
```

Override the image via `SERVICEBUSLITE_TEST_IMAGE`:

```bash
docker build -t sbl-fixture:local .
SERVICEBUSLITE_TEST_IMAGE=sbl-fixture:local \
  dotnet test tests/testcontainers/ServiceBusLite.Testcontainers.IntegrationTests.csproj -c Release -warnaserror
```

## Verify published ports

Use a trusted, disposable local daemon with the local image above, synthetic data and dummy credentials. The Docker CLI and Testcontainers must target the same daemon. Review [host port publication](../../docs/testcontainers.md#host-port-publication) before starting: an unset address can expose both ports on all interfaces.

The startup and readiness tests compare the requested `HostIp` with the expected policy and check every effective address and mapped port for AMQP and administration. Run just the readiness test to avoid SDK administration calls when testing a runner:

```bash
dotnet test tests/testcontainers -c Release --filter FullyQualifiedName~Readiness_health_endpoint
```

- On a workstation, run once with the local socket or pipe and again with `TESTCONTAINERS_HOST_OVERRIDE=127.0.0.1`. Both expect IPv4 loopback.
- In an isolated runner with `/.dockerenv`, repeat the command only if the daemon already publishes to loopback and the runner can reach that loopback. The test expects an unset request and an effective `127.0.0.1` by default.
- For a daemon-selected mapping, set `SERVICEBUSLITE_TEST_DAEMON_HOST_IPS` to the complete comma-separated list of expected addresses from the fixture configuration. This only changes assertions. For the filtered test, `SERVICEBUSLITE_TEST_NON_LOOPBACK_HOST` can name a local alias resolving to the isolated fixture's loopback; set `SERVICEBUSLITE_TEST_DAEMON_HOST_IPS=127.0.0.1` alongside it. Do not widen access to run this check.

## Verify the packed NuGet package

Run `tests/testcontainers/run-packed.sh` to pack `ServiceBusLite.Testcontainers` into a local feed and verify package consumption against a real Docker container:

```bash
bash tests/testcontainers/run-packed.sh
```
