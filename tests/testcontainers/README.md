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

## Verify the packed NuGet package

Run `tests/testcontainers/run-packed.sh` to pack `ServiceBusLite.Testcontainers` into a local feed and verify package consumption against a real Docker container:

```bash
bash tests/testcontainers/run-packed.sh
```
