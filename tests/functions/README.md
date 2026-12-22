# Azure Functions isolated Docker probe

Repeatable end-to-end verification of the Azure Functions .NET 10 isolated `ServiceBusTrigger` against `servicebus-lite` over a bridged Docker network. See [docs/functions.md](../../docs/functions.md) for general usage guidance.

## Prerequisites and command

- Linux Docker daemon (`linux/amd64` verified; arm64 untested).
- .NET 11 SDK for `dotnet run --file` (first run needs network access to pull base images and restore NuGet packages; runtime needs no Azure login or outbound Azure endpoints).
- Run from the repository root with synthetic data only (see [SECURITY.md](../../SECURITY.md)):

```sh
dotnet run --file tests/functions/smoke.cs -c Release
```

The harness prints the run ID, platform, SDK version, dynamic loopback ports, verified delivery counts, and shutdown timings, ending with `Functions isolated Docker smoke: OK`. On failure it exits non-zero with the failing stage, exception, container states, and bounded container log tails (last 80 lines, capped at 500 characters per line).

## Pinned components

Base image tags and digests are pinned in [Dockerfile](Dockerfile) and [smoke.cs](smoke.cs):

| Component | Version |
| --- | --- |
| Functions host image | `mcr.microsoft.com/azure-functions/dotnet-isolated:4.1055.300-4-dotnet-isolated10.0` |
| Build SDK image | `mcr.microsoft.com/dotnet/sdk:11.0.101` |
| Azurite image | `mcr.microsoft.com/azure-storage/azurite:3.38.0` |
| `Microsoft.Azure.Functions.Worker` / `Worker.Sdk` | `2.52.0` / `2.1.0` |
| `Microsoft.Azure.Functions.Worker.Extensions.ServiceBus` | `5.24.0` (WebJobs `5.17.0`) |
| `Azure.Messaging.ServiceBus` | `7.21.0` |

## What the probe exercises

1. Builds disposable per-run broker and Functions images (`sbl-functions:functions-<run-id>`), creates a user-defined Docker bridge network (not `--internal`, which ignores `-p` loopback mappings), and starts Azurite (`azurite`) and the broker (`messaging`) with dynamic `127.0.0.1` ports.
2. Waits for broker `GET /health` (`{"ready":true}`) and verifies mixed-case entities (`Orders`, `Receipts`, `Events/Subscriptions/MixedCaseSub`) seeded from [Config.json](Config.json) via `ServiceBusAdministrationClient`.
3. Starts the Functions host directly via `/azure-functions-host/Microsoft.Azure.WebJobs.Script.WebHost` (PID 1 for graceful `SIGTERM`), waits for `up and running` on the dynamic HTTP port and `Host started` in logs, then runs a probe container sending lowercase `orders` and `events` AMQP paths.
4. Verifies three messages each on queue `Orders` and subscription `Events/Subscriptions/MixedCaseSub` (`maxConcurrentCalls: 1`):
   - **Success:** delivery 1 completed.
   - **Transient failure:** delivery 1 abandoned, delivery 2 completed.
   - **Poison:** deliveries 1–3 abandoned (`MaxDeliveryCount = 3`), moved to DLQ with reason `MaxDeliveryCountExceeded`.
5. Reads receipts from `Receipts` over the host AMQP port and confirms active queues, receipts, and DLQ contents match expectations.
6. Stops the Functions host (`SIGTERM`), enqueues messages while stopped, confirms they remain pending with no receipts, restarts the same container (re-reading `docker port` for its reassigned host port), and verifies each pending message is consumed once at delivery count 1.
7. Stops both the Functions host and broker and verifies exit status `0`.

## Container environment settings

| Setting | Purpose |
| --- | --- |
| `SERVICEBUSLITE_CONTAINER_BIND=true` | Binds AMQP (`5672`) and HTTP (`5300`) to `0.0.0.0` inside the container (host ports stay bound to `127.0.0.1`). |
| `SERVICEBUSLITE_ADMIN_ALIAS=messaging` | Allows container-to-container SDK Atom administration via `Host: messaging:5300` (Explorer remains disallowed on aliases). |
| `SERVICEBUSLITE_CONFIG_PATH=/app/Config.json` | Read-only mount of [Config.json](Config.json). |
| `ServiceBus` app setting | `Endpoint=sb://messaging;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;` |
| `AzureWebJobsStorage` | Points at `azurite` (ports `10000–10002`) for host lease bookkeeping. |

## Timeouts, teardown, and limits

- **Timeouts:** 5 min image builds, 30 s probe sends and host readiness, 8–30 s broker/receipt waits, 15–20 s graceful stops, 10–20 s per cleanup command, and a 5 min overall deadline.
- **Teardown:** A `finally` block removes only containers matching the unique run label, the run network, and the two per-run images via plain `docker image rm` (never force-removing or overwriting shared tags).
- **Limits:** Exercises basic in-memory queue and topic/subscription triggers with manual settlement only; excludes other bindings, sessions, duplicate detection, forwarding, filter rules, prefetch/batching, concurrency > 1, lock renewal/expiry, deferred/scheduled messages, SQLite recovery, TLS, and Azure identity.
