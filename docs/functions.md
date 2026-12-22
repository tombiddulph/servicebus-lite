# Azure Functions isolated Docker probe (private issue `#182`)

A repeatable check for the real Azure Functions isolated host and Service Bus
trigger against `servicebus-lite`. It exists because the vendor emulator fails
to resolve bridged Docker aliases from `ServiceBusTrigger` ([upstream report](https://github.com/Azure/azure-service-bus-emulator-installer/issues/87)),
and Aspire checks do not exercise the Functions binding.

The workflow lives in [tests/functions](../tests/functions) and builds a fresh
Functions image under a unique per-run tag, `sbl-functions:functions-<run-id>`.
It does not rewrite shared tags, use Azure credentials, a real Service Bus
namespace, or an Azure Storage account.

## Verified versions and platform

The versions below were exercised on 2026-12-22 with Linux amd64, Docker 29.10.2
and .NET SDK 11.0.101 (target `net10.0`). The host, SDK and Azurite images are
pinned by tag and digest in [tests/functions/Dockerfile](../tests/functions/Dockerfile)
and [tests/functions/smoke.cs](../tests/functions/smoke.cs).

| Component | Pin | Notes |
|---|---|---|
| Functions host image | `mcr.microsoft.com/azure-functions/dotnet-isolated:4.1055.300-4-dotnet-isolated10.0` (`sha256:32c2204072fd98ddc0f09dc6988efec7e4a00bc5408ea46b8340b6cf92fac00e`) | Host 4.1055.300.4, .NET 10 isolated worker |
| Isolated worker | `Microsoft.Azure.Functions.Worker` 2.52.0 | `FunctionApp.csproj` |
| Worker SDK | `Microsoft.Azure.Functions.Worker.Sdk` 2.1.0 | Generates `functions.metadata` and worker extensions |
| Service Bus extension | `Microsoft.Azure.Functions.Worker.Extensions.ServiceBus` 5.24.0 | Bundles the Web Jobs Service Bus extension 5.17.0 reported in `extensions.json` |
| Service Bus SDK | `Azure.Messaging.ServiceBus` 7.21.0 | Function app, probe and host-side assertions |
| Host storage emulator | `mcr.microsoft.com/azure-storage/azurite` 3.38.0 (`sha256:c26024d62bf4a5b88a40968afd217234c00e1fc9a4790dc6105d1ca7979f6eec`) | Local bookkeeping only; no cloud storage |
| Build SDK image | `mcr.microsoft.com/dotnet/sdk:11.0.101` (`sha256:d50f6bd1a60bcc7a16eb0ea542e5663a7ddba5308a35f106c53e5c4465873831`) | Matches the root Dockerfile |

The image builds `FunctionApp` and the small `Probe` sender into the unique
per-run tag `sbl-functions:functions-<run-id>`. The broker image is built from
the repository root `Dockerfile` with a matching disposable per-run tag. Both
images are removed during teardown without force-removing images or touching
pre-existing tags.

## Local prerequisites and command

- Linux Docker daemon with Linux containers. `linux/amd64` is verified; the
  base images also publish arm64 variants, but arm64 has not been tested here.
- .NET 11 SDK for `dotnet run --file`; first build needs network access to pull
  the pinned base images and restore NuGet packages.
- Run from the repository root. Keep loopback published ports private and use
  synthetic messages only; development credentials are not validated.
- No Azure login, subscription, connection string or outbound Azure endpoint is
  required at runtime. Azurite provides `AzureWebJobsStorage` inside the private
  network, and the function connects only to the broker alias.

```sh
dotnet run --file tests/functions/smoke.cs -c Release
```

The command prints the run ID, Docker platform, SDK version, readiness ports,
verified delivery counts and shutdown timings, ending with
`Functions isolated Docker smoke: OK`. On failure it stops at the first failed
stage, exits non-zero, and prints the stage, exception, container states and
bounded tails of container logs as failure evidence.

## What the workflow exercises

1. Builds unique per-run Functions and broker images, creates a private
   user-defined Docker network, starts pinned Azurite and the broker with
   network alias `messaging`, and publishes dynamic loopback ports for AMQP,
   HTTP administration and the Functions host HTTP listener.
2. Waits for broker readiness at `GET /health` returning `{"ready":true}` on
   the dynamic host port and verifies the configured mixed-case entities
   through `ServiceBusAdministrationClient` on the dynamic administration port.
3. Starts the real Functions host, waits for its root readiness page and
   `Host started` log, then runs a separate probe container on the private
   network. The probe sends lowercase `orders` and `events` AMQP paths to prove
   mixed-case path resolution against configured `Orders` and `Events`.
4. Exercises queue `Orders` and topic subscription `Events/Subscriptions/MixedCaseSub`
   triggers with three messages each:
   - success: delivery 1 completed.
   - transient failure: delivery 1 abandoned, delivery 2 completed.
   - poison: deliveries 1, 2 and 3 abandoned; `MaxDeliveryCount` is 3, and the
     message moves to the dead-letter queue with reason
     `MaxDeliveryCountExceeded`.
5. Verifies all consumed IDs and delivery/action sequences from outside the
   function by reading receipts from the separate `Receipts` queue over the
   dynamic host AMQP port. It also checks that active queue/subscription and
   receipt queues are empty and that each DLQ has exactly the expected poison ID.
6. Stops the Functions host (graceful SIGTERM), sends queue and subscription
   messages while it is stopped, checks that both remain pending and no receipt
   exists, starts the same container again, and verifies each pending ID is
   consumed once with delivery count 1 after the restart.
7. Stops the Functions host and broker within bounded timeouts and verifies
   both exit with status 0.

## Alias and administration settings

| Setting | Value / behavior |
|---|---|
| Broker bind | `SERVICEBUSLITE_CONTAINER_BIND=true` binds AMQP and HTTP to `0.0.0.0` inside the container. Host ports are published only on `127.0.0.1` with dynamic ports. Never expose these unauthenticated listeners publicly. |
| Broker network alias | Container DNS alias `messaging` on the private user-defined network. |
| Broker admin alias | `SERVICEBUSLITE_ADMIN_ALIAS=messaging` must be the exact broker DNS name and requires container bind. It permits HTTP SDK administration addressed to `Host: messaging:5300` from another container and cannot be used to open Explorer. |
| Broker configuration | `SERVICEBUSLITE_CONFIG_PATH=/app/Config.json`, mounted read-only from `tests/functions/Config.json`. Seeds `Orders`, `Receipts`, topic `Events` and subscription `MixedCaseSub`. |
| Function connection | App setting `ServiceBus=Endpoint=sb://messaging;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;`. Triggers use AMQP on port 5672 via the alias; the connection string has no administration port. |
| SDK administration from another container | Use a separate connection string with `Endpoint=sb://messaging:5300;...` when addressing the HTTP administration listener by alias. The host-side harness instead uses the dynamic `127.0.0.1:<port>` administration origin. |
| Functions host storage | `AzureWebJobsStorage` points at local Azurite by network alias `azurite` (ports 10000–10002). The host needs this for its normal lease/bookkeeping behavior. |
| Functions host entrypoint | The test image invokes `/azure-functions-host/Microsoft.Azure.WebJobs.Script.WebHost` directly instead of the base image's shell startup script. Direct execution makes the real host PID 1 so `docker stop` sends SIGTERM to the host and shutdown/restart are graceful; the CA and runtime-inventory wrapper scripts are not needed for this local probe. |
| Functions host readiness | Polls the dynamic host port root page for `up and running` and checks the host log for `Host started`. Docker may assign a new dynamic host port when the same container is restarted, so the harness re-reads `docker port` after `docker start`. |
| Trigger paths | Attributes use `Orders` and `Events` / `MixedCaseSub`. The probe's lowercase sends cover case-insensitive broker path resolution while the trigger receipt source records the mixed-case subscription path. |

## Limits and non-goals

- Covers only the .NET 10 isolated `ServiceBusTrigger` for basic queue and
  topic/subscription messages with manual settlement (`ServiceBusMessageActions`)
  and a custom `ServiceBusClient` sender for receipts. HTTP, timer, durable,
  blob and other bindings are not exercised.
- Does not cover sessions, duplicate detection, forwarding, auto-forwarding,
  SQL/correlation filter rules on subscriptions, prefetch/batching,
  concurrency above one (`maxConcurrentCalls: 1` for deterministic delivery
  counts), lock renewal, lock expiry, deferred/scheduled messages, or entity
  administration through the Function itself.
- Broker storage is in-memory. Host restart keeps the same broker process and
  queued messages; broker restart, SQLite persistence and recovery are not part
  of this probe.
- Azurite is only local Functions host storage. The probe asserts no external
  Azure endpoint is configured or needed, but does not test Azure identity,
  RBAC, Entra ID, TLS, or a real Azure Service Bus namespace.
- The network is a private user-defined bridge network, not `--internal`:
  Docker 29.10.2 does not publish `-p` loopback ports on an `--internal`
  network (the port mappings are ignored), which is incompatible with dynamic
  host ports. Runtime containers still have no configured external Azure
  endpoint.
- Verified on Linux amd64 only. Dynamic host ports are loopback-only and the
  broker network is plaintext development AMQP with unvalidated synthetic
  credentials.
- Failure evidence is bounded: container log tails (last 80 lines, lines
  capped at 500 characters), container states, stage and command errors are
  printed; full logs are not uploaded and should not contain real data.

## Automation, teardown and failure evidence

All Docker commands have explicit timeouts: 5 minutes for image builds, 30
seconds for probe sends and host readiness, 8–30 seconds for broker/receipt
waits, 15–20 seconds for graceful stops, and 10–20 seconds per cleanup command,
with an overall 5-minute scenario deadline. Containers carry a unique run label;
the `finally` block removes only containers with that label, the run's network,
and the two unique per-run images using plain `docker image rm` after the
containers are gone. It never force-removes images and never overwrites a
pre-existing tag; other worktrees' images and containers are not touched.
