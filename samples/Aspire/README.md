# Recover a failed order with Aspire and Explorer

Send two synthetic orders through a .NET 11 API, watch `order-102` dead-letter,
fix its quantity in Explorer, and confirm the worker completes the copy while
the original remains in the dead-letter queue (DLQ).

Only the [AppHost](AppHost/Program.cs) references `ServiceBusLite.Aspire.Hosting`.
The [API](Api/Program.cs) and [worker](Worker/Program.cs) share
[Orders.cs](Orders.cs) and use `AddAzureServiceBusClient` with
`Azure.Messaging.ServiceBus` 7.21.0. For local development only; see
[SECURITY.md](../../SECURITY.md).

## 1. Start the sample

Requires the .NET 11 SDK, Docker (Linux containers), Bash and `curl` 7.82+.
From the repository root (prefix the `aspire17 run` line with
`ServiceBusLite__Diagnostics=true` for
[optional trace correlation](#optional-trace-correlation)):

```bash
tag="orders-$$-$RANDOM"
dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -o samples/Aspire/obj/feed
docker build -t "servicebus-lite:$tag" .
cd samples/Aspire
aspire17() { dotnet tool exec --yes Aspire.Cli@17.0.2 -- "$@"; }
ServiceBusLite__ImageTag="$tag" aspire17 run --isolated --detach
aspire17 describe
```

Open the dashboard URL printed by `run`, wait for `messaging` to be healthy and
`api`/`worker` to be running, then copy the **api** HTTP base URL from
`describe`.

## 2. Send two orders and watch one dead-letter

From `samples/Aspire`, paste the **api** URL when prompted:

```bash
read -rp 'API URL: ' api
api=${api%/}
curl -fsS --json '{"id":101,"quantity":2}' "$api/orders"
curl -fsS --json '{"id":102,"quantity":0}' "$api/orders"
aspire17 logs worker
```

Quantity `0` triggers `InvalidQuantity`. Once both log lines appear, check the
worker logs and save the initial DLQ peek:

```bash
logs=$(aspire17 logs worker)
grep -F 'Completed order-101' <<< "$logs"
grep -F 'Dead-lettered order-102: InvalidQuantity' <<< "$logs"
dead=$(curl -fsS "$api/orders/dead-letters")
grep -F '"messageId":"order-102","deadLetterReason":"InvalidQuantity"' <<< "$dead"
```

## 3. Fix and resend in Explorer

1. In the Aspire dashboard, open **Resources → messaging → Explorer** (or the
   `orders` queue's **Explorer** link).
2. Open **Entities → orders**, set **Subqueue** to **Dead-letter (DLQ)**, and
   select `order-102` (body `{"Id":102,"Quantity":0}`, reason `InvalidQuantity`).
3. Click **Send a copy** and set:
   - **Message body**: `{"Id":102,"Quantity":2}` (preserve capitalisation)
   - **Repeat count**: `1`
   - **ID policy**: **Use the same ID for all sends**
   - **Message ID**: `order-102-fixed`
4. Confirm destination `orders`, click **Send**, wait for `Sent 1 of 1.` and
   **Close**.

Sending a copy never edits or settles the source message. See
[management-ui.md](../../docs/management-ui.md) for Explorer details, or
[tests/ServiceBusLite.UI.Tests/README.md](../../tests/ServiceBusLite.UI.Tests/README.md)
to run the automated Playwright version of this workflow.

## 4. Confirm the worker completes the copy

```bash
aspire17 logs worker | grep -F 'Completed order-102-fixed'
after=$(curl -fsS "$api/orders/dead-letters") && \
  test -n "$dead" && test "$after" = "$dead" && echo 'Original DLQ entry retained'
```

Refresh the DLQ in Explorer to confirm the original `order-102` is still there.

## Optional trace correlation

With `ServiceBusLite__Diagnostics=true`, the AppHost calls `WithDiagnostics()`
to export broker telemetry to Aspire's OTLP collector. Before sending the copy,
keep any sampled `traceparent` / `Diagnostic-Id` property on the original—or
set a `string` `traceparent` property to
`00-11111111111111111111111111111111-2222222222222222-01`—then search its
32-digit trace ID in Aspire **Traces** (`servicebuslite.publish`,
`servicebuslite.receive`, `servicebuslite.settlement`). See
[telemetry](../../docs/telemetry.md) and
[Aspire dashboard](../../docs/aspire-dashboard.md).

## Stop

```bash
aspire17 stop
docker ps -a --filter "ancestor=servicebus-lite:$tag"
docker image rm "servicebus-lite:$tag"
```

Stopping discards the in-memory queue and dead letters.

## Troubleshooting

- **`NU1301` for `samples/Aspire/obj/feed`**: The local hosting package has not
  been packed yet (for example in a fresh checkout or CI scanner). From the
  repository root, run:
  ```bash
  dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -o samples/Aspire/obj/feed
  dotnet restore samples/Aspire/AppHost/AppHost.csproj
  ```
  Keep the source mapping in [NuGet.Config](NuGet.Config) so the AppHost uses
  the local build.
- **Stale package after repacking `0.1.0-preview.3`**: Delete
  `samples/Aspire/obj/packages/servicebuslite.aspire.hosting` first so NuGet
  restores the new build (`NUGET_PACKAGES` overrides this cache path).
- **Stale Explorer tabs**: Aspire assigns new host ports each run; always open
  links from the current dashboard.

See the [Aspire hosting hub](../../src/ServiceBusLite.Aspire.Hosting/README.md)
for topology, persistence, the Docker-free tool and TypeScript exports.
