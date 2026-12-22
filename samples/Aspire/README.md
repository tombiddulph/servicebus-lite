# Recover a failed order with Aspire and Explorer

Send two synthetic orders through a .NET 11 API. Follow `order-102` from the
Aspire 17.0.2 dashboard to the dead-letter queue (DLQ), correct its quantity
in Explorer and verify that the worker completes the copy. The original stays
in the DLQ. No Azure account, preloaded data or telemetry collector is needed.

Only the [AppHost](AppHost/Program.cs) references `ServiceBusLite.Aspire.Hosting`.
The [API](Api/Program.cs) and [worker](Worker/Program.cs) share [Orders.cs](Orders.cs)
and use `AddAzureServiceBusClient` with `Azure.Messaging.ServiceBus` 7.21.0.
They reject missing, non-loopback or non-emulator connections. Keep all endpoints
on a trusted local machine: traffic is plaintext and credentials are unchecked.

## Start

Use Bash from the repository root with the .NET 11 SDK, Docker running Linux
containers and curl 7.82 or newer. The commands use the Aspire 17.0.2 CLI
through `dotnet tool exec`. The sample is outside the repository solution.
For [optional trace correlation](#optional-trace-correlation), prefix the
`ServiceBusLite__ImageTag` line with `ServiceBusLite__Diagnostics=true`.

```bash
tag="orders-$$-$RANDOM"
dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -o samples/Aspire/obj/feed
docker build -t "servicebus-lite:$tag" .
cd samples/Aspire
aspire17() { dotnet tool exec --yes Aspire.Cli@17.0.2 -- "$@"; }
ServiceBusLite__ImageTag="$tag" aspire17 run --isolated --detach
aspire17 describe
```

[NuGet.Config](NuGet.Config) maps the exact hosting package ID to the local
feed. The AppHost requires `0.1.0-preview.1`. When repacking that same version,
clear `obj/packages/servicebuslite.aspire.hosting` under `samples/Aspire` first so
NuGet sees the new build. An existing `NUGET_PACKAGES` overrides this cache.

Open the dashboard link printed by `run`. Wait for `messaging` to be healthy
and `api` and `worker` to be running. `WaitFor` gates both apps on broker
readiness. Copy the **api** HTTP base URL from `describe`. Aspire assigns host
ports each run; use the current dashboard's links even if a previous tab is open.

## Troubleshoot restore errors

If NuGet reports `NU1301` for `samples/Aspire/obj/feed`, the local hosting
package hasn't been built yet. This can happen when a dependency scanner
restores every project in a fresh checkout. From the repository root, run:

```bash
dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -o samples/Aspire/obj/feed
dotnet restore samples/Aspire/AppHost/AppHost.csproj
```

In CI, run the pack step before scanning the AppHost. An empty feed directory
won't supply the package. Keep the source mapping in `NuGet.Config` so the
sample uses the hosting library built from this checkout.

## Trigger one failure

In the terminal where you started Aspire, from `samples/Aspire`, paste the
URL when prompted:

```bash
read -rp 'API URL: ' api
api=${api%/}
curl -fsS --json '{"id":101,"quantity":2}' "$api/orders"
curl -fsS --json '{"id":102,"quantity":0}' "$api/orders"
aspire17 logs worker
```

HTTP 202 confirms each send. The worker logs each result **after** the SDK
settles the message. Quantity zero triggers `InvalidQuantity`. Once both log
lines appear, save the result of an SDK peek for comparison after the resend.
The API returns metadata for the first ten dead letters without locking or
removing them.

```bash
logs=$(aspire17 logs worker)
grep -F 'Completed order-101' <<< "$logs"
grep -F 'Dead-lettered order-102: InvalidQuantity' <<< "$logs"
dead=$(curl -fsS "$api/orders/dead-letters")
grep -F '"messageId":"order-102","deadLetterReason":"InvalidQuantity"' <<< "$dead"
```

## Send a corrected copy

Choose **one** path: follow the steps below or [run the browser test](#automate-the-resend).
Each send creates a new delivery on `orders` with a fresh delivery count and
no dead-letter reason. Sending a copy never edits or settles the source.

1. In Aspire, open **Resources → messaging → Explorer**. The link uses
   `http://localhost:<mapped-port>/$explorer/`. Keep the exact host and port:
   `WithManagementUi()` pins the browser origin to this broker.
2. Select **Entities → orders** (or use the queue's **Explorer** link from
   `WithExplorerLink()`). Set **Subqueue** to **Dead-letter (DLQ)**.
3. Click the sequence number for `order-102`. Check **Lifecycle** for
   `InvalidQuantity` and **Body** for `{"Id":102,"Quantity":0}`.
   If diagnostics are enabled, [check the trace ID](#optional-trace-correlation)
   before sending.
4. Select **Send a copy**. In **Message body**, enter `{"Id":102,"Quantity":2}`.
   Preserve the capitalization used by the worker. Leave **Repeat count** at `1`.
5. Set **ID policy** to **Use the same ID for all sends** and **Message ID** to
   `order-102-fixed`. Check that the destination is `orders`, click **Send**
   once, wait for `Sent 1 of 1.` and **Close**.

### Automate the resend

With exactly the original `order-102` in the DLQ, use the **messaging** resource's
Explorer root URL, including `/$explorer/` and the trailing slash. Paste it at
the prompt to preserve the literal `$`. From the same Bash shell in `samples/Aspire`,
with PowerShell 7 and [Chromium dependencies](../../tests/ServiceBusLite.UI.Tests/README.md):

```bash
read -rp 'Explorer URL: ' explorer
ui=../../tests/ServiceBusLite.UI.Tests
dotnet build "$ui" -c Release
pwsh -NoProfile -File "$ui/bin/Release/net11.0/playwright.ps1" install --only-shell chromium
SERVICEBUSLITE_ORDERS_API="$api" SERVICEBUSLITE_ORDERS_EXPLORER="$explorer" \
  dotnet test "$ui" -c Release --no-build \
  --filter FullyQualifiedName~MessageWorkflowTests.Recover_a_failed_order_in_the_running_Aspire_sample
```

The [test](../../tests/ServiceBusLite.UI.Tests/MessageWorkflowTests.cs) drives
Explorer in Chromium and compares the API's DLQ entry before and after sending.
Check that it **passed**; it skips when `SERVICEBUSLITE_ORDERS_EXPLORER` is unset.

## Verify both deliveries

After either path, wait for the worker's completion log and compare the peeks:

```bash
aspire17 logs worker | grep -F 'Completed order-102-fixed'
after=$(curl -fsS "$api/orders/dead-letters") && \
  test -n "$dead" && test "$after" = "$dead" && echo 'Original DLQ entry retained'
```

In Explorer, refresh the DLQ and inspect the original sequence again. It should
still show quantity `0` and `InvalidQuantity`. The worker has already consumed
the corrected copy, so use its log to confirm success.

## Optional trace correlation

With `ServiceBusLite__Diagnostics=true` at startup, the AppHost calls
`WithDiagnostics()` to export broker telemetry to Aspire's OTLP collector.
Before sending the copy manually, check **Application properties** on the
original. Look for a sampled W3C `traceparent` or `Diagnostic-Id` of the form
`00-<trace-id>-<span-id>-01`. Keep it in the draft to follow both deliveries.
If that context is missing or unsampled, use **Add property** in the composer
or edit the existing `traceparent`. Set this `string` property to
`00-11111111111111111111111111111111-2222222222222222-01` for the copy.

In Aspire **Traces**, look for that 32-digit hexadecimal trace ID (in the
example, `11111111111111111111111111111111`). Check `servicebuslite.publish`,
`servicebuslite.receive` and `servicebuslite.settlement` under that ID.
An ID added to the copy covers only the new delivery. Broker spans omit
message IDs and bodies; sampling can hide spans. See [telemetry](../../docs/telemetry.md)
for client instrumentation and [dashboard setup](../../docs/aspire-dashboard.md)
for collector settings.

## Stop

```bash
aspire17 stop
docker ps -a --filter "ancestor=servicebus-lite:$tag"
docker image rm "servicebus-lite:$tag"
```

The container list should be empty. Stopping discards the in-memory queue and
its dead letters. Return to the repository root (`cd ../..`) and repeat with
the newly assigned URLs to check a different host port. Reusing an ID within
one run sends another message.

See the [hosting package](../../src/ServiceBusLite.Aspire.Hosting/README.md) for
[topology and persistence](../../docs/aspire-topology.md), the
[Docker-free tool](../../docs/aspire-tool.md), [AppHost exports](../../docs/aspire-exports.md)
and the [Azure integration prototype](../../docs/aspire-azure.md).
