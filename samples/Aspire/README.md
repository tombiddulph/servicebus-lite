# Recover a failed order with Aspire

Send two synthetic orders through a .NET 11 API, watch `order-102` dead-letter
in worker logs and Aspire's live queue counts, repair and resubmit it from the
dead-letter queue (DLQ), and confirm the worker completes `order-102-fixed`
while the DLQ drains to zero.

Only the [AppHost](AppHost/Program.cs) references `ServiceBusLite.Aspire.Hosting`.
The [API](Api/Program.cs) and [worker](Worker/Program.cs) share
[Orders.cs](Orders.cs) and use `AddAzureServiceBusClient` with
`Azure.Messaging.ServiceBus` 7.21.0. For local development only; see
[SECURITY.md](../../SECURITY.md).

`AddServiceBusLite` runs the headless Native AOT broker container: the Aspire
dashboard exposes the broker's **Health** link plus live Atom counts and
**Pause Receives** / **Resume** commands on the `orders` queue, without Explorer
links (the separate managed Explorer cannot connect across a Docker container
boundary). To launch a host-process broker with a companion Explorer link in
Aspire instead, use `AddServiceBusLiteTool` (see
[docs/aspire-tool.md](../../docs/aspire-tool.md)).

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

Open the dashboard URL printed by `run`, wait for `messaging` (`orders`) to be
healthy and `api`/`worker` to be running, then copy the **api** HTTP base URL
from `describe`. In **Resources**, `messaging` displays its **Health** URL and
child queue `orders` streams live `Active Messages`, `Dead-Letter Messages`,
`Scheduled Messages` and `Status`.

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
worker logs and inspect the DLQ through the API:

```bash
logs=$(aspire17 logs worker)
grep -F 'Completed order-101' <<< "$logs"
grep -F 'Dead-lettered order-102: InvalidQuantity' <<< "$logs"
dead=$(curl -fsS "$api/orders/dead-letters")
grep -F '"messageId":"order-102","deadLetterReason":"InvalidQuantity"' <<< "$dead"
```

In the Aspire dashboard, select **Resources → orders** to see
**Dead-Letter Messages** update to `1`.

## 3. Repair and resubmit the dead-lettered order

For an optional dashboard check, run **Pause Receives** in **Resources → orders**.
Wait for `Status` to switch to `ReceiveDisabled`, then click **Resume** and
wait for `Active` before resubmitting.

Resubmit `order-102` with a positive quantity:

```bash
repaired=$(curl -fsS --json '{"quantity":2}' "$api/orders/dead-letters/order-102/resubmit")
grep -F '"replacedMessageId":"order-102","messageId":"order-102-fixed"' <<< "$repaired"
```

The endpoint receives `order-102` from the DLQ in peek-lock mode, publishes
`order-102-fixed` (`CorrelationId = "order-102"`) to `orders`, and completes the
original DLQ delivery. This demo assumes a single dead letter. It checks one
batch of up to 25 messages, and sending and completing are separate operations.
If completion fails, check for the replacement before retrying.
For interactive browser DLQ workflows against a
host-process broker, see [management-ui.md](../../docs/management-ui.md) and
[tests/ServiceBusLite.UI.Tests/README.md](../../tests/ServiceBusLite.UI.Tests/README.md).

## 4. Confirm the worker completes the repaired order

```bash
aspire17 logs worker | grep -F 'Completed order-102-fixed'
after=$(curl -fsS "$api/orders/dead-letters") && \
  test "$after" = "[]" && echo 'DLQ drained'
```

In **Resources → orders**, confirm **Active Messages** and
**Dead-Letter Messages** are both `0`.

## Optional trace correlation

With `ServiceBusLite__Diagnostics=true`, the AppHost calls `WithDiagnostics()`
to export broker telemetry to Aspire's OTLP collector. Send a failing order with
a W3C `traceparent` header and resubmit it:

```bash
tp='00-11111111111111111111111111111111-2222222222222222-01'
curl -fsS -H "traceparent: $tp" --json '{"id":103,"quantity":0}' "$api/orders"
# Wait until the worker logs "Dead-lettered order-103" before continuing.
aspire17 logs worker
curl -fsS --json '{"quantity":3}' "$api/orders/dead-letters/order-103/resubmit"
```

Search trace ID `11111111111111111111111111111111` in Aspire **Traces** to
inspect the correlated `servicebuslite.publish`, `servicebuslite.receive` and
`servicebuslite.settlement` spans across both the dead-lettered attempt and the
repaired delivery. See [telemetry](../../docs/telemetry.md) and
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
- **Stale package after repacking `0.1.1`**: Delete
  `samples/Aspire/obj/packages/servicebuslite.aspire.hosting` first so NuGet
  restores the new build (`NUGET_PACKAGES` overrides this cache path).
- **Image pull failure when overriding tags**: `AddServiceBusLite` defaults to
  `ghcr.io/tombiddulph/servicebus-lite:0.1.1` (`ImagePullPolicy.Missing`). Use
  `.WithLocalImage(tag)` (or `.WithLocalImage()` for `servicebus-lite:local`)
  rather than `.WithImageTag(tag)` so Aspire runs the local Docker build with
  `ImagePullPolicy.Never`.

See the [Aspire hosting hub](../../src/ServiceBusLite.Aspire.Hosting/README.md)
for topology, persistence, the Docker-free tool and TypeScript exports.
