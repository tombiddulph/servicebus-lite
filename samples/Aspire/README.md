# Orders with Aspire 17

Send two synthetic orders through a .NET 11 API. A worker completes one and
dead-letters the other on the default `orders` queue. Only the AppHost references
`ServiceBusLite.Aspire.Hosting`. The API and worker share [Orders.cs](Orders.cs)
and use `AddAzureServiceBusClient` with `Azure.Messaging.ServiceBus` 7.21.0.
They reject missing, non-loopback or non-emulator connections. No Azure account
is needed. Keep the plaintext, unauthenticated sample local.

## Start

Use Bash from the repository root with the .NET 11 SDK, Docker running Linux
containers and curl 7.82 or newer. The commands use the Aspire 17.0.2 CLI
through `dotnet tool exec`. The sample is outside the repository solution.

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

The dashboard link printed by `run` shows the resources. Wait for `messaging`,
`api` and `worker` to be running. `WaitFor` gates both apps on broker readiness.
Copy the **api** HTTP URL from `describe`; Aspire picks new ports each run.

## Send and inspect

In the same terminal, paste the URL when prompted:

```bash
read -rp 'API URL: ' api
api=${api%/}
curl -fsS --json '{"id":101,"quantity":2}' "$api/orders"
curl -fsS --json '{"id":102,"quantity":0}' "$api/orders"
aspire17 logs worker
curl -fsS "$api/orders/dead-letters"
```

HTTP 202 confirms the send. The worker logs each result **after** the SDK
settles the message. Look for `Completed order-101` and
`Dead-lettered order-102: InvalidQuantity`. Zero quantity deliberately triggers
that failure. The GET peeks at the first ten dead letters without locking or
removing them. After both log lines appear, check the results on a fresh run:

```bash
(
  set -eu
  logs=$(aspire17 logs worker)
  grep -F 'Completed order-101' <<< "$logs"
  grep -F 'Dead-lettered order-102: InvalidQuantity' <<< "$logs"
  dead=$(curl -fsS "$api/orders/dead-letters")
  grep -F '"messageId":"order-102","deadLetterReason":"InvalidQuantity"' <<< "$dead"
  test "$dead" = "$(curl -fsS "$api/orders/dead-letters")"
)
```

## Stop

```bash
aspire17 stop
docker ps -a --filter "ancestor=servicebus-lite:$tag"
docker image rm "servicebus-lite:$tag"
```

The container list should be empty. Stopping discards the in-memory queue and
its dead letters. Start again for a clean run; repeating an ID sends another message.
