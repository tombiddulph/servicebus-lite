# Go SDK compatibility suite

Live compatibility evidence for the official
[`github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus`](https://pkg.go.dev/github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus)
package against a local `servicebus-lite` broker. Part of
[issue #184](https://github.com/tombiddulph/servicebus-lite/issues/184).

## Pinned versions and transport

Tested on 2026-12-22 with:

| Component | Version |
| --- | --- |
| Go toolchain | 1.27.5 (`linux/amd64`, tarball SHA-256 `174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91`) |
| `azservicebus` | v1.11.0 |
| `azcore` | v1.23.0 |
| `go-amqp` | v1.7.0 |
| `servicebus-lite` | Linux build from this branch with .NET SDK 11.0.101 |

The pinned toolchain/module versions are in [go.mod](go.mod), [go.sum](go.sum)
and the `go-sdk` job in [`.github/workflows/test.yml`](../../.github/workflows/test.yml).

Messaging uses AMQP 1.0 over plain TCP without TLS or WebSockets and the public
emulator connection string shape:

```text
Endpoint=sb://127.0.0.1:15674;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

`UseDevelopmentEmulator=true` makes the SDK dial `amqp://` instead of `amqps://`.
The test client rejects any connection string whose endpoint is not loopback or
that does not opt into the development emulator transport before it dials, so a
misconfigured external namespace fails fast instead of being contacted.
`TestConnectionStringGuardRejectsExternalOrNonEmulatorEndpoints` covers this guard.

## Run locally

Build and start the broker on the suite's private loopback ports with the
checked-in [config.json](config.json) (`orders`, plus topic `events` with `all`
and the SQL-filtered `west` subscription):

```bash
dotnet build src/ServiceBusLite/ServiceBusLite.csproj -c Release
SERVICEBUSLITE_AMQP_PORT=15674 \
SERVICEBUSLITE_ADMIN_PORT=15304 \
SERVICEBUSLITE_CONFIG_PATH="$(pwd)/tests/go/config.json" \
  src/ServiceBusLite/bin/Release/net11.0/ServiceBusLite
```

In another shell, from `tests/go`:

```bash
cd tests/go
go test -count=1 -v ./...
```

The suite defaults to those private ports. To use a broker on the standard
`5672`/`5300` ports, or another loopback port pair, set the connection strings:

```bash
export SERVICEBUS_AMQP_CONNECTION_STRING='Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
export SERVICEBUS_ADMIN_CONNECTION_STRING='Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
go test -count=1 -v ./...
```

The repeatable CI helper starts its own broker on `15674`/`15304`, waits for
`/health`, runs the suite and sample, and terminates the broker on exit. Pass a
built executable or installed .NET tool:

```bash
bash tests/go/ci-smoke.sh /path/to/servicebus-lite
```

## Copyable quick-start

The full runnable sample is [quickstart/main.go](quickstart/main.go). Run it
against the default broker (`orders` on `localhost:5672`) or point it at the
private-port broker:

```bash
cd tests/go
SERVICEBUS_CONNECTION_STRING='Endpoint=sb://127.0.0.1:15674;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;' \
  go run ./quickstart
```

Minimal equivalent:

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

func main() {
	const connectionString = "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := azservicebus.NewClientFromConnectionString(connectionString, nil)
	if err != nil {
		panic(err)
	}
	defer client.Close(context.Background())

	sender, err := client.NewSender("orders", nil)
	if err != nil {
		panic(err)
	}
	defer sender.Close(context.Background())
	if err := sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("hello")}, nil); err != nil {
		panic(err)
	}

	receiver, err := client.NewReceiverForQueue("orders", nil)
	if err != nil {
		panic(err)
	}
	defer receiver.Close(context.Background())
	messages, err := receiver.ReceiveMessages(ctx, 1, nil)
	if err != nil || len(messages) != 1 {
		panic(fmt.Sprintf("receive: %v (%d messages)", err, len(messages)))
	}
	if err := receiver.CompleteMessage(ctx, messages[0], nil); err != nil {
		panic(err)
	}
	fmt.Printf("received %q\n", messages[0].Body)
}
```

## Verified scenarios

The executable evidence is [suite_test.go](suite_test.go); all cases passed
against the local broker build on 2026-12-22 (about 8 seconds total).

| Scenario | Test | Observed result |
| --- | --- | --- |
| Send, peek, peek-lock receive, abandon/redelivery, complete | `TestQueueSendPeekReceiveRedeliverCompleteAndDeadLetter` | Peek matched the sent body/ID without consuming it; receive had delivery count 1 and a live lock; abandon redelivered the same sequence number with delivery count 2 and a new lock token; complete removed the message. |
| Dead-letter queue | `TestQueueSendPeekReceiveRedeliverCompleteAndDeadLetter` | Dead-lettering moved the message to `orders/$DeadLetterQueue`; it was received, matched the sent message, and was completed. |
| Routed subscription, SQL filter and action | `TestRoutedSubscriptionFilterAndAction` | Publishing `east` and `west` to topic `events` delivered both to `all`; `west` received only `west` with the SQL action property `routed=yes`. |
| Empty entity with timeout | `TestQueueSendPeekReceiveRedeliverCompleteAndDeadLetter` | After completion, `ReceiveMessages` returned zero messages with `context.DeadlineExceeded` after the 1.5-second bound on both the queue and DLQ. |
| Missing queue and subscription | `TestMissingEntitiesFailWithBoundedNotFoundErrors` | Both failed promptly, before the 8-second context deadline, with AMQP `amqp:not-found`. |
| Official administration client with emulator config | `TestOfficialAdministrationClientDoesNotSupportEmulatorConfig` | Failed immediately instead of timing out. |
| External/non-emulator connection-string guard | `TestConnectionStringGuardRejectsExternalOrNonEmulatorEndpoints` | Loopback emulator strings accepted; external hosts, non-loopback IPs, and missing/false `UseDevelopmentEmulator` rejected before dialing. |

## Administration evaluation and limitations

Administration through the official Go client is **unsupported** with the
public emulator connection string in `azservicebus/admin` v1.11.0. The admin
client always builds an `https://<namespace>/` ATOM endpoint; it does not honor
`UseDevelopmentEmulator=true` for the HTTP administration listener.
`servicebus-lite` serves plain HTTP on the administration port, so
`CreateQueue` against the emulator connection string fails with Go's
"server gave HTTP response to HTTPS client" error. The suite records this as a
separate expected-failure evaluation test and does not claim queue/topic/rule
administration through the Go SDK. Messaging entities for the suite are
declared by the broker's public `Config.json`-shaped [config.json](config.json).

Other observed limits, separate from the verified messaging scenarios:

- **Missing-entity error shape:** The Go SDK returns the raw go-amqp error with
  condition `amqp:not-found` rather than wrapping it as an `azservicebus.Error`
  with `CodeNotFound`. The suite accepts either shape.
- **Transport:** Plain AMQP TCP with `UseDevelopmentEmulator=true` only; TLS
  and AMQP over WebSockets are not supported by the local broker.
- **Broker requirement:** The SDK waits for an `Accepted` disposition on CBS
  token negotiation. A successful CBS `MessageContext.Complete()` must be used
  instead of rejecting with a nil error; this branch includes that minimal
  broker compatibility fix for the live suite to reach messaging.

## CI wiring

The independent `go-sdk` job in [`.github/workflows/test.yml`](../../.github/workflows/test.yml)
checks out the source, installs the pinned Go toolchain, packs and installs the
local `.NET` tool, then runs [ci-smoke.sh](ci-smoke.sh). The script owns broker
startup, `/health` readiness with a 60-second deadline, test/sample execution,
and `TERM`/wait cleanup on success or failure.
