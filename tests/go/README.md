# Go SDK compatibility suite and quick-start

Live compatibility suite and quick-start for [`github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus`](https://pkg.go.dev/github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus) against a local `servicebus-lite` broker. See [SDK compatibility](../../docs/compatibility.md#sdks).

## Pinned versions

| Component | Version |
| --- | --- |
| Go toolchain | `1.27.5` (`linux/amd64`) |
| `azservicebus` | `v1.11.0` |
| `azcore` | `v1.23.0` |
| `go-amqp` | `v1.7.0` |

Versions are pinned in [`go.mod`](go.mod), [`go.sum`](go.sum) and [`.github/workflows/test.yml`](../../.github/workflows/test.yml).

## Transport and connection string

```text
Endpoint=sb://127.0.0.1:15674;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

- Uses **AMQP 1.0 over plain TCP** without TLS or WebSockets (`UseDevelopmentEmulator=true` dials `amqp://`).
- The test client rejects non-loopback or non-emulator connection strings before dialling.

## Quick-start

See [`quickstart/main.go`](quickstart/main.go) for a standalone send/receive example. Run it against a local broker:

```bash
cd tests/go
SERVICEBUS_CONNECTION_STRING='Endpoint=sb://127.0.0.1:15674;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;' \
  go run ./quickstart
```

## Run the live suite

Run the repeatable helper, which starts a fresh broker on `15674`/`15304` with [`config.json`](config.json), runs the suite and sample, and stops the broker on exit:

```bash
bash tests/go/ci-smoke.sh /path/to/servicebus-lite
```

Or run manually against a broker you start yourself:

```bash
dotnet build src/ServiceBusLite/ServiceBusLite.csproj -c Release
SERVICEBUSLITE_AMQP_PORT=15674 \
SERVICEBUSLITE_ADMIN_PORT=15304 \
SERVICEBUSLITE_CONFIG_PATH="$(pwd)/tests/go/config.json" \
  src/ServiceBusLite/bin/Release/net11.0/ServiceBusLite
```

```bash
cd tests/go
go test -count=1 -v ./...
```

To target another loopback port pair (such as `5672`/`5300`), set `SERVICEBUS_AMQP_CONNECTION_STRING` and `SERVICEBUS_ADMIN_CONNECTION_STRING` before running `go test`.

## Verified scenarios

Evidence lives in [`suite_test.go`](suite_test.go).

| Scenario | Test | Verified behaviour |
| --- | --- | --- |
| Send, peek, receive, abandon, complete | `TestQueueSendPeekReceiveRedeliverCompleteAndDeadLetter` | Peek without consuming, peek-lock receive, abandon redelivery (delivery count 2) and completion. |
| Isolated settlement scenarios | `TestIsolatedQueueAbandonDeadLetterAndDeferred` | Unique queue created through raw loopback HTTP admin: abandon/redelivery (delivery counts 1 then 2), custom DLQ reason/description round-trip, deferred retrieval in `MessageStateDeferred` state, completion and bounded missing-sequence `CodeNotFound`. |
| Dead-letter queue | `TestQueueSendPeekReceiveRedeliverCompleteAndDeadLetter` | Moves message to `orders/$DeadLetterQueue`, receives and completes it. |
| Routed subscription | `TestRoutedSubscriptionFilterAndAction` | Fan-out to `all` and SQL-filtered `west` subscription with `routed=yes` action. |
| Empty entity timeout | `TestQueueSendPeekReceiveRedeliverCompleteAndDeadLetter` | Returns zero messages with `context.DeadlineExceeded` on queue and DLQ. |
| Missing entity | `TestMissingEntitiesFailWithBoundedNotFoundErrors` | Receive and send fail promptly with `*azservicebus.Error` (`CodeNotFound`). |
| Official admin client | `TestOfficialAdministrationClientDoesNotSupportEmulatorConfig` | Fails immediately against the local HTTP admin endpoint. |
| Connection-string guard | `TestConnectionStringGuardRejectsExternalOrNonEmulatorEndpoints` | Rejects external hosts, non-loopback IPs and non-emulator strings before dialling. |

## Limitations

- `azservicebus/admin` `v1.11.0` is unsupported against the local plain HTTP admin endpoint because it always dials `https://` and ignores `UseDevelopmentEmulator=true`; test entities are declared in [`config.json`](config.json). See [SDK compatibility](../../docs/compatibility.md#sdks).
- Only plain AMQP TCP with `UseDevelopmentEmulator=true` is supported for messaging; lifecycle, DLQ and deferred metadata are covered. Missing-entity send/receive failures and completed deferred sequence lookups map to `azservicebus.Error` with `CodeNotFound`.
