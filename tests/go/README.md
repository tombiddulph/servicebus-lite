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
- Plain HTTP administration (`:5300`) is unsupported by `azservicebus/admin` `v1.11.0`, which always dials HTTPS and ignores `UseDevelopmentEmulator=true`; administration is verified over opt-in HTTPS on port `443` and custom HTTPS ports (see [HTTPS administration on port 443](#https-administration-on-port-443)).
- The test client rejects non-loopback or non-emulator AMQP connection strings before dialling.

## Quick-start

See [`quickstart/main.go`](quickstart/main.go) for a standalone send/receive example. Run it against a local broker:

```bash
cd tests/go
SERVICEBUS_CONNECTION_STRING='Endpoint=sb://127.0.0.1:15674;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;' \
  go run ./quickstart
```

## Run the live suite

Run the repeatable helper, which starts a fresh broker on `15674`/`15304` with [`config.json`](config.json), runs the suite and sample, then starts a second HTTPS administration broker on unprivileged port `15444` and runs the HTTPS administration probe, and stops both brokers on exit:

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

## HTTPS administration on port 443

`TestOfficialAdministrationClientHTTPS` is opt-in (`SERVICEBUSLITE_HTTPS_ADMIN_PORT`)
and connects the official `admin.Client` without `UseDevelopmentEmulator` to
`Endpoint=sb://127.0.0.1:<port>;SharedAccessKeyName=...;SharedAccessKey=...;`
(with `SSL_CERT_FILE` trusting a temporary loopback CA). It verifies namespace
properties, queue CRUD/list/runtime properties, topic CRUD/list/runtime
properties, subscription CRUD/list/runtime properties, and SQL and correlation
rule CRUD/list. When the port is `443`, it also checks the portless
`Endpoint=sb://127.0.0.1;...` connection string.

`run-https-admin.sh` generates an ephemeral loopback CA and server certificate
(`SAN=IP:127.0.0.1,DNS:localhost`), starts a fresh broker with
`SERVICEBUSLITE_ADMIN_HTTPS_PEM` on port `443`/AMQP `15695`, waits for HTTPS
`/health`, and runs the probe:

```bash
bash tests/go/run-https-admin.sh /path/to/servicebus-lite
```

- Requires `openssl` and `curl` in addition to Go; pass the broker via
  `SERVICEBUSLITE_BROKER` or the argument.
- Binding `127.0.0.1:443` requires root, `CAP_NET_BIND_SERVICE`, or the Linux
  `net.ipv4.ip_unprivileged_port_start` lowered to `443`; the script attempts
  `sudo -n sysctl -w net.ipv4.ip_unprivileged_port_start=443` when non-root and
  restores the previous value on exit. Override
  `SERVICEBUSLITE_HTTPS_ADMIN_PORT` to use an unprivileged port. See
  [docs/https.md](../../docs/https.md#https-administration-on-port-443) for the
  Docker `-p 127.0.0.1:443:5300` recipe and manual trust setup.
- `ci-smoke.sh` also runs the same test against an ephemeral HTTPS port
  (`15444`) with `SSL_CERT_FILE` pointing at a temporary CA. Go preserves an
  explicit port in `Endpoint=sb://127.0.0.1:<port>`, unlike Java.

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
| Plain HTTP admin rejection | `TestOfficialAdministrationClientDoesNotSupportEmulatorConfig` | Fails immediately against the local HTTP admin endpoint because the client requires HTTPS. |
| HTTPS administration | `TestOfficialAdministrationClientHTTPS` | Official `admin.Client` manages namespace properties, queues, topics, subscriptions, SQL/correlation rules, lists and runtime properties over trusted HTTPS on port `443` and custom HTTPS ports (`run-https-admin.sh`, `ci-smoke.sh`). |
| Connection-string guard | `TestConnectionStringGuardRejectsExternalOrNonEmulatorEndpoints` | Rejects external hosts, non-loopback IPs and non-emulator strings before dialling. |

## Limitations

- `azservicebus/admin` `v1.11.0` is unsupported against the local plain HTTP admin endpoint because it always dials `https://` and ignores `UseDevelopmentEmulator=true`; test entities for the messaging suite are declared in [`config.json`](config.json). Opt-in HTTPS administration works on port `443` and custom HTTPS ports via `run-https-admin.sh` and `ci-smoke.sh`. See [SDK compatibility](../../docs/compatibility.md#sdks).
- Only plain AMQP TCP with `UseDevelopmentEmulator=true` is supported for messaging; lifecycle, DLQ and deferred metadata are covered. Missing-entity send/receive failures and completed deferred sequence lookups map to `azservicebus.Error` with `CodeNotFound`.
